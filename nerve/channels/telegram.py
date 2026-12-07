"""Telegram bot channel — receive messages, run agent, respond.

Uses python-telegram-bot (v21+) for async Telegram bot communication.
Supports partial message streaming (edit-in-place) via the StreamAdapter.
Session management is delegated to ChannelRouter.
"""

from __future__ import annotations

import asyncio
import base64
import collections
import hashlib
import html as _html
import logging
import mimetypes
import os
import re
import socket
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, TYPE_CHECKING
from zoneinfo import ZoneInfo

from telegram import ForceReply, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ChatAction, ParseMode
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, MessageHandler, MessageReactionHandler, filters

from nerve.agent.engine import NotAcceptingTurnsError
from nerve.channels.archives import (
    IMAGE_EXT_TO_MIME,
    MAX_TEXT_SIZE,
    TEXT_EXTENSIONS,
    extract_zip,
)
from nerve.channels.access import Identity, PatternGate
from nerve.channels.base import (
    BaseChannel,
    ChannelCapability,
    ChannelConstraints,
    InboundMessage,
    ObservedMessage,
    OutboundMessage,
)
from nerve.channels.observation import ObservationPolicy
from nerve.channels.router import SessionSelection, turn_stop_note
from nerve.config import NerveConfig

if TYPE_CHECKING:
    from nerve.channels.router import ChannelRouter

logger = logging.getLogger(__name__)

# Telegram message length limit
MAX_MSG_LEN = 4096
# Shown (no LLM) when a user replies to a message we can't tie to a live session,
# rather than silently mis-routing the reply into the chat's active session.
REPLY_UNRESOLVED_MSG = (
    "⚠️ I couldn't find the session that produced the message you replied to "
    "(it may be too old, or its session was archived), so nothing was sent. "
    "Reply with /new <your message> to start a new session with it quoted, "
    "or send the message without replying to reach the active session."
)
# Minimum interval between message edits (seconds) to avoid rate limits
EDIT_INTERVAL = 1.5
# Watchdog: check every 30s, log heartbeat every ~5 min
WATCHDOG_INTERVAL = 30
WATCHDOG_HEARTBEAT_EVERY = 10

# TCP keepalive: prevent NAT/firewall from silently dropping the
# long-poll connection.  These values tell the OS to send a keepalive
# probe after 60s idle, retry every 10s, give up after 3 failures.
#
# The fine-grained tuning constants (TCP_KEEPIDLE/INTVL/CNT) are Linux-only.
# macOS exposes only TCP_KEEPALIVE (semantically equivalent to TCP_KEEPIDLE).
# On Windows / unknown platforms we fall back to enabling SO_KEEPALIVE alone
# and let the OS use its default keepalive timing.
if sys.platform == "linux":
    _TCP_KEEPALIVE_OPTS: tuple[tuple[int, int, int], ...] = (
        (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
        (socket.SOL_TCP, socket.TCP_KEEPIDLE, 60),
        (socket.SOL_TCP, socket.TCP_KEEPINTVL, 10),
        (socket.SOL_TCP, socket.TCP_KEEPCNT, 3),
    )
elif sys.platform == "darwin":
    _TCP_KEEPALIVE_OPTS = (
        (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
        (socket.IPPROTO_TCP, socket.TCP_KEEPALIVE, 60),
    )
else:
    _TCP_KEEPALIVE_OPTS = ((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),)


def _md_to_tg_html(text: str) -> str:
    """Convert standard Markdown to Telegram-compatible HTML.

    Telegram's legacy ``ParseMode.MARKDOWN`` only supports ``*bold*``,
    but LLMs emit ``**bold**`` (standard Markdown).  This converts the
    common constructs to HTML so we can use ``ParseMode.HTML`` instead,
    which is more predictable and doesn't choke on special characters.

    Handles: ``**bold**``, ``*italic*``, `` `code` ``, code fences,
    and ``[text](url)``.  Unmatched markers pass through as-is.
    """
    protected: list[str] = []

    def _protect(replacement: str) -> str:
        idx = len(protected)
        protected.append(replacement)
        return f"\x00{idx}\x00"

    # -- protect constructs that contain chars we'd otherwise escape --

    # Expandable blockquotes: <blockquote expandable>...</blockquote>
    def _expandable_bq(m: re.Match) -> str:
        inner = _md_to_tg_html(m.group(1))
        return _protect(f"<blockquote expandable>{inner}</blockquote>")
    text = re.sub(
        r"<blockquote\s+expandable>(.*?)</blockquote>",
        _expandable_bq, text, flags=re.DOTALL,
    )

    # Code fences: ```lang\n...\n```
    def _fence(m: re.Match) -> str:
        return _protect(f"<pre>{_html.escape(m.group(2))}</pre>")
    text = re.sub(r"```(\w*)\n?(.*?)```", _fence, text, flags=re.DOTALL)

    # Inline code: `...`
    def _code(m: re.Match) -> str:
        return _protect(f"<code>{_html.escape(m.group(1))}</code>")
    text = re.sub(r"`([^`]+)`", _code, text)

    # Markdown links: [text](url)
    def _link(m: re.Match) -> str:
        label = _html.escape(m.group(1))
        url = m.group(2)
        return _protect(f'<a href="{url}">{label}</a>')
    text = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", _link, text)

    # -- escape remaining HTML entities --
    text = _html.escape(text, quote=False)

    # -- inline formatting --
    text = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", text)
    text = re.sub(r"(?<!\*)\*(?!\*)(.+?)(?<!\*)\*(?!\*)", r"<i>\1</i>", text)

    # -- restore protected spans --
    for i, repl in enumerate(protected):
        text = text.replace(f"\x00{i}\x00", repl)

    return text


def _format_forward_context(message: Any) -> str:
    """Extract forward origin info from a Telegram message.

    Returns a prefix string like:
        [Forwarded from Иван Иванов]
        [Forwarded from Новости]
        [Forwarded from hidden user "Аноним"]

    Returns empty string if the message is not forwarded.
    """
    origin = getattr(message, "forward_origin", None)
    if not origin:
        return ""

    origin_type = getattr(origin, "type", None)

    if origin_type == "user":
        user = getattr(origin, "sender_user", None)
        if user:
            name = getattr(user, "first_name", "") or ""
            last = getattr(user, "last_name", "") or ""
            full = f"{name} {last}".strip() or "unknown"
            username = getattr(user, "username", None)
            if username:
                return f'[Forwarded from {full} (@{username})]'
            return f'[Forwarded from {full}]'

    elif origin_type == "hidden_user":
        name = getattr(origin, "sender_user_name", None) or "unknown"
        return f'[Forwarded from hidden user "{name}"]'

    elif origin_type == "chat":
        chat = getattr(origin, "sender_chat", None)
        if chat:
            title = getattr(chat, "title", None) or "unknown chat"
            return f'[Forwarded from chat "{title}"]'

    elif origin_type == "channel":
        chat = getattr(origin, "chat", None)
        if chat:
            title = getattr(chat, "title", None) or "unknown channel"
            return f'[Forwarded from channel "{title}"]'

    return "[Forwarded message]"


def _format_reply_context(message: Any) -> str:
    """Extract reply-to context and quote from a Telegram message.

    Returns a prefix string like:
        [Reply to assistant: "original text here"]
        [Quoted: "selected portion"]

    Returns empty string if the message is not a reply.
    """
    reply = getattr(message, "reply_to_message", None)
    if not reply:
        return ""

    parts: list[str] = []

    # Determine sender label
    from_user = getattr(reply, "from_user", None)
    if from_user and getattr(from_user, "is_bot", False):
        sender = "assistant"
    elif from_user:
        sender = getattr(from_user, "first_name", None) or "user"
    else:
        sender = "user"

    # Original message text
    original = getattr(reply, "text", None) or getattr(reply, "caption", None) or ""
    if original:
        display = original if len(original) <= 500 else original[:500] + "…"
        parts.append(f'[Reply to {sender}: "{display}"]')
    else:
        parts.append(f"[Reply to {sender}'s message]")

    # Quote (manually selected text)
    quote = getattr(message, "quote", None)
    if quote:
        quote_text = getattr(quote, "text", None)
        if quote_text:
            parts.append(f'[Quoted: "{quote_text}"]')

    return "\n".join(parts)


# Media that is not a photo, a sticker or a document, as (message attribute,
# label in the turn), and the file name each is saved under when Telegram
# gives none. A GIF is left out: Telegram sets ``document`` on it as well,
# so it is read as a document.
_MEDIA_LABELS: tuple[tuple[str, str], ...] = (
    ("voice", "Voice message"),
    ("audio", "Audio"),
    ("video", "Video"),
    ("video_note", "Video note"),
)
_MEDIA_DEFAULT_NAMES: dict[str, str] = {
    "voice": "voice.ogg",
    "audio": "audio",
    "video": "video.mp4",
    "video_note": "video_note.mp4",
}


def _describe_telegram_attachment(message: Any) -> str:
    """Name a message's attachment without downloading it.

    An uncaptioned photo or sticker still says something. ``_extract_sticker``
    and ``_extract_document`` say more but fetch the file to do it.
    """
    sticker = getattr(message, "sticker", None)
    if sticker:
        return f"[Sticker: {sticker.emoji}]" if sticker.emoji else "[Sticker]"
    document = getattr(message, "document", None)
    if document:
        return f"[File: {document.file_name or 'unnamed'}]"
    if getattr(message, "photo", None):
        return "[Photo]"
    for attribute, label in _MEDIA_LABELS:
        if getattr(message, attribute, None):
            return f"[{label}]"
    return ""


# Put before the transcript of a voice message sent alone, which the channel
# has already shown the person (see TelegramChannel._echo_transcript).
_TRANSCRIPT_NOTE = (
    "[Voice message transcript, made on this machine. The person already sees "
    "it above your reply, so do not repeat it]"
)

# Room for a saved file's name in bytes: with the 17-byte id prefix and the
# 14-byte suffix of its temporary file it fits the common 255-byte limit.
_MAX_SAVED_NAME_BYTES = 180
_UNSAFE_NAME_CHARS = re.compile(r"[\x00-\x1f\x7f/\\]")
# Invisible characters that make a name read as something else: zero-width
# and direction marks, bidi embeddings, overrides and isolates, the BOM.
_INVISIBLE_CHARS = re.compile("[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]")


def _format_size(size: int) -> str:
    """A file size as the attachment lines show it: KB below 1 MB, MB above."""
    return f"{size / 1024:.0f} KB" if size < 1_000_000 else f"{size / 1_000_000:.1f} MB"


def _media_duration(media: Any) -> str:
    """``m:ss`` (``h:mm:ss`` from an hour) for a voice message, audio or video.

    Returns "" when the length is unknown. python-telegram-bot 22 warns on
    each read of the ``duration`` attribute while it moves it from seconds
    to a ``timedelta``; the API form from ``to_dict()`` is always seconds.
    """
    to_dict = getattr(media, "to_dict", None)
    if callable(to_dict):
        value = to_dict().get("duration")
    else:
        value = getattr(media, "duration", None)
    if isinstance(value, timedelta):
        value = value.total_seconds()
    if not isinstance(value, (int, float)) or value < 0:
        return ""
    hours, rest = divmod(int(value), 3600)
    minutes, seconds = divmod(rest, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{seconds:02d}"
    return f"{minutes}:{seconds:02d}"


def _media_seconds(media: Any) -> float | None:
    """The length of a voice message or video note in seconds, or None."""
    to_dict = getattr(media, "to_dict", None)
    value = to_dict().get("duration") if callable(to_dict) else getattr(media, "duration", None)
    if isinstance(value, timedelta):
        value = value.total_seconds()
    return float(value) if isinstance(value, (int, float)) and value >= 0 else None


def _utf16_chunks(text: str, limit: int) -> list[str]:
    """*text* in pieces of at most *limit* UTF-16 code units, which Telegram counts."""
    chunks: list[str] = []
    current: list[str] = []
    units = 0
    for char in text:
        size = len(char.encode("utf-16-le")) // 2
        if current and units + size > limit:
            chunks.append("".join(current))
            current, units = [], 0
        current.append(char)
        units += size
    if current:
        chunks.append("".join(current))
    return chunks


def _safe_file_name(name: str | None, default: str) -> str:
    """*name* as one file name: no separators or control characters, bounded.

    The name comes from the sender (a forwarded document keeps its original
    name), so it must not climb out of the upload directory or overrun the
    file name limit. The extension survives the cut.
    """
    name = _UNSAFE_NAME_CHARS.sub("_", _INVISIBLE_CHARS.sub("", (name or "").strip()))
    if name.strip("._ ") == "":
        name = default
    if len(name.encode("utf-8")) <= _MAX_SAVED_NAME_BYTES:
        return name
    stem, ext = os.path.splitext(name)
    if len(ext.encode("utf-8")) > 16:
        stem, ext = name, ""
    budget = _MAX_SAVED_NAME_BYTES - len(ext.encode("utf-8"))
    stem = stem.encode("utf-8")[:budget].decode("utf-8", errors="ignore")
    return stem + ext


def _label_text(value: Any) -> str:
    """Sender-given text (a file name, a title) fit for one line of the turn.

    Line breaks and control characters become spaces and invisible
    characters go, so the text cannot start a line of its own, such as a
    forged ``[Saved to …]``.
    """
    if not isinstance(value, str):
        return ""
    value = _INVISIBLE_CHARS.sub("", value)
    return " ".join(re.sub(r"[\x00-\x1f\x7f]", " ", value).split())


def _saved_file(message: Any) -> tuple[Any, str, str] | None:
    """The file on *message* that the bot saves, as (file, name, media type).

    A photo (its largest size), a document — a GIF included — or the media in
    ``_MEDIA_LABELS``. None for a message without one: text, or a sticker,
    which is read as an image and never saved.
    """
    photos = getattr(message, "photo", None)
    if photos:
        return photos[-1], "photo.jpg", "image/jpeg"
    for attribute in ("document", *_MEDIA_DEFAULT_NAMES):
        media = getattr(message, attribute, None)
        if not media:
            continue
        media_type = getattr(media, "mime_type", None) or ""
        default = _MEDIA_DEFAULT_NAMES.get(attribute, "file")
        if attribute == "audio":
            default += mimetypes.guess_extension(media_type) or ""
        name = _safe_file_name(getattr(media, "file_name", None), default)
        if not media_type:
            # ``report.csv.gz`` guesses as CSV with gzip encoding: not CSV.
            guessed, encoding = mimetypes.guess_type(name)
            media_type = guessed if guessed and not encoding else "application/octet-stream"
        return media, name, media_type
    return None


def _write_saved_file(path: Path, data: bytes) -> None:
    """Write *data* to *path* whole: through a temporary file, then renamed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f"{path.name}.{uuid.uuid4().hex[:8]}.part")
    try:
        partial.write_bytes(data)
        os.replace(partial, path)
    except BaseException:
        partial.unlink(missing_ok=True)
        raise


_MediaGroupKey = tuple[int, str]


class _ChatOrder:
    """Hands each chat's messages to the router in the order they arrived.

    Updates are handled concurrently, and a voice message waits for its
    transcription (seconds, on a CPU), so a text sent right after it would
    otherwise reach the agent first. Each message takes a turn as it
    arrives and waits to resolve its session until the preceding message
    reaches the router, for at most :data:`WAIT` seconds, so nothing can stall a
    chat for good. A message that never reaches the router (dropped,
    answering a question, a later part of an album) passes its turn on only
    once the one before it did, so the chain holds across it; an album's
    first part keeps its turn until the album is delivered. A delivered
    turn also passes its session to the next turn from the same explicit
    selection, even if the person has since selected another session.
    """

    WAIT = 30 * 60

    def __init__(self) -> None:
        self._last: dict[int, asyncio.Future[SessionSelection | None]] = {}
        self._sequence = 0

    def take(self, chat_id: int, reply_routing: bool) -> _Turn:
        previous = self._last.get(chat_id)
        mine = asyncio.get_running_loop().create_future()
        self._last[chat_id] = mine
        self._sequence += 1
        return _Turn(self, chat_id, previous, mine, reply_routing, self._sequence)


class _Turn:
    def __init__(
        self, order: _ChatOrder, chat_id: int,
        previous: asyncio.Future[SessionSelection | None] | None,
        mine: asyncio.Future[SessionSelection | None], reply_routing: bool, sequence: int,
    ) -> None:
        self.reply_routing = reply_routing
        self.sequence = sequence
        self.album_admission: tuple[_MediaGroupKey, asyncio.Future[None]] | None = None
        self.arrival: SessionSelection | None = None
        self._selection: SessionSelection | None = None
        self._order, self._chat_id = order, chat_id
        self._previous, self._mine = previous, mine
        self._waited = False
        self._held = False
        self._deadline: asyncio.TimerHandle | None = None

    async def wait(self) -> SessionSelection | None:
        """Wait for the preceding turn and inherit within this selection."""
        try:
            if self._previous is not None and not self._previous.done():
                await asyncio.wait_for(asyncio.shield(self._previous), timeout=_ChatOrder.WAIT)
        except (TimeoutError, asyncio.TimeoutError):
            logger.warning("Chat %s: the message before waited too long; going on", self._chat_id)
        self._waited = True
        preceding = self._preceding_selection()
        if self.arrival is not None and preceding is not None and preceding.revision == self.arrival.revision:
            return preceding
        return self.arrival

    def select(self, session_id: str | None) -> None:
        if self.arrival is not None and session_id is not None:
            self._selection = SessionSelection(session_id, self.arrival.revision)

    def _preceding_selection(self) -> SessionSelection | None:
        if self._previous is not None and self._previous.done():
            return self._previous.result()
        return None

    def hold(self) -> None:
        """Keep the turn past the handler: the album's delivery gives it up."""
        self._held = True

    def release(self, *, owner: bool = False) -> None:
        """Give up the turn: at once after :meth:`wait`, else after the one before.

        A held turn is given up only by its *owner*, the album delivery.
        """
        if (self._held and not owner) or self._mine.done():
            return
        previous = self._previous
        if self._waited or previous is None or previous.done():
            self._finish()
        else:
            previous.add_done_callback(lambda _done: self._finish())
            # The same bound as wait(): a turn ahead that never ends must not
            # hold the chain, nor keep every later turn in memory, for good.
            self._deadline = asyncio.get_running_loop().call_later(
                _ChatOrder.WAIT, self._finish,
            )

    def _finish(self) -> None:
        if self._deadline is not None:
            self._deadline.cancel()
            self._deadline = None
        if not self._mine.done():
            self._mine.set_result(self._selection or self._preceding_selection())
        if self._order._last.get(self._chat_id) is self._mine:
            del self._order._last[self._chat_id]


# Inline-keyboard /sessions rendering ------------------------------------- #
_SESSIONS_PAGE_SIZE = 10        # sessions shown per /sessions page; ⬅️/➡️ page the rest
_SESSION_LABEL_MAX = 40         # Telegram wraps long button labels poorly


def _session_label(session: dict, current_id: str | None) -> str:
    """Button label for one session: title (or short id), current marked ✓,
    starred (kept-alive) marked ⭐."""
    title = (session.get("title") or "").strip() or session.get("id", "?")
    if len(title) > _SESSION_LABEL_MAX:
        title = title[: _SESSION_LABEL_MAX - 1] + "…"
    prefix = "✓ " if session.get("id") == current_id else ""
    if session.get("starred"):
        prefix += "⭐ "
    return f"{prefix}{title}"


def build_sessions_view(
    sessions: list[dict],
    current_id: str | None,
    *,
    offset: int = 0,
    has_prev: bool = False,
    has_next: bool = False,
) -> "tuple[str, InlineKeyboardMarkup]":
    """Render the /sessions inline keyboard (pure, sync — unit-testable).

    One tap-to-switch button per session (the current one marked ✓), with the
    session id carried in ``callback_data`` as ``sess:<id>`` — so switching
    routing takes a single tap and never requires copy-pasting an id on mobile.
    ``sessions`` is one already-ordered page (the caller pins the current
    session first and starred ones ahead of merely-recent ones); ``⬅️``/``➡️``
    page through the rest via ``sess:page:<offset>`` when ``has_prev`` /
    ``has_next`` report more exist. A trailing ``➕ New session`` button
    (``sess:new``) starts a fresh one. Returns ``(message_text, keyboard)``.
    """
    rows: list[list[InlineKeyboardButton]] = []
    for s in sessions[:_SESSIONS_PAGE_SIZE]:
        sid = s.get("id")
        cb = f"sess:{sid}"
        # callback_data is capped at 64 bytes by Telegram; interactive session
        # ids are short, but guard defensively so a button always round-trips.
        if sid is None or len(cb.encode("utf-8")) > 64:
            continue
        rows.append(
            [InlineKeyboardButton(_session_label(s, current_id), callback_data=cb)]
        )
    shown = len(rows)

    # Pager row — only the arrows that lead somewhere, so no tap is a dead end.
    nav: list[InlineKeyboardButton] = []
    if has_prev:
        nav.append(
            InlineKeyboardButton(
                "⬅️ Prev",
                callback_data=f"sess:page:{max(0, offset - _SESSIONS_PAGE_SIZE)}",
            )
        )
    if has_next:
        nav.append(
            InlineKeyboardButton(
                "➡️ More",
                callback_data=f"sess:page:{offset + _SESSIONS_PAGE_SIZE}",
            )
        )
    if nav:
        rows.append(nav)

    rows.append([InlineKeyboardButton("➕ New session", callback_data="sess:new")])

    # The New-session button changes routing without interrupting any turn.
    # In-flight turns still deliver their results to the chat because output
    # is bound to the session that started the turn.
    if shown:
        current_title = next(
            (
                (s.get("title") or s.get("id"))
                for s in sessions
                if s.get("id") == current_id
            ),
            None,
        )
        text = "🗂 Sessions — tap to switch."
        if current_title:
            text += f"\nCurrent: {current_title}"
        if offset or has_next:
            text += f"\nPage {offset // _SESSIONS_PAGE_SIZE + 1}"
        text += "\n➕ New session keeps the current one running."
        text += "\n⭐ = kept alive (never auto-closed); /star or /unstar the current session."
    elif has_prev:
        text = "No more sessions — tap ⬅️ Prev to go back."
    else:
        text = "No sessions yet — tap ➕ to start one."
    return text, InlineKeyboardMarkup(rows)


# Catch-up tail shown after switching to a session -------------------------- #
_TAIL_WINDOW = 8        # messages fetched for the catch-up view on switch
_TAIL_STEP = 8          # extra messages fetched per "Load more"
_TAIL_MAX = 30          # hard cap on how many messages to fetch
# Rendered-card char budget. The newest message (usually the one you most want
# to read) gets first claim up to _NEWEST_MAX; older messages get _OLDER_CAP
# each from what remains. Bodies render as expandable blockquotes, so long
# messages collapse to a few lines and expand in place — no hard truncation for
# normal-sized messages, while the whole card stays under Telegram's 4096 limit.
_TAIL_CARD_MAX = 3800   # max chars of the assembled HTML card (< Telegram's 4096)
_NEWEST_MAX = 2000      # newest message body clip (raw) — it gets first/largest claim
_OLDER_CAP = 700        # older message body clip (raw)
_STATUS_EMOJI = {
    "active": "🟢",     # a client is connected (live / possibly mid-turn)
    "running": "🟢",    # defensive alias
    "idle": "💤",       # no client attached, resumable
    "stopped": "⏹",
    "error": "⚠️",
    "archived": "🗄",
}


def _safe_zone(tzname: str | None):
    """ZoneInfo for the user's configured tz, or None → fall back to system local."""
    if not tzname:
        return None
    try:
        return ZoneInfo(tzname)
    except Exception:
        return None


def _clip(text: str, cap: int) -> str:
    """Trim to `cap` visible chars and HTML-escape; '…' appended if truncated."""
    t = (text or "").strip()
    if len(t) > cap:
        t = t[:cap].rstrip() + "…"
    return _html.escape(t) if t else "(no text)"


# Telegram's limit for a callback-query toast (answerCallbackQuery text).
_TOAST_MAX_LEN = 200


def _fit_text(text: str, limit: int) -> str:
    """Cut `text` to at most `limit` characters; '…' appended if cut."""
    # Count UTF-16 code units (an emoji is two), which never undercounts.
    if len(text.encode("utf-16-le")) // 2 <= limit:
        return text
    units = 0
    for end, char in enumerate(text):
        units += 2 if ord(char) > 0xFFFF else 1
        if units >= limit:  # no room for this char and the ellipsis
            break
    return text[:end] + "…"


def _fmt_local(iso: str, tz) -> "tuple[str, str]":
    """Return (day label, HH:MM) for an ISO timestamp in the user's timezone."""
    try:
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        local = dt.astimezone(tz) if tz else dt.astimezone()
        return local.strftime("%a %b %d"), local.strftime("%H:%M")
    except Exception:
        return "", "--:--"


def build_session_tail_view(
    session: dict,
    messages: list[dict],
    total: int,
    window: int,
    tzname: str | None,
) -> "tuple[str, InlineKeyboardMarkup]":
    """Render a session's recent history (HTML) so the user can catch up.

    Native chat order — oldest at the top, most recent at the bottom — with a
    per-message timestamp converted to the user's timezone (``tzname``) so it
    matches the Telegram client (the timestamp is often as useful as the text).
    Each body is an *expandable blockquote*: long messages collapse to a few
    lines and expand in place on tap, so there is no hard truncation for normal
    messages. The char budget is newest-first — the most recent message (usually
    the important one) gets the largest share — while the whole card stays under
    Telegram's 4096-char limit. ``messages`` is the last ``window`` messages
    (oldest→newest). "Load more" fetches more older history; it does not change
    routing. Returns ``(html_text, keyboard)`` — send/edit with ParseMode.HTML.
    """
    tz = _safe_zone(tzname)
    sid = session.get("id", "?")
    status = session.get("status") or "idle"
    emoji = _STATUS_EMOJI.get(status, "•")
    title = _html.escape(str(session.get("title") or sid))
    header = (
        f"🗂 <b>{title}</b>\n{emoji} {status} · "
        f"{total} message" + ("" if total == 1 else "s")
    )

    if not messages:
        rows = [[InlineKeyboardButton("🗂 Sessions", callback_data="sess:list")]]
        return header + "\n\n<i>(no messages yet — send one to begin)</i>", InlineKeyboardMarkup(rows)

    # Greedy newest-first: the newest message is added first with the largest
    # clip (so it gets the most budget and is never starved); older messages are
    # added while the assembled card stays within budget. The budget is measured
    # on the *rendered, HTML-escaped* block length, so entity expansion (e.g. an
    # apostrophe → "&#x27;") can never push the card past Telegram's 4096 limit.
    included: list[tuple[str, str]] = []          # (day_label, block) newest-first
    used = len(header) + 64                        # header + room for the "earlier" line
    for idx, m in enumerate(reversed(messages)):   # newest → oldest
        cap = _NEWEST_MAX if idx == 0 else _OLDER_CAP
        day, hm = _fmt_local(m.get("created_at", ""), tz)
        who = "🧑" if m.get("role") == "user" else "🤖"
        block = (
            f"[{hm}] {who}\n"
            f"<blockquote expandable>{_clip(m.get('content', ''), cap)}</blockquote>"
        )
        cost = len(block) + len(day) + 6           # + possible day separator
        if idx > 0 and used + cost > _TAIL_CARD_MAX:
            break                                  # older message doesn't fit
        included.append((day, block))
        used += cost
    included.reverse()                             # oldest→newest for display

    earlier = total - len(included)
    # "Load more" fetches more history; it only helps when everything fetched was
    # shown and more exists (window-bound). If messages were dropped to fit the
    # card (budget-bound), fetching more won't surface them — point to the session.
    can_load_more = (
        len(included) == len(messages) and total > window and window < _TAIL_MAX
    )

    lines = [header]
    if earlier > 0:
        hint = "tap Load more" if can_load_more else "open the session for the rest"
        lines.append(f"<i>… {earlier} earlier — {hint}</i>")
    last_day = None
    for day, block in included:
        if day and day != last_day:
            lines.append(f"— {day} —")
            last_day = day
        lines.append(block)
    text = "\n".join(lines)

    rows: list[list[InlineKeyboardButton]] = []
    if can_load_more:
        nxt = min(window + _TAIL_STEP, _TAIL_MAX)
        rows.append(
            [InlineKeyboardButton("⬆️ Load more", callback_data=f"sesstail:{sid}:{nxt}")]
        )
    rows.append([InlineKeyboardButton("🗂 Sessions", callback_data="sess:list")])
    return text, InlineKeyboardMarkup(rows)


# Inline-keyboard /plans rendering ---------------------------------------- #
# The plan review queue (WebUI parity for chat): list → detail → approve /
# decline / revise, all tap-driven so nothing needs a copy-pasted plan id.
_PLANS_PAGE_SIZE = 8            # plans shown per /plans page; ⬅️/➡️ page the rest
_PLAN_LABEL_MAX = 40           # Telegram wraps long button labels poorly
_PLAN_TITLE_MAX = 200          # task title clip on the detail card
_PLAN_BODY_MAX = 3400          # plan body clip on the detail card, in displayed characters
_PLAN_REVISE_TTL = 24 * 3600   # seconds an unanswered ✍️ Revise prompt stays valid
_TG_TEXT_MAX = 4096            # Telegram's message limit, counted on the displayed text
_PLAN_STATUS_EMOJI = {
    "pending": "🟠",           # awaiting your review — the actionable state
    "implementing": "⚙️",      # approved, an impl session is running
    "declined": "🚫",
    "superseded": "🗂",
    "failed": "⚠️",
}


def _tg_len(text: str) -> int:
    """Length as Telegram counts it: UTF-16 code units."""
    return len(text.encode("utf-16-le")) // 2


def _tg_visible_len(html_text: str) -> int:
    """Telegram length of an HTML message as displayed (tags dropped, entities decoded)."""
    return _tg_len(_html.unescape(re.sub(r"<[^>]*>", "", html_text)))


def _clip_tg(text: str, cap: int) -> str:
    """Like ``_clip``, but ``cap`` counts UTF-16 code units, as Telegram does."""
    t = (text or "").strip()
    if not t:
        return "(no text)"
    if _tg_len(t) > cap:
        kept: list[str] = []
        used = 0
        for ch in t:
            used += 2 if ord(ch) > 0xFFFF else 1
            if used > cap - 1:         # leave room for the ellipsis
                break
            kept.append(ch)
        t = "".join(kept).rstrip() + "…"
    return _html.escape(t)


def _plan_label(plan: dict) -> str:
    """Button label for one plan: status emoji + task title, version if > 1."""
    emoji = _PLAN_STATUS_EMOJI.get(plan.get("status") or "", "•")
    title = (plan.get("task_title") or plan.get("task_id") or "?").strip()
    ver = plan.get("version") or 1
    suffix = f"  v{ver}" if int(ver) > 1 else ""
    room = _PLAN_LABEL_MAX - len(suffix) - 2   # 2 ≈ emoji + space
    if len(title) > room:
        title = title[: room - 1] + "…"
    return f"{emoji} {title}{suffix}"


def build_plans_view(
    plans: list[dict],
    *,
    offset: int = 0,
    has_prev: bool = False,
    has_next: bool = False,
) -> "tuple[str, InlineKeyboardMarkup]":
    """Render the /plans review queue (pure, sync — unit-testable).

    One tap-to-open button per plan (the plan id rides in ``callback_data``
    as ``plan:view:<id>``), pending listed ahead of implementing. ``⬅️``/``➡️``
    page via ``plan:list:<offset>`` when more exist, and a trailing
    ``🔄 Refresh`` button (``plan:list:0``) is always present so the keyboard
    is never empty and the queue can be re-pulled after acting on a plan.
    Returns ``(message_text, keyboard)``.
    """
    rows: list[list[InlineKeyboardButton]] = []
    for p in plans[:_PLANS_PAGE_SIZE]:
        pid = p.get("id")
        cb = f"plan:view:{pid}"
        # callback_data is capped at 64 bytes by Telegram; plan ids are short
        # (``plan-xxxxxxxx``) but guard defensively so a button always works.
        if not pid or len(cb.encode("utf-8")) > 64:
            continue
        rows.append([InlineKeyboardButton(_plan_label(p), callback_data=cb)])
    shown = len(rows)

    # Pager row — only the arrows that lead somewhere.
    nav: list[InlineKeyboardButton] = []
    if has_prev:
        nav.append(InlineKeyboardButton(
            "⬅️ Prev",
            callback_data=f"plan:list:{max(0, offset - _PLANS_PAGE_SIZE)}",
        ))
    if has_next:
        nav.append(InlineKeyboardButton(
            "➡️ More",
            callback_data=f"plan:list:{offset + _PLANS_PAGE_SIZE}",
        ))
    if nav:
        rows.append(nav)

    rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="plan:list:0")])

    if shown:
        text = "🗒 Plans awaiting your review — tap one to read, approve, or decline."
        if offset or has_next:
            text += f"\nPage {offset // _PLANS_PAGE_SIZE + 1}"
        text += "\n🟠 pending · ⚙️ implementing"
    elif has_prev:
        text = "No more plans — tap ⬅️ Prev to go back."
    else:
        text = "✅ No plans awaiting review — nothing to approve right now."
    return text, InlineKeyboardMarkup(rows)


def build_plan_detail_view(
    plan: dict,
    *,
    tzname: str | None = None,
) -> "tuple[str, InlineKeyboardMarkup]":
    """Render one plan (HTML) with its review actions.

    The plan body is an *expandable blockquote* — long plans collapse to a
    few lines and expand in place on tap. The title and body are clipped
    before escaping, so the markup stays intact and the displayed card fits
    Telegram's 4096-character limit. A ``pending`` plan gets Approve /
    Decline / Revise buttons; any other status is read-only (with its impl
    session shown when present). Send/edit with ``ParseMode.HTML``. Returns
    ``(html_text, keyboard)``.
    """
    tz = _safe_zone(tzname)
    pid = str(plan.get("id") or "?")
    status = plan.get("status") or "?"
    emoji = _PLAN_STATUS_EMOJI.get(status, "•")
    task_title = _clip(
        str(plan.get("task_title") or plan.get("task_id") or "?"), _PLAN_TITLE_MAX,
    )
    version = plan.get("version") or 1
    ptype = plan.get("plan_type") or "generic"

    header = (
        f"🗒 <b>{task_title}</b>\n"
        f"{emoji} {status} · plan <code>{_html.escape(pid)}</code> v{version}"
    )
    if ptype and ptype != "generic":
        header += f" · {_html.escape(str(ptype))}"
    created = plan.get("created_at") or ""
    if created:
        day, hm = _fmt_local(created, tz)
        if day:
            header += f"\n<i>proposed {day} {hm}</i>"
    if plan.get("impl_session_id"):
        header += f"\nimpl: <code>{_html.escape(str(plan['impl_session_id']))}</code>"
    if plan.get("feedback"):
        header += f"\n<b>Revision feedback:</b> {_clip(str(plan['feedback']), 300)}"

    head = f"{header}\n\n"
    # Telegram applies its limit to the displayed text, so the body gets
    # whatever room the displayed header leaves.
    budget = min(_PLAN_BODY_MAX, _TG_TEXT_MAX - _tg_visible_len(head))
    body = _clip_tg(str(plan.get("content") or ""), budget)
    text = f"{head}<blockquote expandable>{body}</blockquote>"

    rows: list[list[InlineKeyboardButton]] = []
    if status == "pending":
        rows.append([
            InlineKeyboardButton("✅ Approve", callback_data=f"plan:approve:{pid}"),
            InlineKeyboardButton("❌ Decline", callback_data=f"plan:decline:{pid}"),
        ])
        rows.append([InlineKeyboardButton("✍️ Revise", callback_data=f"plan:revise:{pid}")])
    rows.append([InlineKeyboardButton("🗒 Plans", callback_data="plan:list:0")])
    return text, InlineKeyboardMarkup(rows)


def build_plan_confirm_view(
    plan: dict, action: str,
) -> "tuple[str, InlineKeyboardMarkup]":
    """Confirmation card for a consequential action (approve/decline).

    Both actions are one-way (approve spawns an implementation session;
    decline closes the task), so a fat-finger tap gets a second step. Plain
    text (no parse mode). ``◀️ Back`` returns to the plan detail. Returns
    ``(message_text, keyboard)``.
    """
    pid = str(plan.get("id") or "?")
    title = (plan.get("task_title") or plan.get("task_id") or "?")
    if action == "approve":
        text = (
            f"✅ Approve the plan for “{title}”?\n\n"
            "This starts an implementation session that carries out the plan."
        )
        rows = [
            [InlineKeyboardButton(
                "✅ Yes, approve & implement", callback_data=f"plan:approveok:{pid}")],
            [InlineKeyboardButton("◀️ Back", callback_data=f"plan:view:{pid}")],
        ]
    else:  # decline
        text = (
            f"❌ Decline the plan for “{title}”?\n\n"
            "This closes the task as done. To ask for a new version instead, "
            "go back and use ✍️ Revise."
        )
        rows = [
            [InlineKeyboardButton(
                "🗑 Yes, decline & close", callback_data=f"plan:declineok:{pid}")],
            [InlineKeyboardButton("◀️ Back", callback_data=f"plan:view:{pid}")],
        ]
    return text, InlineKeyboardMarkup(rows)


class TelegramChannel(BaseChannel):
    """Telegram bot channel.

    Handles the Telegram bot transport: polling, commands, auth.
    Delegates session management and agent execution to the ChannelRouter.
    """

    def __init__(
        self, config: Callable[[], NerveConfig], router: ChannelRouter,
    ):
        self._config = config
        self.router = router
        self._app: Application | None = None
        self._allowed_users: set[int] = set(self.config.telegram.allowed_users)
        self._notification_service = None  # Set after service is created
        self._watchdog_task: asyncio.Task | None = None
        self._transcription_task: asyncio.Task | None = None
        self._transcription_retry: asyncio.TimerHandle | None = None
        self._transcription_recheck = False
        # Stops an install in progress when the bot stops (see stop()).
        self._transcription_stop = threading.Event()
        # Arrival order per chat: a message reaches the router only after
        # the ones before it did (see _ChatOrder).
        self._order = _ChatOrder()
        # An album's first part keeps its turn until the album is delivered.
        self._media_group_turns: dict[_MediaGroupKey, _Turn] = {}
        self._stopping = False
        self._last_update_time: float = 0.0  # monotonic, set on any incoming update
        # Album parts can still be passing the inbox and interceptors.
        self._media_group_admissions: dict[_MediaGroupKey, set[asyncio.Future[None]]] = {}
        self._media_groups: dict[_MediaGroupKey, list[tuple[Update, _Turn | None]]] = {}
        self._media_group_tasks: dict[_MediaGroupKey, asyncio.Task] = {}
        # A /new body can still be preparing when a reply to its command arrives.
        self._pending_new_reply_routes: dict[tuple[int, int], str] = {}
        # Message cache for reaction context: message_id -> (chat_id, text_snippet)
        self._message_cache: collections.OrderedDict[int, tuple[int, str]] = (
            collections.OrderedDict()
        )
        self._message_cache_max = 200
        # Rate limiter for replies to unauthorized users: user_id -> monotonic ts
        self._unauth_reply_times: dict[int, float] = {}
        # /plans revise flow: (chat_id, prompt_message_id) ->
        # (plan_id, user_id, monotonic ts). A reply to one of these ForceReply
        # prompts from the user who tapped Revise is revision feedback, not a
        # message for the agent (see _handle_message).
        self._plan_revise_prompts: dict[tuple[int, int], tuple[str, int, float]] = {}

    def set_notification_service(self, service) -> None:
        """Wire the notification service for callback query handling."""
        self._notification_service = service

    @property
    def bot_username(self) -> str | None:
        """The bot's ``@username`` once ``Application.initialize()`` ran, else ``None``.

        Read by the setup page so the process that comes up after the restart
        can offer the ``t.me`` pairing link without a second ``getMe``. Never
        raises: a half-built application answers ``None``.
        """
        app = self._app
        if app is None:
            return None
        try:
            bot = app.bot
            name = getattr(bot, "username", None)
        except Exception:  # noqa: BLE001 — python-telegram-bot raises before initialize()
            return None
        return str(name) if name else None

    @property
    def allowed_users(self) -> frozenset[int]:
        """The allow-list the running bot honours (a frozen copy)."""
        return frozenset(self._allowed_users)

    @property
    def config(self) -> NerveConfig:
        """The live config, resolved per read rather than captured.

        The bot outlives every reload, and ``dm_policy`` decides on each update
        whether a stranger may talk to the agent. Holding the start-up object
        meant a reload that tightened ``open`` to ``pairing`` reported success
        and authorized everyone until the daemon was restarted.

        Only the reads that happen per use follow from this. The bot token was
        handed to the Application at build time and ``allowed_users`` was copied
        into a set, so both still need a restart.
        """
        return self._config()

    @property
    def name(self) -> str:
        return "telegram"

    @property
    def capabilities(self) -> ChannelCapability:
        caps = (
            ChannelCapability.SEND_TEXT
            | ChannelCapability.MARKDOWN
            | ChannelCapability.TYPING_INDICATOR
            | ChannelCapability.REACTIONS
            | ChannelCapability.SEND_FILES
        )
        if self.config.telegram.stream_mode == "partial":
            caps |= ChannelCapability.STREAMING
        return caps

    @property
    def constraints(self) -> ChannelConstraints:
        return ChannelConstraints(
            max_message_length=MAX_MSG_LEN,
            min_edit_interval=EDIT_INTERVAL,
            supports_message_edit=True,
        )

    # ------------------------------------------------------------------ #
    #  Lifecycle                                                           #
    # ------------------------------------------------------------------ #

    def _build_application(self) -> Application:
        """Build a PTB Application with robust connection settings."""
        builder = (
            Application.builder()
            .token(self.config.telegram.bot_token)
            # Process updates concurrently so /stop can interrupt a running
            # message handler instead of being queued behind it.
            .concurrent_updates(True)
            # TCP keepalive on the polling connection — prevents NAT/firewall
            # from silently dropping the long-poll connection
            .get_updates_socket_options(_TCP_KEEPALIVE_OPTS)
            # Separate connection pool for polling vs sending, so a stuck
            # outbound request can't starve the polling connection
            .get_updates_connection_pool_size(1)
            .get_updates_read_timeout(10)
            .get_updates_connect_timeout(10)
            .get_updates_pool_timeout(1.0)
        )
        app = builder.build()

        # A CommandHandler wins over the generic MessageHandler in this group,
        # so commands need the source hook on their own callback.
        app.add_handler(CommandHandler(
            "start", self._source_routed_command(self._handle_start),
        ))
        # Never persist a one-time pairing code in the source buffer.
        app.add_handler(CommandHandler(
            "pair", self._source_routed_command(self._handle_pair, collect=False),
        ))
        app.add_handler(CommandHandler(
            "session", self._handle_session,
        ))
        app.add_handler(CommandHandler(
            "sessions", self._source_routed_command(self._handle_sessions),
        ))
        app.add_handler(CommandHandler(
            "plans", self._source_routed_command(self._handle_plans),
        ))
        app.add_handler(CommandHandler(
            "star", self._source_routed_command(self._handle_star),
        ))
        app.add_handler(CommandHandler(
            "unstar", self._source_routed_command(self._handle_unstar),
        ))
        app.add_handler(CommandHandler(
            "new", self._handle_new_session,
        ))
        app.add_handler(CommandHandler(
            "stop", self._source_routed_command(self._handle_stop),
        ))
        app.add_handler(CommandHandler(
            "restart", self._source_routed_command(self._handle_restart),
        ))
        app.add_handler(CommandHandler(
            "doctor", self._source_routed_command(self._handle_doctor),
        ))
        app.add_handler(CommandHandler(
            "reply", self._source_routed_command(self._handle_reply),
        ))
        app.add_handler(CallbackQueryHandler(self._handle_callback_query))
        app.add_handler(MessageHandler(
            filters.TEXT | filters.PHOTO | filters.COMMAND | filters.Sticker.ALL
            # A GIF sets ``document`` too, so Document.ALL takes it.
            | filters.Document.ALL | filters.VOICE | filters.AUDIO
            | filters.VIDEO | filters.VIDEO_NOTE,
            self._handle_message,
        ))
        app.add_handler(MessageReactionHandler(self._handle_reaction))
        app.add_error_handler(self._handle_error)

        return app

    async def start(self) -> None:
        """Start the Telegram bot."""
        if not self.config.telegram.bot_token:
            logger.warning("Telegram bot token not configured")
            return

        self._stopping = False
        self._app = self._build_application()

        await self._app.initialize()
        await self._app.start()
        await self._app.updater.start_polling(
            # Do NOT drop updates that queued while we were offline.
            # `nerve restart` (and any daemon respawn) goes through this
            # startup path; with drop_pending_updates=True, every message
            # the user sent during the restart window was silently discarded
            # by Telegram and never redelivered — a real "lost message" bug.
            # Telegram retains updates ~24h and only advances the offset once
            # we fetch them, so False makes a restart pick up the backlog.
            # The watchdog _rebuild() path already uses False; keep parity.
            drop_pending_updates=False,
            # Retry initial connection indefinitely — don't give up on
            # transient network errors during startup
            bootstrap_retries=-1,
            # Explicitly request all update types — the default set excludes
            # message_reaction, and auto-detection only works via
            # Application.run_polling(), not Updater.start_polling().
            allowed_updates=Update.ALL_TYPES,
        )
        self._last_update_time = time.monotonic()
        logger.info("Telegram bot started polling (with TCP keepalive)")

        self._announce_auth_state()

        # Launch watchdog for monitoring + recovery
        self._watchdog_task = asyncio.create_task(
            self._run_watchdog(), name="telegram-polling-watchdog",
        )
        self._start_transcription()

    def _start_transcription(self, *, force: bool = False) -> None:
        if self._transcription_retry is not None:
            self._transcription_retry.cancel()
            self._transcription_retry = None
        if self._stopping:
            return
        self._transcription_task = asyncio.create_task(
            self._prepare_transcription(force=force), name="telegram-transcription-setup",
        )

    def reconsider_transcription(self) -> str | None:
        """Try the voice model again now: transcription was turned on, or its model changed.

        Called by the config reload. Starts :meth:`_prepare_transcription`
        in the background, past the day's wait after a failure. If an
        install is running, stop it and check the new settings once it exits.
        Returns a line for the reload summary, or None when the bot is not
        running or transcription is off.
        """
        settings = getattr(self.config, "transcription", None)
        if self._app is None or settings is None or not settings.enabled:
            return None
        if self._transcription_task is not None and not self._transcription_task.done():
            from nerve.transcription import cancel

            self._transcription_recheck = True
            cancel(self._transcription_stop)
        else:
            self._start_transcription(force=True)
        return "checking the voice model in the background"

    async def _prepare_transcription(self, *, force: bool = False) -> None:
        """Install the local Whisper model for voice messages, if this host runs one.

        Voice messages come only from Telegram, so the bot's start is when
        it happens, in the background: the first start downloads the model
        recommended for the host (minutes), later starts find it ready. A
        host where no model fits is skipped, and so is
        ``transcription.enabled: false``. A failed attempt waits a day,
        unless *force* (turning transcription on again, see
        :meth:`reconsider_transcription`).
        """
        from nerve.transcription import (
            RETRY_AFTER_SECONDS, InstallError, ensure_installed, environment_retry_delay, last_failure,
        )

        while not self._stopping:
            force = force or self._transcription_recheck
            self._transcription_recheck = False
            settings = getattr(self.config, "transcription", None)
            if settings is None or not settings.enabled:
                return
            self._transcription_stop = threading.Event()
            model = None
            delay = None
            started_at = time.time()
            try:
                model = await asyncio.to_thread(
                    ensure_installed, settings,
                    progress=lambda line: logger.info("Voice transcription: %s", line),
                    stop=self._transcription_stop,
                    force=force,
                )
            except InstallError as error:
                if not error.cancelled:
                    delay = RETRY_AFTER_SECONDS
                    logger.warning(
                        "Voice transcription: installing the model failed; voice messages "
                        "stay files, next attempt in a day (or: nerve setup-transcription): %s", error,
                    )
            except OSError as error:
                # A full disk can prevent writing both the environment and its
                # failure marker. The running bot can still schedule a retry.
                delay = RETRY_AFTER_SECONDS
                logger.warning("Voice transcription: filesystem update failed; retrying in a day: %s", error)
            except Exception:  # noqa: BLE001 - never the bot's problem
                logger.exception("Voice transcription: preparing the model failed")

            if self._transcription_recheck:
                continue
            if model:
                logger.info("Voice transcription: voice messages are transcribed locally with %s", model)
                remaining = environment_retry_delay()
                # The installer may have skipped a refresh just before its
                # retry window opened. Do not lose the retry on that edge.
                if remaining is not None and remaining + (time.time() - started_at) > 0:
                    delay = max(0.0, remaining)
            else:
                failure = last_failure()
                if failure and (not settings.model or failure["model"] == settings.model):
                    retry_at = failure["at"] + RETRY_AFTER_SECONDS
                    if retry_at > started_at:
                        delay = max(0.0, retry_at - time.time())
            if delay is not None and self._app is not None and not self._stopping:
                self._transcription_retry = asyncio.get_running_loop().call_later(
                    delay, self._start_transcription,
                )
            return

    def _announce_auth_state(self) -> None:
        """Log how DM authorization is configured — loudly when it matters.

        A fresh install with an empty allowlist used to be silently dead:
        the bot polled fine but rejected every DM with only a log line.
        Now pairing mode generates a code and tells the operator what to do.
        """
        tg = self.config.telegram
        if tg.dm_policy == "open":
            logger.warning(
                "telegram.dm_policy is 'open' — ANY Telegram user can talk to "
                "this bot and use the agent. Set dm_policy: pairing unless you "
                "really want this."
            )
            return
        if not self._allowed_users:
            from nerve import pairing

            code = pairing.get_or_create_pairing_code()
            logger.info(
                "Telegram: no allowed_users configured — pairing mode active. "
                "In a private chat, send the bot:  /pair %s  to authorize "
                "your account "
                "(code valid for 1h; run `nerve pair` to get a fresh one).",
                code,
            )

    async def stop(self) -> None:
        self._stopping = True
        # An install of the voice model runs in a worker thread; without this
        # the shutdown would wait for a download of up to an hour.
        from nerve.transcription import cancel as cancel_transcription_install

        cancel_transcription_install(self._transcription_stop)
        if self._transcription_retry is not None:
            self._transcription_retry.cancel()
            self._transcription_retry = None
        if self._transcription_task and not self._transcription_task.done():
            self._transcription_task.cancel()
        if self._watchdog_task and not self._watchdog_task.done():
            self._watchdog_task.cancel()
            try:
                await self._watchdog_task
            except asyncio.CancelledError:
                pass
        if self._app:
            await self._app.updater.stop()
            await self._app.stop()
            await self._app.shutdown()

    # ------------------------------------------------------------------ #
    #  Watchdog — monitor both Updater and Application health              #
    # ------------------------------------------------------------------ #

    async def _run_watchdog(self) -> None:
        """Monitor Telegram bot health and log diagnostics.

        Checks BOTH the Updater (fetches updates from Telegram) AND the
        Application (processes updates from queue → handlers).  Previous
        versions only checked the Updater, missing cases where the
        Application's update-processing task crashed silently.
        """
        check_count = 0
        while not self._stopping:
            try:
                await asyncio.sleep(WATCHDOG_INTERVAL)
            except asyncio.CancelledError:
                break

            if self._app is None or self._stopping:
                break

            check_count += 1
            status = self._get_health_status()

            # Periodic heartbeat
            if check_count % WATCHDOG_HEARTBEAT_EVERY == 0:
                logger.info(
                    "Telegram watchdog: %s (check #%d, last_update=%s, queue=%d)",
                    status["summary"], check_count,
                    status["last_update_ago"], status["queue_size"],
                )

            if not status["healthy"]:
                logger.warning(
                    "Telegram bot unhealthy: %s (queue=%d, last_update=%s) — rebuilding",
                    status["summary"], status["queue_size"],
                    status["last_update_ago"],
                )
                try:
                    await self._rebuild()
                    logger.info("Telegram bot rebuilt successfully")
                except Exception as e:
                    logger.error("Telegram bot rebuild failed: %s", e, exc_info=True)

    def _get_health_status(self) -> dict:
        """Check health of both Updater and Application."""
        now = time.monotonic()
        stale_sec = now - self._last_update_time if self._last_update_time > 0 else 0
        last_ago = f"{stale_sec:.0f}s ago" if self._last_update_time > 0 else "never"

        result = {
            "healthy": True,
            "summary": "ok",
            "last_update_ago": last_ago,
            "queue_size": 0,
        }

        if not self._app:
            result.update(healthy=False, summary="no Application")
            return result

        # --- Check update queue ---
        # If updates pile up in the queue, the Application isn't consuming them
        try:
            result["queue_size"] = self._app.update_queue.qsize()
        except Exception:
            pass

        # --- Check Updater (the part that fetches from Telegram) ---
        updater = self._app.updater
        if not updater or not updater.running:
            result.update(healthy=False, summary="updater not running")
            return result

        polling_task: asyncio.Task | None = getattr(
            updater, "_Updater__polling_task", None,
        )
        if polling_task is not None and polling_task.done():
            exc = None
            try:
                exc = polling_task.exception()
            except (asyncio.CancelledError, asyncio.InvalidStateError):
                pass
            result.update(
                healthy=False,
                summary=f"polling task dead (exception: {exc})",
            )
            return result

        # --- Check Application (the part that processes updates → handlers) ---
        fetcher_task: asyncio.Task | None = getattr(
            self._app, "_Application__update_fetcher_task", None,
        )
        if fetcher_task is not None and fetcher_task.done():
            exc = None
            try:
                exc = fetcher_task.exception()
            except (asyncio.CancelledError, asyncio.InvalidStateError):
                pass
            result.update(
                healthy=False,
                summary=f"update fetcher task dead (exception: {exc})",
            )
            return result

        # --- Check for backed-up queue (Application alive but not consuming) ---
        if result["queue_size"] > 10:
            result.update(
                healthy=False,
                summary=f"update queue backed up ({result['queue_size']} pending)",
            )
            return result

        return result

    async def _rebuild(self) -> None:
        """Tear down and rebuild the entire PTB Application."""
        old_app = self._app
        self._app = self._build_application()

        await self._app.initialize()
        await self._app.start()
        await self._app.updater.start_polling(
            drop_pending_updates=False,
            bootstrap_retries=-1,
            allowed_updates=Update.ALL_TYPES,
        )
        self._last_update_time = time.monotonic()

        # Best-effort cleanup of the old app
        if old_app:
            try:
                await asyncio.wait_for(old_app.updater.stop(), timeout=5)
            except Exception:
                pass
            try:
                await asyncio.wait_for(old_app.stop(), timeout=5)
            except Exception:
                pass
            try:
                await asyncio.wait_for(old_app.shutdown(), timeout=5)
            except Exception:
                pass

    # ------------------------------------------------------------------ #
    #  Outbound: send complete message                                     #
    # ------------------------------------------------------------------ #

    async def send(self, message: OutboundMessage) -> None:
        """Send a message to a Telegram chat."""
        if self._app is None:
            return
        chat_id = int(message.target)
        text = message.text
        # Split long messages
        for i in range(0, len(text), MAX_MSG_LEN):
            chunk = text[i:i + MAX_MSG_LEN]
            html_chunk = _md_to_tg_html(chunk)
            try:
                sent = await self._app.bot.send_message(
                    chat_id=chat_id,
                    text=html_chunk,
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                sent = await self._app.bot.send_message(
                    chat_id=chat_id,
                    text=chunk,
                )
            self._cache_message(sent.message_id, chat_id, chunk)
            await self._record_reply_route(sent.message_id, chat_id, message.session_id)

    def format_response(self, text: str) -> str:
        """Return text unchanged.

        Long messages must NOT be truncated here: send() already splits text into
        MAX_MSG_LEN-sized chunks and delivers them as sequential messages. Truncating
        first (the old behaviour) defeated that chunking and dropped the tail of long
        replies with a "... (truncated)" marker.
        """
        return text

    # ------------------------------------------------------------------ #
    #  Streaming protocol                                                  #
    # ------------------------------------------------------------------ #

    async def send_placeholder(self, target: str, session_id: str) -> str | None:
        """Send a placeholder message for streaming. Returns message_id."""
        if self._app is None:
            return None
        chat_id = int(target)
        msg = await self._app.bot.send_message(chat_id=chat_id, text="⏳")
        return str(msg.message_id)

    async def edit_message(
        self, target: str, message_id: str, text: str,
        *, throttle: bool = False,
    ) -> None:
        """Edit a previously sent message (for streaming updates).

        Telegram limits edits per chat and one chat is one session here, so
        the caller's per-adapter interval already covers it and ``throttle``
        needs no extra shedding.
        """
        if self._app is None:
            return
        chat_id = int(target)
        html_text = _md_to_tg_html(text)
        try:
            await self._app.bot.edit_message_text(
                chat_id=chat_id,
                message_id=int(message_id),
                text=html_text,
                parse_mode=ParseMode.HTML,
            )
        except Exception as exc:
            exc_str = str(exc)
            if "message is not modified" in exc_str.lower():
                return  # Already up-to-date — don't clobber with plain text
            logger.warning("edit_message HTML failed: %s", exc)
            # Fallback: send without formatting if HTML parsing fails
            try:
                await self._app.bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=int(message_id),
                    text=text,
                )
            except Exception:
                pass
        # Update cache with the latest text (streaming overwrites placeholder)
        self._cache_message(int(message_id), int(target), text)

    async def delete_message(self, target: str, message_id: str) -> None:
        """Delete a previously sent message."""
        if self._app is None:
            return
        try:
            await self._app.bot.delete_message(
                chat_id=int(target), message_id=int(message_id),
            )
        except Exception as exc:
            logger.warning("delete_message failed: %s", exc)

    async def send_typing(self, target: str) -> None:
        """Show typing indicator."""
        if self._app is None:
            return
        await self._app.bot.send_chat_action(
            chat_id=int(target),
            action=ChatAction.TYPING,
        )

    # ------------------------------------------------------------------ #
    #  Reactions: set emoji on a message                                    #
    # ------------------------------------------------------------------ #

    async def set_reaction(self, target: str, message_id: int, emoji: str) -> None:
        """Set an emoji reaction on a Telegram message."""
        if self._app is None:
            return
        await self._app.bot.set_message_reaction(
            chat_id=int(target),
            message_id=message_id,
            reaction=[emoji],
        )

    # ------------------------------------------------------------------ #
    #  Stickers: send a sticker by file_id                                 #
    # ------------------------------------------------------------------ #

    async def send_sticker(self, target: str, sticker: str) -> None:
        """Send a sticker to a Telegram chat by file_id."""
        if self._app is None:
            return
        await self._app.bot.send_sticker(
            chat_id=int(target),
            sticker=sticker,
        )

    # ------------------------------------------------------------------ #
    #  Files: deliver a workspace file as a Telegram document             #
    # ------------------------------------------------------------------ #

    async def send_file(
        self, target: str, file_path: str, *, session_id: str | None = None,
    ) -> bool:
        """Deliver a file to a Telegram chat as a document attachment.

        Size limits are enforced by the Telegram API itself (50 MiB on
        api.telegram.org, up to 2 GiB on self-hosted Bot API servers).
        A reply to the document routes to ``session_id`` (see
        ``_record_reply_route``).
        """
        if self._app is None:
            return False
        path = Path(file_path)
        if not path.is_file():
            return False
        try:
            chat_id = int(target)
            sent = await self._app.bot.send_document(
                chat_id=chat_id,
                document=path,
                filename=path.name,
            )
            if session_id and sent is not None:
                await self._record_reply_route(sent.message_id, chat_id, session_id)
            return True
        except Exception as e:
            logger.warning("send_file: send_document failed for %s: %s", target, e)
            return False

    # ------------------------------------------------------------------ #
    #  Message cache (for reaction context)                                #
    # ------------------------------------------------------------------ #

    def _cache_message(self, message_id: int, chat_id: int, text: str) -> None:
        """Store a message snippet in the LRU cache for reaction lookups."""
        snippet = text[:200] if text else ""
        if not snippet:
            return
        self._message_cache[message_id] = (chat_id, snippet)
        # Move to end (most recent) and evict oldest if over limit
        self._message_cache.move_to_end(message_id)
        while len(self._message_cache) > self._message_cache_max:
            self._message_cache.popitem(last=False)

    # ------------------------------------------------------------------ #
    #  Reply routing (reply → originating session)                         #
    # ------------------------------------------------------------------ #

    def _reply_routing_enabled(self) -> bool:
        """Whether reply→origin-session routing is on (a telegram config flag).

        On by default. ``false`` restores the old behaviour: a reply is then
        context-only and lands in the active session, and none of the resolve /
        reject machinery runs. Routes are still recorded (see
        ``_record_reply_route``), so turning the flag back on covers earlier
        messages too. Read live per message so a config reload can flip it
        without a restart.
        """
        return bool(self.config.telegram.reply_routes_to_origin_session)

    async def _record_reply_route(
        self, message_id: int, chat_id: int, session_id: str,
    ) -> None:
        """Remember which session a Telegram message belongs to.

        Lets a later user REPLY to that message route back to that session
        (see ``_resolve_reply``). Recorded whether or not routing is enabled:
        the flag gates routing, and a map that only filled while the flag was
        on would start empty the day it is turned on. Keyed per chat —
        message ids repeat across chats, so keying on the id alone would let
        one chat clobber another chat's identically-numbered message.

        Stored in ``channel_reply_routes`` so it survives a restart. A failed
        write is logged and otherwise ignored: the route is auxiliary to the
        message it rides on, and losing it only degrades a later reply to the
        nudge, whereas raising would abort the send or drop the inbound message.
        """
        if not session_id:
            return
        try:
            await self.router.engine.db.record_reply_route(
                "telegram", str(chat_id), str(message_id), session_id,
            )
        except Exception as e:
            logger.warning(
                "Could not record reply route for message %s in chat %s: %s",
                message_id, chat_id, e,
            )

    async def _lookup_reply_route(
        self, message_id: int, chat_id: int,
    ) -> str | None:
        """Session that produced ``message_id`` in ``chat_id``, or None.

        The key is per-chat, so a ``message_id`` from one chat can never
        route a reply into a session bound to a different chat. A notification
        card delivered before routes were stored has no route row; its
        delivery record still names the session that raised it. A failed
        lookup is logged and resolves to None, which the caller turns into
        the nudge rather than a dropped message.
        """
        pending = self._pending_new_reply_routes.get((chat_id, message_id))
        if pending is not None:
            return pending
        db = self.router.engine.db
        target, provider_id = str(chat_id), str(message_id)
        try:
            session_id = await db.lookup_reply_route("telegram", target, provider_id)
            if session_id:
                return session_id
            delivered = await db.find_notification_for_delivery(
                "telegram", target, provider_id,
            )
        except Exception as e:
            logger.warning(
                "Could not look up the reply route for message %s in chat %s: %s",
                message_id, chat_id, e,
            )
            return None
        return (delivered or {}).get("session_id") or None

    async def _resolve_reply(
        self, reply_message_id: int | None, chat_id: int,
    ) -> tuple[str, str | None]:
        """Decide how to route an inbound message given its reply target.

        Returns ``(action, session_id)``:

        - ``("active", None)`` — not a reply; use the chat's active session
          (the default; plain messages are unchanged).
        - ``("route", sid)``  — a reply to a message this bot produced whose
          session is still live; route there and make it active.
        - ``("reject", None)`` — a reply we cannot tie to a live session (the
          message was never recorded or its route was pruned, or its session
          is gone/archived). The caller nudges the user and drops the message
          WITHOUT starting a turn — an explicit reply is never silently
          delivered to the active session, which would be a mis-route.
        """
        if reply_message_id is None:
            return ("active", None)
        session_id = await self._lookup_reply_route(reply_message_id, chat_id)
        if not session_id:
            return ("reject", None)
        try:
            row = await self.router.get_session(session_id)
        except Exception:
            row = None
        if not row or row.get("status") == "archived":
            return ("reject", None)
        return ("route", session_id)

    async def _delivery_session(
        self, routed_session: str | None, channel_key: str,
        arrival: SessionSelection | None = None,
    ) -> str:
        """The session an inbound message will actually be delivered to:
        the explicit reply target if one resolved, else the chat's active
        session. Recorded against the incoming message id so a later reply to
        it — including the user replying to their OWN message — routes back to
        the same session.
        """
        if routed_session:
            return routed_session
        return await self.router.get_active_session(channel_key, source="telegram", arrival=arrival)

    # ------------------------------------------------------------------ #
    #  Auth                                                                #
    # ------------------------------------------------------------------ #

    def _is_authorized(self, user_id: int) -> bool:
        """Check if a user may talk to the bot.

        dm_policy "open" authorizes everyone (a startup warning is logged).
        Otherwise the allowed_users allowlist applies; an empty allowlist
        blocks everyone (fail closed) until a user pairs via /pair.
        """
        if self.config.telegram.dm_policy == "open":
            return True
        if not self._allowed_users:
            # No whitelist configured — block everyone (fail closed)
            logger.warning("No allowed_users configured — rejecting user %d", user_id)
            return False
        return user_id in self._allowed_users

    def _should_reply_unauthorized(self, user_id: int) -> bool:
        """Rate-limit replies to unauthorized users (once per 10 min each)."""
        now = time.monotonic()
        if now - self._unauth_reply_times.get(user_id, 0.0) < 600:
            return False
        self._unauth_reply_times[user_id] = now
        # Bound the dict so strangers can't grow it unboundedly
        if len(self._unauth_reply_times) > 500:
            for uid, _ in sorted(
                self._unauth_reply_times.items(), key=lambda kv: kv[1],
            )[:250]:
                self._unauth_reply_times.pop(uid, None)
        return True

    # ------------------------------------------------------------------ #
    #  Command handlers — delegate to router for session management        #
    # ------------------------------------------------------------------ #

    def _touch(self) -> None:
        """Record that we received an update from Telegram."""
        self._last_update_time = time.monotonic()

    def _source_routed_command(
        self,
        callback: Callable[[Update, Any], Awaitable[None]],
        *,
        collect: bool = True,
    ) -> Callable[[Update, Any], Awaitable[None]]:
        """Add source routing to a command without changing PTB precedence."""

        async def wrapped(update: Update, context: Any) -> None:
            chat = update.effective_chat
            user = update.effective_user
            message = update.message
            if chat is None or user is None or message is None:
                return

            source = self.config.telegram.source
            if collect and source.enabled and source.allow_conversations:
                await self._observe(
                    update,
                    handled=self._is_authorized(user.id),
                )
            await callback(update, context)

        return wrapped

    async def _observe_selection_command(self, update: Update, *, handled: bool) -> None:
        source = self.config.telegram.source
        if source.enabled and source.allow_conversations:
            await self._observe(update, handled=handled)

    async def _handle_start(self, update: Update, context: Any) -> None:
        """Handle /start command."""
        self._touch()
        user_id = update.effective_user.id
        if not self._is_authorized(user_id):
            logger.warning("Unauthorized /start from user %d", user_id)
            # In pairing mode, tell the user how to pair instead of going
            # silent — surfacing their ID is the single most useful hint.
            if (
                self.config.telegram.dm_policy == "pairing"
                and self._should_reply_unauthorized(user_id)
            ):
                await update.message.reply_text(
                    "This Nerve instance isn't paired with your account.\n"
                    f"Your Telegram ID: {user_id}\n\n"
                    "To pair, run `nerve pair` on the server, then open a "
                    "private chat with me and send:\n"
                    "/pair <code>"
                )
            return
        await update.message.reply_text(
            "Connected to Nerve. Send me a message to start chatting.\n\n"
            "Replying to a message continues the session it belongs to. "
            "/new [message] starts a fresh session, with the message as its "
            "first turn if given. /sessions lists and switches sessions."
        )

    async def _handle_pair(self, update: Update, context: Any) -> None:
        """Authorize a user who sends /pair <code> in a private chat."""
        self._touch()
        chat = update.effective_chat
        user = update.effective_user
        message = update.message
        if chat is None or user is None or message is None:
            return
        if (
            chat.type != "private"
            or user.is_bot
            or getattr(message, "sender_chat", None) is not None
        ):
            logger.warning("Ignoring /pair outside a private human chat")
            return
        user_id = user.id

        if self._is_authorized(user_id):
            await update.message.reply_text("Already paired — you're authorized.")
            return

        if self.config.telegram.dm_policy != "pairing":
            logger.warning("Ignoring /pair from user %d (dm_policy != pairing)", user_id)
            return

        from nerve import pairing
        from nerve.config import append_telegram_allowed_user

        args = getattr(context, "args", None) or []
        code = args[0].strip() if args else ""
        if not code:
            if self._should_reply_unauthorized(user_id):
                await update.message.reply_text(
                    "Usage: /pair <code>\n"
                    "Get the code by running `nerve pair` on the server."
                )
            return

        if not pairing.verify_pairing_code(code):
            logger.warning("Failed /pair attempt from user %d", user_id)
            if self._should_reply_unauthorized(user_id):
                await update.message.reply_text(
                    "Invalid or expired code. Run `nerve pair` on the server "
                    "to get a fresh one."
                )
            return

        # Refuse to pair under lockdown — allowed users must come from the
        # tracked remote config, not a local runtime edit. Check BEFORE the
        # in-memory add so lockdown isn't bypassed for the current run.
        from nerve.config import LockdownError, is_locked

        if is_locked():
            await update.message.reply_text(
                "This instance is locked (remote-only). Add your Telegram user "
                "to telegram.allowed_users in the workspace config repo instead."
            )
            return

        # Success: authorize in memory and persist to config.local.yaml
        self._allowed_users.add(user_id)
        try:
            append_telegram_allowed_user(self.config.config_dir, user_id)
            # The running bot honours the new id already, so the next config
            # reload must not report telegram.allowed_users as waiting on a
            # restart: tell the restart bookkeeping this value is live.
            #
            # Recorded exactly as it landed on disk — the startup list with
            # the id appended — because the bookkeeping compares lists with
            # ``!=``: a sorted set would read as a change whenever the file's
            # order is not ascending (a hand-written [333, 111], or pairing an
            # id smaller than one already present).
            from nerve import config_reload

            started = config_reload.startup_config()
            base = list(
                started.telegram.allowed_users if started is not None
                else self.config.telegram.allowed_users
            )
            config_reload.note_applied(
                "telegram.allowed_users",
                base if user_id in base else [*base, user_id],
            )
        except LockdownError:
            # Belt-and-suspenders: config was locked between the check and here.
            self._allowed_users.discard(user_id)
            await update.message.reply_text(
                "This instance is locked (remote-only) — pairing is disabled."
            )
            return
        except Exception:
            # Includes paths.InsecureFileError (nothing was saved). The user is
            # paired only until restart, and the reply says so.
            logger.exception("Paired user %d but failed to persist to config", user_id)
            await update.message.reply_text(
                "Paired for this run, but saving to config failed — check "
                "server logs. Add your ID to telegram.allowed_users manually "
                "to make it permanent."
            )
            return
        logger.info("Telegram user %d paired successfully", user_id)
        await update.message.reply_text(
            "✓ Paired. You're now authorized — send me a message to start chatting."
        )
        logger.info("Telegram user authorized: %d", user_id)

    async def _handle_session(self, update: Update, context: Any) -> None:
        """Handle /session <id> — switch active session."""
        self._touch()
        chat, user, message = update.effective_chat, update.effective_user, update.message
        if chat is None or user is None or message is None:
            return
        if not self._is_authorized(user.id):
            await self._observe_selection_command(update, handled=False)
            return
        channel_key = f"telegram:{chat.id}"

        args = context.args
        if not args:
            await self._observe_selection_command(update, handled=True)
            current = await self.router.get_active_session(channel_key, source="telegram")
            await message.reply_text(
                f"Current session: `{current}`", parse_mode=ParseMode.MARKDOWN,
            )
            return

        session_id = args[0]
        error = None
        try:
            await self.router.switch_session(channel_key, session_id)
        except ValueError as exc:
            error = str(exc)
        await self._observe_selection_command(update, handled=True)
        if error is not None:
            await message.reply_text(error)
        else:
            await message.reply_text(
                f"Switched to session: `{session_id}`", parse_mode=ParseMode.MARKDOWN,
            )

    async def _sessions_view_for(
        self, channel_key: str, offset: int = 0,
    ) -> "tuple[str, InlineKeyboardMarkup]":
        """Build the inline-keyboard sessions view for a channel.

        Shared by /sessions and the button-press handler so both render the
        same page. Only interactive (telegram/web) sessions that have history
        are switch targets — cron/automation sessions are never listed — and the
        store pins the current session first with starred (kept-alive) ones
        ahead of the rest, so an idle starred session is never buried. Filtering
        and ordering happen in SQL; we fetch one extra row to learn whether a
        further page exists.
        """
        offset = max(0, offset)
        current = await self.router.get_last_session(channel_key)
        page = await self.router.list_interactive_sessions(
            limit=_SESSIONS_PAGE_SIZE + 1, offset=offset, current_id=current,
        )
        has_next = len(page) > _SESSIONS_PAGE_SIZE
        return build_sessions_view(
            page[:_SESSIONS_PAGE_SIZE], current,
            offset=offset, has_prev=offset > 0, has_next=has_next,
        )

    async def _handle_sessions(self, update: Update, context: Any) -> None:
        """Handle /sessions — native inline keyboard to switch session routing.

        Each recent session is a tap-to-switch button (current marked ✓); the
        id rides in the button's callback_data, so no id copy-paste is needed.
        """
        self._touch()
        if not self._is_authorized(update.effective_user.id):
            return
        channel_key = f"telegram:{update.effective_chat.id}"
        text, markup = await self._sessions_view_for(channel_key)
        await update.message.reply_text(text, reply_markup=markup)

    # ------------------------------------------------------------------ #
    #  /plans — review queue (approve / decline / revise from chat)        #
    # ------------------------------------------------------------------ #

    async def _plans_view_for(
        self, offset: int = 0,
    ) -> "tuple[str, InlineKeyboardMarkup]":
        """Build the /plans review-queue view for the given page.

        Plans are global (not chat-scoped), matching the WebUI: pending ones
        (the actionable state) are listed ahead of implementing ones, each
        newest-first from the store. Rows are fetched up to the end of the
        requested page plus one more, which tells whether a further page
        exists, so every page is reachable however long the queue grows.
        """
        offset = max(0, offset)
        need = offset + _PLANS_PAGE_SIZE + 1
        plans = await self.router.list_plans(status="pending", limit=need)
        if len(plans) < need:
            plans = plans + await self.router.list_plans(
                status="implementing", limit=need - len(plans),
            )
        page = plans[offset:offset + _PLANS_PAGE_SIZE]
        has_next = len(plans) > offset + _PLANS_PAGE_SIZE
        return build_plans_view(
            page, offset=offset, has_prev=offset > 0, has_next=has_next,
        )

    async def _handle_plans(self, update: Update, context: Any) -> None:
        """Handle /plans — native inline keyboard to review pending plans.

        Each plan is a tap-to-open button; the plan id rides in the button's
        callback_data, so approving/declining never needs a copy-pasted id.
        """
        self._touch()
        if not self._is_authorized(update.effective_user.id):
            return
        text, markup = await self._plans_view_for()
        await update.message.reply_text(text, reply_markup=markup)

    async def _edit_plans_list(self, query: Any, offset: int = 0) -> None:
        """Replace the current card with the plans list at ``offset``."""
        text, markup = await self._plans_view_for(offset)
        await self._safe_edit(query, text, markup)

    async def _edit_plan_detail(self, query: Any, plan_id: str) -> None:
        """Render a plan's detail (HTML) into the card in place."""
        plan = await self.router.get_plan(plan_id)
        if not plan:
            await self._edit_plans_list(query)
            return
        text, markup = build_plan_detail_view(plan, tzname=self.config.timezone)
        await self._safe_edit(query, text, markup, parse_mode=ParseMode.HTML)

    async def _handle_plan_button(self, query: Any) -> None:
        """Handle /plans inline-keyboard presses.

        callback_data forms:
          ``plan:list:<offset>``   — (re)show the review queue at a page
          ``plan:view:<id>``       — show a plan's detail + action buttons
          ``plan:approve:<id>``    — confirm-approve card
          ``plan:approveok:<id>``  — approve (spawns an implementation session)
          ``plan:decline:<id>``    — confirm-decline card
          ``plan:declineok:<id>``  — decline (closes the task as done)
          ``plan:revise:<id>``     — prompt (ForceReply) for revision feedback
        """
        if not query.message:
            await query.answer()
            return
        parts = query.data.split(":", 2)
        action = parts[1] if len(parts) > 1 else ""
        arg = parts[2] if len(parts) > 2 else ""

        if action == "list":
            try:
                off = max(0, int(arg))
            except ValueError:
                off = 0
            await query.answer()
            await self._edit_plans_list(query, off)
            return

        if action == "view":
            await query.answer()
            await self._edit_plan_detail(query, arg)
            return

        if action in ("approve", "decline"):
            plan = await self.router.get_plan(arg)
            if not plan:
                await query.answer("That plan is no longer available", show_alert=True)
                await self._edit_plans_list(query)
                return
            if plan.get("status") != "pending":
                await query.answer(
                    f"Plan is {plan.get('status')} — no longer actionable",
                    show_alert=True,
                )
                await self._edit_plan_detail(query, arg)
                return
            await query.answer()
            text, markup = build_plan_confirm_view(plan, action)
            await self._safe_edit(query, text, markup)
            return

        if action == "approveok":
            await self._do_plan_approve(query, arg)
            return
        if action == "declineok":
            await self._do_plan_decline(query, arg)
            return
        if action == "revise":
            await self._start_plan_revise(query, arg)
            return

        await query.answer()

    async def _do_plan_approve(self, query: Any, plan_id: str) -> None:
        """Approve via the shared service, then confirm on the card."""
        from nerve.agent.plan_service import (
            PlanNotFound,
            PlanNotPending,
            TaskNotFound,
            approve_plan,
        )
        try:
            result = await approve_plan(
                db=self.router.engine.db, engine=self.router.engine, plan_id=plan_id,
                # Telegram users are not mapped to local identities yet, so
                # the approval stays unattributed, like other Telegram input.
                actor=None, cause=None,
            )
        except (PlanNotFound, TaskNotFound):
            await query.answer("That plan is no longer available", show_alert=True)
            await self._edit_plans_list(query)
            return
        except PlanNotPending as exc:
            await query.answer(str(exc), show_alert=True)
            await self._edit_plan_detail(query, plan_id)
            return
        except NotAcceptingTurnsError as exc:
            await query.answer(str(exc), show_alert=True)
            return
        await query.answer("Approved — implementation started")
        impl = _html.escape(str(result.get("impl_session_id") or "?"))
        text = (
            "✅ <b>Plan approved.</b>\n"
            f"Implementation session <code>{impl}</code> started."
        )
        markup = InlineKeyboardMarkup(
            [[InlineKeyboardButton("🗒 Plans", callback_data="plan:list:0")]]
        )
        await self._safe_edit(query, text, markup, parse_mode=ParseMode.HTML)

    async def _do_plan_decline(self, query: Any, plan_id: str) -> None:
        """Decline via the shared service, then confirm on the card."""
        from nerve.agent.plan_service import (
            PlanNotFound,
            PlanNotPending,
            TaskNotFound,
            decline_plan,
        )
        try:
            await decline_plan(
                db=self.router.engine.db, engine=self.router.engine, plan_id=plan_id,
                # Telegram users have no local identity yet: unattributed.
                actor=None, cause=None,
            )
        except (PlanNotFound, TaskNotFound):
            await query.answer("That plan is no longer available", show_alert=True)
            await self._edit_plans_list(query)
            return
        except PlanNotPending as exc:
            await query.answer(str(exc), show_alert=True)
            await self._edit_plan_detail(query, plan_id)
            return
        await query.answer("Declined — task closed")
        text = "🗑 <b>Plan declined.</b>\nThe related task was closed as done."
        markup = InlineKeyboardMarkup(
            [[InlineKeyboardButton("🗒 Plans", callback_data="plan:list:0")]]
        )
        await self._safe_edit(query, text, markup, parse_mode=ParseMode.HTML)

    async def _start_plan_revise(self, query: Any, plan_id: str) -> None:
        """Ask for revision feedback via a ForceReply prompt.

        A message that *replies to* this prompt, from the user who tapped
        Revise and within ``_PLAN_REVISE_TTL``, is captured as feedback in
        ``_handle_message`` and dispatched to the planner — Telegram's native
        way to collect a text argument after a button press.
        """
        plan = await self.router.get_plan(plan_id)
        if not plan or plan.get("status") != "pending":
            await query.answer(
                "Only pending plans can be revised", show_alert=True,
            )
            await self._edit_plan_detail(query, plan_id)
            return
        await query.answer()
        title = plan.get("task_title") or plan.get("task_id") or plan_id
        prompt = await query.message.reply_text(
            f"✍️ Reply to this message with revision feedback for the plan "
            f"“{title}”.\nThe planner will produce a new version from your notes.",
            reply_markup=ForceReply(input_field_placeholder="What should change?"),
        )
        self._prune_plan_revise_prompts()
        self._plan_revise_prompts[(query.message.chat.id, prompt.message_id)] = (
            plan_id, query.from_user.id, time.monotonic(),
        )

    async def _submit_plan_revision(
        self, update: Update, plan_id: str, feedback: str,
    ) -> None:
        """Dispatch captured revision feedback to the planner session."""
        from nerve.agent.plan_service import (
            PlanNotFound,
            PlanNotPending,
            TaskNotFound,
            request_plan_revision,
        )
        try:
            result = await request_plan_revision(
                db=self.router.engine.db, engine=self.router.engine,
                plan_id=plan_id, feedback=feedback,
                # Telegram users have no local identity yet: unattributed.
                actor=None, cause=None,
            )
        except (PlanNotFound, TaskNotFound):
            await update.message.reply_text("That plan no longer exists.")
            return
        except (PlanNotPending, ValueError, NotAcceptingTurnsError) as exc:
            await update.message.reply_text(str(exc))
            return
        await update.message.reply_text(
            f"✍️ Revision requested for plan {plan_id}. Feedback sent to the "
            f"planner ({result['session_id']}); a new version will appear in /plans."
        )

    def _prune_plan_revise_prompts(self) -> None:
        """Forget Revise prompts left unanswered for longer than the TTL."""
        cutoff = time.monotonic() - _PLAN_REVISE_TTL
        for key, (_plan_id, _user_id, started) in list(self._plan_revise_prompts.items()):
            if started < cutoff:
                del self._plan_revise_prompts[key]

    async def _maybe_consume_plan_revision(self, update: Update) -> bool:
        """Consume a reply to a /plans revise prompt as revision feedback.

        Returns True (message handled — do not route to the agent) only when
        the message replies to an open Revise prompt in this chat and comes
        from the user who tapped Revise. Several prompts can be open at once;
        each reply goes to the plan of the prompt it answers. Any other
        message falls through to normal routing.
        """
        chat = update.effective_chat
        msg = update.message
        user = update.effective_user
        reply_to = getattr(msg, "reply_to_message", None) if msg else None
        if not chat or not user or not reply_to:
            return False
        self._prune_plan_revise_prompts()
        key = (chat.id, reply_to.message_id)
        pending = self._plan_revise_prompts.get(key)
        if not pending or pending[1] != user.id:
            return False
        del self._plan_revise_prompts[key]
        plan_id = pending[0]
        feedback = (msg.text or "").strip()
        if not feedback:
            await msg.reply_text("No feedback given — revision cancelled.")
            return True
        await self._submit_plan_revision(update, plan_id, feedback)
        return True

    async def _handle_star(self, update: Update, context: Any) -> None:
        """Handle /star — star the current session so it never auto-closes."""
        await self._set_current_starred(update, True)

    async def _handle_unstar(self, update: Update, context: Any) -> None:
        """Handle /unstar — clear the current session's kept-alive flag."""
        await self._set_current_starred(update, False)

    async def _set_current_starred(self, update: Update, starred: bool) -> None:
        self._touch()
        if not self._is_authorized(update.effective_user.id):
            return
        channel_key = f"telegram:{update.effective_chat.id}"
        current = await self.router.get_last_session(channel_key)
        if not current:
            await update.message.reply_text("No active session to star.")
            return
        try:
            await self.router.set_session_starred(current, starred)
        except ValueError as e:
            await update.message.reply_text(str(e))
            return
        if starred:
            await update.message.reply_text(
                "⭐ Session starred — it won't auto-close when idle."
            )
        else:
            await update.message.reply_text(
                "☆ Session unstarred — normal auto-close applies."
            )

    async def _handle_new_session(self, update: Update, context: Any) -> None:
        """Handle /new [message] and switch to a fresh session.

        Stop the previous turn only if the backend can address that turn.

        Text after the command is the new session's first message, delivered
        through the same pipeline as a plain message but with the new session
        forced as the target. A reply's routing is bypassed, so this is how to
        answer a message without continuing the session it came from.
        """
        self._touch()
        chat, user, message = update.effective_chat, update.effective_user, update.message
        if chat is None or user is None or message is None:
            return
        if not self._is_authorized(user.id):
            await self._observe_selection_command(update, handled=False)
            return

        # Keep the command text intact, including multi-line prompts.
        parts = (message.text or "").split(maxsplit=1)
        first_message = parts[1] if len(parts) > 1 else ""
        previous, previous_turn, session_id = await self.router.replace_active_session(
            f"telegram:{chat.id}", source="telegram", first_message=bool(first_message),
        )
        reply_key = chat.id, message.message_id
        if first_message:
            self._pending_new_reply_routes[reply_key] = session_id
        try:
            await self._observe_selection_command(update, handled=True)
            if previous and previous_turn is not None and await self.router.stop_session(
                previous, expected_turn=previous_turn,
            ):
                await message.reply_text(
                    f"Stopped session `{previous}`.", parse_mode=ParseMode.MARKDOWN,
                )
            await message.reply_text(
                f"New session: `{session_id}`", parse_mode=ParseMode.MARKDOWN,
            )
            if first_message:
                await self._deliver_message(update, first_message, session_id=session_id)
        finally:
            if first_message:
                if self._pending_new_reply_routes.get(reply_key) == session_id:
                    del self._pending_new_reply_routes[reply_key]
                self.router.release_first_message(session_id)

    async def _handle_stop(self, update: Update, context: Any) -> None:
        """Handle /stop — stop the currently running session."""
        self._touch()
        if not self._is_authorized(update.effective_user.id):
            return
        chat_id = update.effective_chat.id
        channel_key = f"telegram:{chat_id}"

        session_id = await self.router.get_last_session(channel_key)
        if not session_id:
            await update.message.reply_text("No active session.")
            return

        # The turn only: background agents keep running. A runtime that
        # cannot spare them is not stopped, and the answer says why.
        result = await self.router.stop_turn(session_id)
        note = turn_stop_note(result, session_id)
        if note:
            await update.message.reply_text(note, parse_mode=ParseMode.MARKDOWN)
        elif result.get("turn") in ("stopped", "killed"):
            await update.message.reply_text(
                f"Stopped session `{session_id}`.",
                parse_mode=ParseMode.MARKDOWN,
            )
        else:
            await update.message.reply_text("Nothing running to stop.")

    async def _handle_restart(self, update: Update, context: Any) -> None:
        """Handle /restart — run ``nerve restart`` to restart the daemon."""
        self._touch()
        if not self._is_authorized(update.effective_user.id):
            return
        await update.message.reply_text("Restarting Nerve...")
        logger.info("Restart requested by Telegram user %d", update.effective_user.id)
        subprocess.Popen(
            [sys.executable, "-m", "nerve", "restart"],
            start_new_session=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    async def _handle_doctor(self, update: Update, context: Any) -> None:
        """Handle /doctor — run health checks and return the report."""
        self._touch()
        if not self._is_authorized(update.effective_user.id):
            return
        from nerve.cli import doctor_report
        report = doctor_report(self.config)
        await update.message.reply_text(
            f"```\n{report}\n```",
            parse_mode=ParseMode.MARKDOWN,
        )

    # ------------------------------------------------------------------ #
    #  Message handler — construct InboundMessage and delegate             #
    # ------------------------------------------------------------------ #

    async def _file_bytes(self, media: Any, saved: Path | None = None) -> bytes:
        """The bytes of a Telegram file: from *saved* when the bot saved it, else fetched."""
        if saved is not None:
            try:
                return await asyncio.to_thread(saved.read_bytes)
            except OSError as e:
                logger.warning("Saved attachment %s is unreadable, fetching it: %s", saved, e)
        tg_file = await media.get_file()
        return bytes(await tg_file.download_as_bytearray())

    async def _save_attachment(self, message: Any, session_id: str | None) -> Path | None:
        """Save the file on *message* in the upload directory of *session_id*.

        With ``telegram.save_attachments`` on, the file goes to
        ``<workspace>/.uploads/<session id>/`` and into ``uploaded_files``,
        like a file uploaded in the web UI, so deleting the session deletes
        it. Returns the path, or None: saving is off, the message has no file
        (see ``_saved_file``), the file is over the Bot API download limit,
        or the save failed. A file this session already has — the same
        Telegram ``file_unique_id``, as when a message replies to it — is not
        fetched again.
        """
        if not session_id or not getattr(self.config.telegram, "save_attachments", True):
            return None
        found = _saved_file(message)
        if found is None:
            return None
        media, name, media_type = found
        if (getattr(media, "file_size", None) or 0) > self._MAX_DOWNLOAD_SIZE:
            return None

        from nerve.gateway.routes.files import session_upload_dir

        directory = session_upload_dir(session_id, self.config.workspace)
        if directory is None:
            logger.warning("Session id %r names no upload directory; not saving", session_id)
            return None
        unique = getattr(media, "file_unique_id", None) or uuid.uuid4().hex
        file_id = hashlib.sha256(
            f"telegram:{session_id}:{unique}".encode("utf-8"),
        ).hexdigest()[:16]
        db = self.router.engine.db
        try:
            record = await db.get_uploaded_file(file_id)
            # The recorded name, in this workspace: it may have moved since.
            path = directory / (Path(record["disk_path"]).name if record else f"{file_id}_{name}")
            if record and path.is_file():
                return path
            data = await self._file_bytes(media)
            await asyncio.to_thread(_write_saved_file, path, data)
            if record is None:
                try:
                    await db.save_uploaded_file(
                        file_id=file_id,
                        session_id=session_id,
                        filename=name,
                        media_type=media_type,
                        file_type=(
                            "image" if media_type in self._IMAGE_MIMES
                            else "pdf" if media_type == "application/pdf"
                            else "file"
                        ),
                        file_size=len(data),
                        disk_path=str(path),
                    )
                except Exception:
                    # Two deliveries of one file at once (a message and a
                    # quick reply to it): the other one recorded it first.
                    if await db.get_uploaded_file(file_id) is None:
                        # Unrecorded, nothing would ever delete it.
                        path.unlink(missing_ok=True)
                        raise
        except Exception as e:
            logger.warning("Failed to save Telegram attachment %s: %s", name, e)
            return None
        return path

    def _describe_media(self, message: Any) -> str:
        """The line naming a voice message, audio, video or video note, else "".

        Read without a download, so it is the same whether or not the file
        was saved.
        """
        for attribute, label in _MEDIA_LABELS:
            media = getattr(message, attribute, None)
            if not media:
                continue
            parts: list[str] = []
            if attribute == "audio":
                title = " – ".join(
                    p for p in (
                        _label_text(getattr(media, "performer", None)),
                        _label_text(getattr(media, "title", None)),
                    ) if p
                )
                parts.append(title or _label_text(getattr(media, "file_name", None)))
            elif attribute == "video":
                parts.append(_label_text(getattr(media, "file_name", None)))
            parts.append(_media_duration(media))
            size = getattr(media, "file_size", None) or 0
            if size:
                parts.append(_format_size(size))
            parts.append(getattr(media, "mime_type", None) or "")
            details = ", ".join(p for p in parts if p)
            line = f"[{label}: {details}]" if details else f"[{label}]"
            if size > self._MAX_DOWNLOAD_SIZE:
                line += "\n(File too large to download)"
            return line
        return ""

    async def _transcribe(self, message: Any, session_id: str | None) -> str:
        """The transcript of the voice message or video note on *message*, or "".

        Only with ``transcription.enabled`` and its model installed (see
        :mod:`nerve.transcription` and ``_prepare_transcription``); audio
        files are not transcribed. The saved copy is transcribed, and its
        transcript kept beside it, so a later reply to the same voice
        message does not run the model again. With
        ``telegram.save_attachments`` off, a temporary copy is used and
        removed. Never raises: without a transcript the message goes on as
        a file.
        """
        settings = getattr(self.config, "transcription", None)
        if settings is None or not settings.enabled:
            return ""
        try:
            media = getattr(message, "voice", None) or getattr(message, "video_note", None)
            if not media or (getattr(media, "file_size", None) or 0) > self._MAX_DOWNLOAD_SIZE:
                return ""
            from nerve.transcription import chosen_model, is_installed

            # Not installed (yet: _prepare_transcription may still be at it,
            # or no model fits this host): the voice message stays a file.
            if not is_installed(chosen_model(settings)):
                return ""
            typing = asyncio.create_task(self._keep_typing(message))
            try:
                return await self._run_transcription(message, media, session_id, settings)
            finally:
                typing.cancel()
        except Exception as e:  # noqa: BLE001 - the message goes on without it
            logger.warning("Could not transcribe a voice message: %s", e)
            return ""

    async def _run_transcription(
        self, message: Any, media: Any, session_id: str | None, settings: Any,
    ) -> str:
        from nerve.transcription import transcribe, transcript_cache_path, transcription_home

        length = _media_seconds(media)
        saved = await self._save_attachment(message, session_id)
        if saved is not None:
            result = await transcribe(
                settings, saved, cache=transcript_cache_path(saved), duration=length,
            )
            return result.text if result else ""
        temporary = transcription_home() / "tmp" / f"{uuid.uuid4().hex}.audio"
        abandoned = threading.Event()

        def write_temporary(data: bytes) -> None:
            try:
                _write_saved_file(temporary, data)
            finally:
                # A cancelled await does not stop the writer thread.
                if abandoned.is_set():
                    temporary.unlink(missing_ok=True)

        try:
            data = await self._file_bytes(media)
            await asyncio.to_thread(write_temporary, data)
            result = await transcribe(settings, temporary, duration=length)
        finally:
            abandoned.set()
            temporary.unlink(missing_ok=True)
        return result.text if result else ""

    @staticmethod
    async def _keep_typing(message: Any) -> None:
        """Show "typing…" while a voice message is transcribed (Telegram drops it after ~5 s)."""
        reply_chat_action = getattr(message, "reply_chat_action", None)
        if not callable(reply_chat_action):
            return
        while True:
            try:
                await reply_chat_action(ChatAction.TYPING)
            except Exception:  # noqa: BLE001 - only an indicator
                return
            await asyncio.sleep(4)

    async def _echo_transcript(
        self, message: Any, transcript: str, chat_id: int, session_id: str | None,
    ) -> None:
        """Answer a voice message with its transcript, before the agent's reply.

        Sent by the channel rather than asked of the agent, so the person
        always sees what was heard. A reply to the echo routes to the same
        session as a reply to the voice message. Never raises.
        """
        for chunk in _utf16_chunks(f"🎙 {transcript}", MAX_MSG_LEN):
            try:
                sent = await message.reply_text(chunk)
                sent_id = getattr(sent, "message_id", None)
                if session_id and isinstance(sent_id, int):
                    await self._record_reply_route(sent_id, chat_id, session_id)
            except Exception as e:  # noqa: BLE001 - the turn goes on regardless
                logger.warning("Could not send the transcript to chat %s: %s", chat_id, e)
                return

    async def _message_attachments(
        self, message: Any, session_id: str | None, *,
        sticker: bool = True, inline_documents: bool = True,
    ) -> tuple[list[dict[str, str]], str]:
        """Content blocks and context text for the attachment on one message.

        What is read inline stays as it was: a photo or an image as an image
        block, a PDF as a document block, text and ZIP contents in the text,
        a sticker as its image. Voice messages, audio and video are named.
        With ``telegram.save_attachments`` on, the file is also saved for
        *session_id* (see ``_save_attachment``) and the text gives its path,
        so the agent can open what cannot be read inline. *sticker* is off
        for a replied-to message, whose sticker was never read.
        *inline_documents* off names a document without reading it inline:
        an album holds up to ten, which inline could overrun the request.
        """
        blocks: list[dict[str, str]] = []
        lines: list[str] = []
        saved = await self._save_attachment(message, session_id)

        image = await self._extract_image(message, saved)
        if image:
            blocks.append(image)
        if sticker:
            sticker_image, sticker_context = await self._extract_sticker(message)
            if sticker_context:
                lines.append(sticker_context)
            if sticker_image:
                blocks.append(sticker_image)
        doc_blocks, doc_context = await self._extract_document(
            message, saved, inline=inline_documents,
        )
        if doc_context:
            lines.append(doc_context)
        blocks.extend(doc_blocks)
        media_line = self._describe_media(message)
        if media_line:
            lines.append(media_line)

        if saved is not None:
            if getattr(message, "photo", None):
                lines.append("[Photo]")
            lines.append(f"[Saved to {saved}]")
        return blocks, "\n".join(lines)

    async def _extract_image(
        self, message: Any, saved: Path | None = None,
    ) -> dict[str, str] | None:
        """Download and base64-encode an image from a Telegram message.

        *saved* is the photo's saved copy, read instead of a second download.
        """
        if message.photo:
            # Telegram provides multiple resolutions; pick the largest
            photo = message.photo[-1]
            data = await self._file_bytes(photo, saved)
            return {
                "type": "base64",
                "media_type": "image/jpeg",
                "data": base64.b64encode(data).decode("utf-8"),
            }
        return None

    async def _extract_sticker(
        self, message: Any,
    ) -> tuple[dict[str, str] | None, str]:
        """Extract sticker image and context text from a Telegram message.

        Returns (image_dict_or_None, context_text).
        Static stickers (.webp) are downloaded as full images.
        Animated/video stickers use their thumbnail instead.
        """
        sticker = getattr(message, "sticker", None)
        if not sticker:
            return None, ""

        emoji = sticker.emoji or ""
        set_name = sticker.set_name or ""
        file_id = sticker.file_id

        # Build human-readable context
        parts = []
        if emoji:
            parts.append(emoji)
        if set_name:
            parts.append(f'set "{set_name}"')
        context = f'[Sticker: {", ".join(parts)}, file_id: {file_id}]'

        # Download image — static stickers are WEBP; animated/video use thumbnail
        image: dict[str, str] | None = None
        try:
            if sticker.is_animated or sticker.is_video:
                thumb = sticker.thumbnail
                if thumb:
                    tg_file = await thumb.get_file()
                    data = await tg_file.download_as_bytearray()
                    image = {
                        "type": "base64",
                        "media_type": "image/webp",
                        "data": base64.b64encode(bytes(data)).decode("utf-8"),
                    }
            else:
                tg_file = await sticker.get_file()
                data = await tg_file.download_as_bytearray()
                image = {
                    "type": "base64",
                    "media_type": "image/webp",
                    "data": base64.b64encode(bytes(data)).decode("utf-8"),
                }
        except Exception as e:
            logger.warning("Failed to download sticker image: %s", e)

        return image, context

    # Known text-like MIME types (beyond text/*)
    _TEXT_MIME_EXTRAS: set[str] = {
        "application/json",
        "application/xml",
        "application/javascript",
        "application/x-yaml",
        "application/yaml",
        "application/toml",
        "application/x-sh",
        "application/x-python",
        "application/sql",
        "application/x-httpd-php",
        "application/xhtml+xml",
        "application/csv",
    }

    # Extensions treated as text when MIME type is missing or generic. Shared
    # with the Slack channel and with the archive unpacker, so a file type
    # read inline here is read inline everywhere.
    _TEXT_EXTENSIONS = TEXT_EXTENSIONS

    _IMAGE_MIMES: set[str] = {"image/jpeg", "image/png", "image/gif", "image/webp"}

    _ARCHIVE_MIMES: set[str] = {"application/zip", "application/x-zip-compressed"}

    _IMAGE_EXT_TO_MIME = IMAGE_EXT_TO_MIME

    _MAX_TEXT_SIZE: int = MAX_TEXT_SIZE    # 512 KB — inline text cap
    _MAX_DOWNLOAD_SIZE: int = 20_000_000   # ~20 MB — Telegram Bot API limit

    async def _extract_document(
        self, message: Any, saved: Path | None = None, *, inline: bool = True,
    ) -> tuple[list[dict[str, str]], str]:
        """Extract document content and context from a Telegram message.

        Returns (content_blocks, context_text).
        - Text files: blocks=[], context has file content.
        - Images sent as documents: blocks=[image_dict], context has metadata.
        - PDFs: blocks=[pdf_dict], context has metadata.
        - ZIP archives: blocks=[images/pdfs inside], context has metadata + text.
        - Other: blocks=[], context has metadata only.

        *saved* is the document's saved copy, read instead of a second download.
        *inline* off returns the metadata line alone, without a download.
        """
        doc = getattr(message, "document", None)
        if not doc:
            return [], ""

        file_name = _label_text(doc.file_name) or "unnamed"
        mime = doc.mime_type or ""
        size = doc.file_size or 0
        ext = ""
        if "." in file_name:
            ext = "." + file_name.rsplit(".", 1)[-1].lower()

        size_str = _format_size(size)
        meta_line = f"[Document: {file_name} ({size_str}, {mime or 'unknown type'})]"

        # -- Too large to download via Bot API --
        if size > self._MAX_DOWNLOAD_SIZE:
            return [], f"{meta_line}\n(File too large to download)"

        if not inline:
            return [], meta_line

        # -- Text-like files --
        is_text = (
            mime.startswith("text/")
            or mime in self._TEXT_MIME_EXTRAS
            or ext in self._TEXT_EXTENSIONS
        )
        if is_text:
            if size > self._MAX_TEXT_SIZE:
                return [], f"{meta_line}\n(Text file too large to display — {size_str})"
            try:
                data = await self._file_bytes(doc, saved)
                content = data.decode("utf-8", errors="replace")
                return [], f"{meta_line}\n```\n{content}\n```"
            except Exception as e:
                logger.warning("Failed to download text document %s: %s", file_name, e)
                return [], meta_line

        # -- Image files sent as documents --
        if mime in self._IMAGE_MIMES:
            try:
                data = await self._file_bytes(doc, saved)
                image = {
                    "type": "base64",
                    "media_type": mime,
                    "data": base64.b64encode(data).decode("utf-8"),
                }
                return [image], meta_line
            except Exception as e:
                logger.warning("Failed to download image document %s: %s", file_name, e)
                return [], meta_line

        # -- PDF --
        if mime == "application/pdf" or ext == ".pdf":
            try:
                data = await self._file_bytes(doc, saved)
                pdf_block = {
                    "type": "base64",
                    "media_type": "application/pdf",
                    "data": base64.b64encode(data).decode("utf-8"),
                }
                return [pdf_block], meta_line
            except Exception as e:
                logger.warning("Failed to download PDF %s: %s", file_name, e)
                return [], meta_line

        # -- ZIP archives --
        if mime in self._ARCHIVE_MIMES or ext == ".zip":
            return await self._extract_zip(doc, file_name, meta_line, saved)

        # -- Other binary files — metadata only --
        return [], meta_line

    async def _extract_zip(
        self, doc: Any, file_name: str, meta_line: str, saved: Path | None = None,
    ) -> tuple[list[dict[str, str]], str]:
        """Extract ZIP archive contents — text inline, images/PDFs as blocks.

        The 20 MB download cap is on the compressed archive, so the bounds on
        what it expands to live in :mod:`nerve.channels.archives`, shared with
        the Slack channel.
        """
        try:
            data = await self._file_bytes(doc, saved)
        except Exception as e:
            logger.warning("Failed to download ZIP %s: %s", file_name, e)
            return [], meta_line

        return extract_zip(data, meta_line)

    def _is_delivery_only_sink(self, chat: Any) -> bool:
        """True when ``chat`` is an opted-in group/supergroup notification sink.

        ``notifications.telegram_chat_id`` can be pointed at a dedicated group
        so pushes (the notify tool, async questions/approvals) land there
        instead of the owner's DM. When ``notifications.delivery_only_sink`` is
        enabled, such a group is delivery-only: an inbound update must not start
        an agent turn.

        Gated behind the opt-in flag (default off) so an existing install that
        used a group as the sink and still chatted there is unaffected. Only
        groups and supergroups qualify: a DM sink (chat id == the user's own
        private chat) stays interactive regardless. Inline-button callbacks are
        handled separately, so questions/approvals delivered here stay
        answerable.
        """
        notif = self.config.notifications
        if not getattr(notif, "delivery_only_sink", False):
            return False
        notif_chat = notif.telegram_chat_id
        return bool(notif_chat) and chat.id == notif_chat and chat.type in ("group", "supergroup")
    @property
    def observation(self) -> ObservationPolicy:
        """The source grant, rebuilt per read so reloads apply at once."""
        source = self.config.telegram.source
        return ObservationPolicy(
            enabled=source.enabled,
            conversations=PatternGate(
                "chat",
                allow=list(source.allow_conversations),
                deny=list(source.deny_conversations),
            ),
            senders=PatternGate(
                "sender",
                allow=list(source.allow_senders),
                deny=list(source.deny_senders),
            ),
        )

    async def _observe(self, update: Update, handled: bool = False) -> None:
        """Buffer a group message for the source inbox, if the grant allows.

        Asked of every group message, whatever ``telegram.allowed_users``
        decided: the source is its own grant, so a sender being authorized
        neither earns nor forfeits a place in the inbox. ``handled`` says the
        live route accepted this message, and by default that is where it
        stops — one message should not arrive twice.
        ``include_handled_messages`` turns the copy back on for a source
        meant as a record.

        Private chats are never a source. A stranger's DM is a refusal, and
        filing it away is not what the silence led them to expect; a group an
        operator listed is a different matter.

        The bot must be a group administrator, or have privacy mode disabled
        via BotFather, for Telegram to deliver ordinary group traffic at all.
        Without that it only sees commands and replies to itself, and this
        collects almost nothing however the grant is written.
        """
        # Cheapest gates first: this runs on every message now, not only the
        # ones from a sender the allowlist refused.
        source = self.config.telegram.source
        if not source.enabled:
            return
        if handled and not source.include_handled_messages:
            return
        policy = self.observation
        if not policy.active:
            return
        chat = update.effective_chat
        user = update.effective_user
        message = update.message
        if chat is None or user is None or message is None:
            return
        if chat.type == "private":
            return
        # Pairing codes are credentials. A command addressed to another bot
        # bypasses our CommandHandler and reaches the generic message handler,
        # so enforce this exclusion at the source gate too.
        text = message.text or message.caption or ""
        words = text.split(maxsplit=1)
        command = words[0].partition("@")[0].casefold() if words else ""
        if command == "/pair":
            return
        # Telegram delivers other bots' messages to group handlers under
        # bot-to-bot mode. Slack drops them via _is_another_app_talking, and
        # two agents feeding each other's inboxes is no better than two
        # agents answering each other.
        if user.is_bot:
            return

        # Only the numeric id is stable. A chat title is set by whoever runs
        # the group, so treating it as allow-eligible would let anyone create
        # a group called "ops-room" and walk into a grant meant for someone
        # else's; a @username is claimable and movable for the same reason.
        # Both stay deny-eligible, where a spoofable name can only ever
        # subtract access.
        conversation = Identity(
            id=str(chat.id),
            self_set_names=tuple(n for n in (chat.username, chat.title) if n),
        )
        sender = Identity(
            id=str(user.id),
            self_set_names=tuple(
                n for n in (
                    user.username, user.full_name, user.first_name, user.last_name,
                ) if n
            ),
        )

        verdict = policy.check(conversation, sender)
        if not verdict.allowed:
            logger.debug("Telegram did not observe a message: %s", verdict.reason)
            return

        text = message.text or message.caption or ""
        attachment = _describe_telegram_attachment(message)
        if attachment:
            text = f"{attachment}\n\n{text}" if text else attachment
        # Neither text nor an attachment is nothing worth a row.
        if not text:
            return

        sent_at = message.date or datetime.now(timezone.utc)
        observed = ObservedMessage(
            channel_name="telegram",
            channel_key=f"telegram:{chat.id}",
            conversation_id=str(chat.id),
            sender_id=str(user.id),
            text=text,
            message_id=str(message.message_id),
            timestamp=sent_at.isoformat(),
            conversation_title=chat.title or chat.username or "",
            sender_name=user.username or user.full_name or "",
            metadata={
                "chat_type": chat.type or "",
                "reply_to_message_id": (
                    str(message.reply_to_message.message_id)
                    if message.reply_to_message
                    else ""
                ),
            },
        )
        await self.router.observe(
            observed,
            ttl_days=self.config.sync.message_ttl_days,
            max_stored_messages=source.max_stored_messages,
        )

    async def _handle_message(self, update: Update, context: Any) -> None:
        """Handle an incoming message — text, a photo, a file or other media — via the router.

        Takes the message's turn in its chat as it arrives (see _ChatOrder),
        before anything is awaited, and gives it up however handling ends.
        """
        chat = getattr(update, "effective_chat", None)
        order: _ChatOrder | None = getattr(self, "_order", None)
        turn = None
        if order is not None and chat is not None:
            turn = order.take(chat.id, self._reply_routing_enabled())
        try:
            await self._handle_message_in_turn(update, turn)
        finally:
            if turn is not None:
                turn.release()
                if turn.album_admission is not None:
                    key, ready = turn.album_admission
                    ready.set_result(None)
                    pending = self._media_group_admissions[key]
                    pending.remove(ready)
                    if not pending:
                        del self._media_group_admissions[key]

    async def _handle_message_in_turn(self, update: Update, turn: _Turn | None) -> None:
        self._touch()
        chat = update.effective_chat
        user = update.effective_user
        message = update.message
        if chat is None or user is None or message is None:
            return
        # Two independent routes, as on Slack. Authorization decides the live
        # one; the source has its own grant and is asked either way, so a
        # group can feed the inbox whether or not its members may also drive
        # the agent.
        handled = self._is_authorized(user.id)
        if turn is not None and handled:
            if group_id := message.media_group_id:
                ready = asyncio.get_running_loop().create_future()
                key = chat.id, group_id
                turn.album_admission = key, ready
                self._media_group_admissions.setdefault(key, set()).add(ready)
            if turn.reply_routing:
                turn.arrival = await self.router.capture_session_selection(f"telegram:{chat.id}")
        await self._observe(update, handled=handled)
        if not handled:
            return

        # A reply to a pending ask_user card is its answer — like a button tap
        # or /reply — not a message for the agent. Checked before the sink
        # gate so a card in the notifications group can be answered there too.
        # An album is a message, not an answer.
        if not update.message.media_group_id and await self._maybe_answer_question_reply(
            update, update.message.text or update.message.caption or "",
        ):
            return

        # Delivery-only notification sink: never start an agent turn on a
        # message that arrives in the notifications group (a one-way channel).
        if self._is_delivery_only_sink(update.effective_chat):
            logger.info(
                "Ignoring inbound message in delivery-only notification chat %s",
                update.effective_chat.id,
            )
            return

        # A reply to a /plans "Revise" ForceReply prompt is revision feedback,
        # not a message for the agent. Intercept before any routing.
        if await self._maybe_consume_plan_revision(update):
            return

        # Media group (album) — collect all parts before processing
        if update.message.media_group_id:
            await self._collect_media_group(update, turn)
            return

        await self._deliver_message(
            update, update.message.text or update.message.caption or "", turn=turn,
        )

    async def _deliver_message(
        self, update: Update, text: str, *, session_id: str | None = None,
        turn: _Turn | None = None,
    ) -> None:
        """Turn one inbound message into an agent turn.

        Builds the agent-facing text (forward origin, reply context and quote,
        attachments on this message and on the replied-to one), picks the
        session and delivers. ``session_id`` forces the target: ``/new <text>``
        passes the session it just created, so the message gets there even as
        a reply — no routing lookup, no rejection. Otherwise a reply routes to
        the session that produced the replied-to message when routing is on,
        and anything else lands in the chat's active session.
        """
        chat_id = update.effective_chat.id
        # A voice message with nothing typed is spoken: its transcript is the
        # message (see the transcription below). A forwarded one is someone
        # else's speech, so it stays context.
        spoken = not text.strip() and not getattr(update.message, "forward_origin", None)

        # Cache for reaction lookups (raw text, before reply-context prefix)
        self._cache_message(update.message.message_id, chat_id, text)

        # Prepend forward origin (if forwarded message)
        forward_context = _format_forward_context(update.message)
        if forward_context:
            text = f"{forward_context}\n\n{text}" if text else forward_context

        # Prepend reply-to context and quote (if replying to a message)
        reply_context = _format_reply_context(update.message)
        if reply_context:
            text = f"{reply_context}\n\n{text}" if text else reply_context
        reply_msg = getattr(update.message, "reply_to_message", None)

        # Reply routing (telegram.reply_routes_to_origin_session, on by default).
        # When off, a reply is context-only and lands in the active session
        # (the target stays None), exactly like a plain message. A forced
        # target skips the lookup altogether: a reply the user sent as
        # /new <text> must never be refused on its way to the session they
        # just asked for.
        reply_routing = turn.reply_routing if turn is not None else self._reply_routing_enabled()
        arrival = await turn.wait() if turn is not None else None
        channel_key = f"telegram:{chat_id}"
        target_session: str | None = session_id
        if target_session is None and reply_routing:
            # Route a reply to the session that produced the replied-to message
            # (and make it active). An unresolvable reply is rejected with a
            # no-LLM nudge rather than mis-routed into the active session.
            action, routed_session = await self._resolve_reply(
                reply_msg.message_id if reply_msg else None, chat_id,
            )
            if action == "reject":
                logger.info(
                    "Telegram reply from chat %s not tied to a live session; nudging",
                    chat_id,
                )
                try:
                    await update.message.reply_text(REPLY_UNRESOLVED_MSG)
                except Exception:
                    logger.error("Failed to send reply-unresolved nudge to chat %s", chat_id)
                return
            if routed_session:
                logger.info("Telegram reply routed to session %s", routed_session)
            target_session = await self._delivery_session(routed_session, channel_key, arrival)
        # With routing off the router resolves the active session again after
        # the downloads and may, rarely, pick another one (a /new meanwhile).
        # The saved path stays valid; the target is not forced, so the
        # router's archived-session retry still applies.
        landing_session = target_session or await self._delivery_session(None, channel_key)

        # Attachments on this message and on the one it replies to. They come
        # after routing because a saved file goes to the landing session.
        images, attachment_context = await self._message_attachments(
            update.message, landing_session,
        )
        # A voice message or video note, transcribed when a local model is
        # installed. Sent alone, its transcript is the request: the person
        # sees it first, then the agent's answer. With text, it is context.
        transcript = await self._transcribe(update.message, landing_session)
        if transcript and spoken:
            self._cache_message(update.message.message_id, chat_id, transcript)
            await self._echo_transcript(update.message, transcript, chat_id, landing_session)
            heard = f"{_TRANSCRIPT_NOTE}\n{transcript}"
            text = f"{text}\n\n{heard}" if text else heard
        elif transcript:
            attachment_context += f"\n[Transcript: {_label_text(transcript)}]"
        if attachment_context:
            text = f"{attachment_context}\n\n{text}" if text else attachment_context
        if reply_msg:
            reply_blocks, reply_attachment_context = await self._message_attachments(
                reply_msg, landing_session, sticker=False,
            )
            reply_transcript = await self._transcribe(reply_msg, landing_session)
            if reply_transcript:
                line = f"[Transcript: {_label_text(reply_transcript)}]"
                reply_attachment_context = (
                    f"{reply_attachment_context}\n{line}" if reply_attachment_context else line
                )
            if reply_attachment_context:
                text = (
                    f"{reply_attachment_context}\n\n{text}" if text
                    else reply_attachment_context
                )
            images.extend(reply_blocks)

        if not text and not images:
            return

        logger.info(
            "Telegram message from %s: %s%s",
            chat_id,
            (text[:80] + ("..." if len(text) > 80 else "")) if text else "(no text)",
            f" [{len(images)} image(s)]" if images else "",
        )

        # Record this inbound message against the session it lands in, so a
        # later reply to it — including the user replying to their own
        # message — routes back to the same session. Recorded with routing
        # off too, so the map is already complete when the flag is turned on.
        await self._record_reply_route(
            update.message.message_id, chat_id, landing_session,
        )

        metadata: dict[str, Any] = {"message_id": update.message.message_id}
        if images:
            metadata["images"] = images

        msg = InboundMessage(
            channel_name="telegram",
            channel_key=channel_key,
            sender_id=str(chat_id),
            text=text,
            session_id=target_session,
            metadata=metadata,
            session_selection_revision=arrival.revision if arrival is not None else None,
            activate_session=session_id is None,
        )

        # In arrival order: a text sent right after a voice message must not
        # reach the agent while the voice message is still being transcribed.
        if turn is not None:
            turn.select(target_session)
            turn.release()

        try:
            if session_id is None:
                await self.router.handle_message(msg)
            else:
                await self.router.handle_message(msg, first_message=True)
        except NotAcceptingTurnsError:
            # The stream adapter already sent the engine's error event.
            logger.info("Draining: refused a message from chat %s", chat_id)
        except Exception as e:
            logger.error("Agent error for chat %s: %s", chat_id, e, exc_info=True)
            try:
                await update.message.reply_text(f"Error: {e}")
            except Exception:
                logger.error("Failed to send error reply to chat %s", chat_id)

    # ------------------------------------------------------------------ #
    #  Reaction handler                                                    #
    # ------------------------------------------------------------------ #

    async def _handle_reaction(self, update: Update, context: Any) -> None:
        """Handle message reaction updates — forward as text to router."""
        self._touch()
        reaction_update = update.message_reaction
        if reaction_update is None:
            return

        user = reaction_update.user
        if user is None or not self._is_authorized(user.id):
            return

        # Delivery-only notification sink: never start an agent turn on a
        # reaction that arrives in the notifications group (a one-way channel).
        if self._is_delivery_only_sink(reaction_update.chat):
            logger.info(
                "Ignoring reaction in delivery-only notification chat %s",
                reaction_update.chat.id,
            )
            return

        chat_id = reaction_update.chat.id
        message_id = reaction_update.message_id

        # Extract new emoji reactions (standard + premium custom emoji)
        emojis = []
        custom_ids = []
        for r in reaction_update.new_reaction:
            emoji = getattr(r, "emoji", None)
            if emoji:
                emojis.append(emoji)
            else:
                custom_id = getattr(r, "custom_emoji_id", None)
                if custom_id:
                    custom_ids.append(custom_id)

        # Resolve premium custom emoji IDs to their base emoji
        if custom_ids:
            try:
                stickers = await self._app.bot.get_custom_emoji_stickers(custom_ids)
                for sticker in stickers:
                    emojis.append(sticker.emoji or f"[premium:{sticker.custom_emoji_id}]")
            except Exception as e:
                logger.warning("Failed to resolve custom emoji: %s", e)
                emojis.extend(f"[premium:{cid}]" for cid in custom_ids)

        if not emojis:
            # Reaction removed — ignore for now
            return

        emoji_str = " ".join(emojis)

        # Look up original message text from cache
        cached = self._message_cache.get(message_id)
        if cached:
            _, original_text = cached
            text = f'[Reaction: {emoji_str} on message: "{original_text}"]'
        else:
            text = f"[Reaction: {emoji_str}]"

        logger.info("Telegram reaction from %s: %s (msg %d)", chat_id, emoji_str, message_id)

        msg = InboundMessage(
            channel_name="telegram",
            channel_key=f"telegram:{chat_id}",
            sender_id=str(chat_id),
            text=text,
            metadata={},
        )

        try:
            await self.router.handle_message(msg)
        except NotAcceptingTurnsError:
            # The stream adapter already sent the engine's error event.
            logger.info("Draining: refused a reaction from chat %s", chat_id)
        except Exception as e:
            logger.error("Agent error for reaction in chat %s: %s", chat_id, e, exc_info=True)

    # ------------------------------------------------------------------ #
    #  Media group (album) collection                                     #
    # ------------------------------------------------------------------ #

    async def _collect_media_group(self, update: Update, turn: _Turn | None = None) -> None:
        """Buffer a media-group message; schedule processing after a short delay.

        The earliest accepted part owns the album's turn, even when
        later parts finish their observation first.
        """
        key = update.effective_chat.id, update.message.media_group_id
        turns: dict[_MediaGroupKey, _Turn] | None = getattr(self, "_media_group_turns", None)
        if turn is not None and turns is not None:
            owner = turns.get(key)
            if owner is None or turn.sequence < owner.sequence:
                turn.hold()
                turns[key] = turn
                if owner is not None:
                    owner.release(owner=True)
        self._media_groups.setdefault(key, []).append((update, turn))

        # Reset the timer — wait for remaining album parts
        task = self._media_group_tasks.get(key)
        if task:
            task.cancel()
        self._media_group_tasks[key] = asyncio.create_task(
            self._process_media_group(key),
        )

    async def _process_media_group(self, key: _MediaGroupKey) -> None:
        """Wait briefly for all album parts, then send as one message."""
        await asyncio.sleep(0.5)

        # Wait only for parts already admitted, not for their delivery
        # turns. An accepted part resets this timer when it joins.
        pending = self._media_group_admissions.get(key)
        if pending:
            await asyncio.wait(tuple(pending), timeout=_ChatOrder.WAIT)
        parts = self._media_groups.pop(key, [])
        parts.sort(key=lambda part: part[1].sequence if part[1] is not None else 0)
        updates = [update for update, _ in parts]
        self._media_group_tasks.pop(key, None)
        turns: dict[_MediaGroupKey, _Turn] | None = getattr(self, "_media_group_turns", None)
        turn = turns.pop(key, None) if turns is not None else None
        try:
            await self._deliver_media_group(updates, turn)
        finally:
            if turn is not None:
                turn.release(owner=True)

    async def _deliver_media_group(self, updates: list[Update], turn: _Turn | None) -> None:
        if not updates:
            return

        chat_id = updates[0].effective_chat.id

        # Caption is usually on the first message only
        text = ""
        for u in updates:
            caption = u.message.text or u.message.caption or ""
            if caption:
                text = caption
                break

        # Prepend forward origin (album forward info is on the first message)
        forward_context = _format_forward_context(updates[0].message)
        if forward_context:
            text = f"{forward_context}\n\n{text}" if text else forward_context

        # Prepend reply-to context (album reply info is on the first message)
        reply_context = _format_reply_context(updates[0].message)
        if reply_context:
            text = f"{reply_context}\n\n{text}" if text else reply_context
        reply_msg = getattr(updates[0].message, "reply_to_message", None)

        # Reply routing (telegram.reply_routes_to_origin_session, on by default).
        # When off, a reply is context-only and lands in the active session
        # (session_id stays None), exactly like a plain message.
        reply_routing = turn.reply_routing if turn is not None else self._reply_routing_enabled()
        arrival = await turn.wait() if turn is not None else None
        channel_key = f"telegram:{chat_id}"
        target_session: str | None = None
        if reply_routing:
            # Route a reply to the session that produced the replied-to message
            # (and make it active). An unresolvable reply is rejected with a
            # no-LLM nudge rather than mis-routed into the active session.
            action, routed_session = await self._resolve_reply(
                reply_msg.message_id if reply_msg else None, chat_id,
            )
            if action == "reject":
                logger.info(
                    "Telegram reply from chat %s not tied to a live session; nudging",
                    chat_id,
                )
                try:
                    await updates[0].message.reply_text(REPLY_UNRESOLVED_MSG)
                except Exception:
                    logger.error("Failed to send reply-unresolved nudge to chat %s", chat_id)
                return
            if routed_session:
                logger.info("Telegram reply routed to session %s", routed_session)
            target_session = await self._delivery_session(routed_session, channel_key, arrival)
        landing_session = target_session or await self._delivery_session(None, channel_key)

        # Every part of the album — photos, videos, documents or audio — then
        # the message it replies to. After routing, because a saved file goes
        # to the landing session. Photos are read inline as before; the
        # documents of an album are named and saved, not read inline.
        images: list[dict[str, str]] = []
        contexts: list[str] = []
        for u in updates:
            blocks, context = await self._message_attachments(
                u.message, landing_session, sticker=False, inline_documents=False,
            )
            images.extend(blocks)
            if context:
                contexts.append(context)
        if contexts:
            attachment_context = "\n\n".join(contexts)
            text = f"{attachment_context}\n\n{text}" if text else attachment_context
        if reply_msg:
            reply_blocks, reply_attachment_context = await self._message_attachments(
                reply_msg, landing_session, sticker=False,
            )
            reply_transcript = await self._transcribe(reply_msg, landing_session)
            if reply_transcript:
                line = f"[Transcript: {_label_text(reply_transcript)}]"
                reply_attachment_context = (
                    f"{reply_attachment_context}\n{line}" if reply_attachment_context else line
                )
            if reply_attachment_context:
                text = (
                    f"{reply_attachment_context}\n\n{text}" if text
                    else reply_attachment_context
                )
            images.extend(reply_blocks)

        if not text and not images:
            return

        logger.info(
            "Telegram media group from %s: %d part(s), %d image(s), caption: %s",
            chat_id, len(updates), len(images),
            (text[:80] + "..." if len(text) > 80 else text) if text else "(none)",
        )

        # Record this inbound message against the session it lands in, so a
        # later reply to it — including the user replying to their own
        # message — routes back to the same session. Recorded with routing
        # off too, so the map is already complete when the flag is turned on.
        await self._record_reply_route(
            updates[0].message.message_id, chat_id, landing_session,
        )

        metadata: dict[str, Any] = {"message_id": updates[0].message.message_id}
        if images:
            metadata["images"] = images

        msg = InboundMessage(
            channel_name="telegram",
            channel_key=channel_key,
            sender_id=str(chat_id),
            text=text,
            session_id=target_session,
            metadata=metadata,
            session_selection_revision=arrival.revision if arrival is not None else None,
        )

        # In arrival order (see _ChatOrder): after what was sent before it.
        if turn is not None:
            turn.select(target_session)
            turn.release(owner=True)

        try:
            await self.router.handle_message(msg)
        except NotAcceptingTurnsError:
            # The stream adapter already sent the engine's error event.
            logger.info("Draining: refused an album from chat %s", chat_id)
        except Exception as e:
            logger.error("Agent error for chat %s: %s", chat_id, e, exc_info=True)
            try:
                await updates[0].message.reply_text(f"Error: {e}")
            except Exception:
                logger.error("Failed to send error reply to chat %s", chat_id)

    # ------------------------------------------------------------------ #
    #  Error handler                                                       #
    # ------------------------------------------------------------------ #

    async def _handle_error(self, update: object, context: Any) -> None:
        """Log errors from the Telegram bot polling/handler pipeline."""
        self._touch()
        logger.error(
            "Telegram update error: %s (update=%s)",
            context.error, update, exc_info=context.error,
        )

    # ------------------------------------------------------------------ #
    #  Notification callback handlers                                      #
    # ------------------------------------------------------------------ #

    async def _safe_edit(
        self, query: Any, text: str, markup: Any, parse_mode: Any = None,
    ) -> None:
        """edit_message_text that never raises.

        "Message is not modified" (re-showing the same view) is expected and
        ignored; any other failure is logged, since the card then stays stale.
        """
        try:
            await query.edit_message_text(
                text=text, reply_markup=markup, parse_mode=parse_mode,
            )
        except Exception as exc:
            if "not modified" not in str(exc).lower():
                logger.warning("Telegram message edit failed: %s", exc)

    async def _edit_session_tail(
        self, query: Any, session_id: str, window: int,
    ) -> None:
        """Render a session's recent history (catch-up view) into the card in place."""
        window = max(1, min(window, _TAIL_MAX))
        session = await self.router.get_session(session_id)
        if not session:
            channel_key = f"telegram:{query.message.chat.id}"
            text, markup = await self._sessions_view_for(channel_key)
            await self._safe_edit(query, text, markup)
            return
        messages = await self.router.get_session_messages(session_id, limit=window)
        total = await self.router.count_session_messages(session_id)
        text, markup = build_session_tail_view(
            session, messages, total, window, self.config.timezone,
        )
        await self._safe_edit(query, text, markup, parse_mode=ParseMode.HTML)

    async def _handle_session_button(self, query: Any) -> None:
        """Handle /sessions inline-keyboard presses.

        callback_data forms:
          ``sess:list``           — (re)show the session switch list (first page)
          ``sess:page:<offset>``  — show the switch list at a pagination offset
          ``sess:new``            — create a fresh session (current keeps running)
          ``sess:<id>``           — switch routing to <id>, then show its history
          ``sesstail:<id>:<win>`` — widen the catch-up window (informational only)

        After a switch/create the card is replaced by that session's recent
        history (native order, oldest→newest) so the user can catch up — which
        matters most when switching into a background session they weren't
        following.
        """
        if not query.message:
            await query.answer()
            return
        channel_key = f"telegram:{query.message.chat.id}"
        data = query.data

        if data == "sess:list":
            await query.answer()
            text, markup = await self._sessions_view_for(channel_key)
            await self._safe_edit(query, text, markup)
            return

        if data.startswith("sess:page:"):
            try:
                page_offset = max(0, int(data.rsplit(":", 1)[1]))
            except (IndexError, ValueError):
                page_offset = 0
            await query.answer()
            text, markup = await self._sessions_view_for(channel_key, page_offset)
            await self._safe_edit(query, text, markup)
            return

        if data.startswith("sesstail:"):
            parts = data.split(":")
            sid = parts[1] if len(parts) > 1 else ""
            try:
                window = int(parts[2])
            except (IndexError, ValueError):
                window = _TAIL_WINDOW
            await query.answer()
            await self._edit_session_tail(query, sid, window)
            return

        # sess:new / sess:<id>
        target = data.split(":", 1)[1]
        sid = target
        try:
            if target == "new":
                sid = await self.router.create_session(
                    channel_key, source="telegram",
                )
                await query.answer("Started a new session")
            else:
                await self.router.switch_session(channel_key, target)
                await query.answer("Switched")
        except ValueError:
            await query.answer(
                "That session is no longer available", show_alert=True,
            )
            text, markup = await self._sessions_view_for(channel_key)
            await self._safe_edit(query, text, markup)
            return
        await self._edit_session_tail(query, sid, _TAIL_WINDOW)

    async def _handle_callback_query(self, update: Update, context: Any) -> None:
        """Handle inline keyboard button presses for notification questions."""
        self._touch()
        query = update.callback_query
        if not query or not query.data:
            return

        if not self._is_authorized(query.from_user.id):
            await query.answer("Unauthorized", show_alert=True)
            return

        # /sessions inline keyboard: switch/create/list + history buttons.
        if (
            query.data.startswith("sess:")
            or query.data.startswith("sesstail:")
        ):
            await self._handle_session_button(query)
            return

        # /plans inline keyboard: list/view/approve/decline/revise.
        if query.data.startswith("plan:"):
            await self._handle_plan_button(query)
            return

        # Parse callback_data: "notif:{notification_id}:{answer}"
        # or, from a question button, "notifopt:{notification_id}:{option index}".
        parts = query.data.split(":", 2)
        if len(parts) < 3 or parts[0] not in ("notif", "notifopt"):
            await query.answer()
            return

        notification_id = parts[1]

        if not self._notification_service:
            await query.answer("Service unavailable", show_alert=True)
            return

        answer = await self._notification_service.resolve_telegram_answer(
            notification_id, parts[2], by_index=parts[0] == "notifopt",
        )
        if answer is None:
            await query.answer("Already answered or expired", show_alert=True)
            return

        try:
            result = await self._notification_service.answer_delivered_notification(
                notification_id,
                answer,
                channel="telegram",
                target=str(update.effective_chat.id),
                actor=str(query.from_user.id),
            )
        except NotAcceptingTurnsError as exc:
            # The question stays pending, and the card keeps its buttons.
            await query.answer(_fit_text(str(exc), _TOAST_MAX_LEN), show_alert=True)
            return

        if result:
            status_line = f"\u2705 Answered: {answer}"
            toast = f"Answered: {answer}"
            # A snooze keeps the row pending with redeliver_at stamped \u2014
            # confirm on the card that it will come back, instead of the
            # generic answered state (which read as "handled, gone").
            snoozed_until = self._snoozed_until(result)
            if snoozed_until:
                status_line = (
                    f"\U0001F4A4 Snoozed until {snoozed_until} \u2014 will resurface"
                )
                toast = f"Snoozed until {snoozed_until}"
            await query.answer(_fit_text(toast, _TOAST_MAX_LEN))
            try:
                original = query.message.text or ""
                text = _fit_text(f"{original}\n\n{status_line}", MAX_MSG_LEN)
                # The status line goes after the card's text, so the card's
                # formatting and links keep their places. A text that had to
                # be cut goes out plain, since a place can lie past the cut.
                # The card's link preview choice stays too.
                kept: dict[str, Any] = {}
                entities = getattr(query.message, "entities", None)
                if entities and text.startswith(original):
                    kept["entities"] = entities
                link_preview = getattr(query.message, "link_preview_options", None)
                if link_preview is not None:
                    kept["link_preview_options"] = link_preview
                await query.edit_message_text(text=text, reply_markup=None, **kept)
            except Exception:
                # Remove the buttons anyway: the tap has been handled.
                try:
                    await query.edit_message_reply_markup(reply_markup=None)
                except Exception:
                    pass
        else:
            await query.answer("Already answered or expired", show_alert=True)

    @staticmethod
    def _snoozed_until(notification: dict[str, Any]) -> str | None:
        """Render the next delivery time when an answer snoozed the row."""
        try:
            if (
                notification.get("status") != "pending"
                or not notification.get("redeliver_at")
            ):
                return None
            from datetime import datetime
            dt = datetime.fromisoformat(notification["redeliver_at"])
            return dt.astimezone().strftime("%Y-%m-%d %H:%M %Z")
        except Exception:
            return None

    async def _handle_reply(self, update: Update, context: Any) -> None:
        """Handle /reply <text> — answer the most recent pending question."""
        self._touch()
        if not self._is_authorized(update.effective_user.id):
            return
        if not context.args:
            await update.message.reply_text("Usage: /reply <your answer>")
            return
        if not self._notification_service:
            await update.message.reply_text("Notification service not available")
            return

        answer_text = " ".join(context.args)

        try:
            result = await self._notification_service.answer_latest_question(
                answer_text,
                channel="telegram",
                target=str(update.effective_chat.id),
                actor=str(update.effective_user.id),
            )
        except NotAcceptingTurnsError as exc:
            await update.message.reply_text(str(exc))
            return

        if result:
            await update.message.reply_text(
                f"Answer recorded for: {result['title']}",
            )
        else:
            await update.message.reply_text("No pending questions in this chat.")

    async def _maybe_answer_question_reply(self, update: Update, text: str) -> bool:
        """Consume a reply to a pending ``ask_user`` card as its answer.

        Returns True (message handled — do not route to the agent) when the
        replied-to message is a pending question delivered to this chat and
        the answer was recorded, or refused because the engine is draining
        (the question stays pending, as with /reply). Anything else falls
        through to normal routing: not a reply, no text, no service, a card
        that is not a pending question, or an answer not accepted because the
        question was answered or expired meanwhile. Works whether or not reply
        routing is enabled, and in a delivery-only notifications group.
        """
        message = update.message
        reply_to = getattr(message, "reply_to_message", None)
        if reply_to is None or not text or self._notification_service is None:
            return False
        target = str(update.effective_chat.id)
        notif = await self.router.engine.db.find_notification_for_delivery(
            "telegram", target, str(reply_to.message_id),
        )
        if not notif or notif.get("status") != "pending" or notif.get("type") != "question":
            return False
        try:
            result = await self._notification_service.answer_delivered_notification(
                notif["id"],
                text,
                channel="telegram",
                target=target,
                actor=str(update.effective_user.id),
            )
        except NotAcceptingTurnsError as exc:
            await message.reply_text(str(exc))
            return True
        if not result:
            return False
        await message.reply_text(f"Answer recorded for: {result['title']}")
        return True

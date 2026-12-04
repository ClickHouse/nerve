"""Notification tool handlers — notify, ask_user, propose_action, react,
send_sticker, send_file, send_image, send_channel_message.

Most of these need ``ctx.session_id`` so the channel router can deliver to
the correct chat (web, Telegram). The session_id arrives via
:class:`ToolContext`; there's no per-tool special-casing left.

``send_channel_message`` is the exception: it addresses a conversation the
caller names, so it never reads the session's message context. That is what
makes it usable from a cron run, and it is why the destination has to clear
the channel's own write policy first.

``propose_action`` files an ``approval``-kind notification whose answer
routes through a server-side dispatcher (``ctx.notification_service``)
instead of being injected back into the originating session.

``send_file`` enforces workspace containment via :py:meth:`Path.relative_to`
(path-aware) — a string prefix check would let sibling-prefix paths
slip past, e.g. workspace ``/srv/ws`` would accept ``/srv/ws-evil/secret.txt``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import shutil
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.agent.tools.schemas import (
    ASK_USER_SCHEMA,
    NOTIFICATION_SILENCE_SCHEMA,
    NOTIFY_SCHEMA,
    PROPOSE_ACTION_SCHEMA,
    REACT_SCHEMA,
    SEND_CHANNEL_MESSAGE_SCHEMA,
    SEND_FILE_SCHEMA,
    SEND_IMAGE_SCHEMA,
    SEND_STICKER_SCHEMA,
)

logger = logging.getLogger(__name__)

# Fenced blocks, then inline code spans: text the model means literally.
_CODE_RE = re.compile(r"```.*?```|`[^`\n]*`", re.DOTALL)
_ESCAPED_NEWLINE_RE = re.compile(r"\\r\\n|\\n")


def unescape_newlines(text):
    """Turn a literal ``\\n`` the model wrote into a real line break.

    Models sometimes escape a string twice, so the user reads
    ``…card X\\n\\nIs Y a colleague…`` instead of two paragraphs. Code spans
    and fenced blocks are kept as written: ``\\n`` there is usually meant.
    A fenced block with no real line break is escaped too, so it is fixed.
    """
    if not isinstance(text, str) or "\\n" not in text:
        return text
    out: list[str] = []
    pos = 0
    for m in _CODE_RE.finditer(text):
        out.append(_ESCAPED_NEWLINE_RE.sub("\n", text[pos:m.start()]))
        code = m.group(0)
        if code.startswith("```") and "\n" not in code:
            code = _ESCAPED_NEWLINE_RE.sub("\n", code)
        out.append(code)
        pos = m.end()
    out.append(_ESCAPED_NEWLINE_RE.sub("\n", text[pos:]))
    return "".join(out)


async def notify_handler(ctx: ToolContext, args: dict) -> ToolResult:
    if not ctx.notification_service:
        return ToolResult.text("Notification service not available.")

    title = unescape_newlines(args.get("title", ""))
    body = unescape_newlines(args.get("body", ""))
    priority = args.get("priority", "normal")
    force = bool(args.get("force", False))

    try:
        notification_id = await ctx.notification_service.send_notification(
            session_id=ctx.session_id,
            title=title,
            body=body,
            priority=priority,
            force=force,
        )
    except Exception as e:
        logger.error("notify tool failed: %s", e)
        return ToolResult.text(f"Failed to send notification: {e}")

    # Read the row back to learn the delivery outcome (normal / silenced /
    # force-delivered over a match). One indexed PK lookup on the
    # low-volume notify path; this keeps send_notification's ``-> str``
    # contract so cron and other callers stay untouched.
    status, meta = await _read_notify_outcome(
        ctx.notification_service, notification_id,
    )

    if status == "silenced":
        sil_id = meta.get("silenced_by", "?")
        reason = meta.get("silence_reason") or "(no reason recorded)"
        pattern = meta.get("silence_pattern", "")
        hits = meta.get("silence_hit_count")
        hits_str = f"   ({hits} hits)" if hits else ""
        return ToolResult.text(
            f"⚠ Notification {notification_id} was SILENCED and NOT delivered "
            f"(matched {sil_id}).\n"
            f"  reason:  {reason}\n"
            f"  pattern: {pattern}{hits_str}\n"
            "If you believe this match is INCORRECT and the alert genuinely "
            "needs to reach the user, re-send the same notification with "
            "force=true to bypass the silence."
        )

    if meta.get("force_sent_over_silence"):
        sil_id = meta["force_sent_over_silence"]
        count = meta.get("force_override_count")
        count_str = f"; override #{count} recorded" if count else ""
        return ToolResult.text(
            f"Notification sent: {notification_id} "
            f"(force-delivered over silence {sil_id}{count_str})."
        )

    return ToolResult.text(f"Notification sent: {notification_id}")


async def _read_notify_outcome(service, notification_id: str) -> tuple[str | None, dict]:
    """Fetch a notify row's status + parsed metadata for the result string.

    Defensive: any read/parse failure degrades to ``(None, {})`` so the
    handler still reports a plain "sent" rather than erroring.
    """
    try:
        row = await service.db.get_notification(notification_id)
    except Exception:
        return None, {}
    if not row:
        return None, {}
    raw = row.get("metadata")
    meta: dict = {}
    if isinstance(raw, dict):
        meta = raw
    elif isinstance(raw, str) and raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                meta = parsed
        except (json.JSONDecodeError, ValueError):
            meta = {}
    return row.get("status"), meta


async def ask_user_handler(ctx: ToolContext, args: dict) -> ToolResult:
    if not ctx.notification_service:
        return ToolResult.text("Notification service not available.")

    title = unescape_newlines(args["title"])
    body = unescape_newlines(args.get("body", ""))
    options_raw = args.get("options", "")
    # Parse options: accept JSON array, comma-separated string, or already-parsed list
    options: list[str] = []
    if isinstance(options_raw, list):
        options = [str(o).strip() for o in options_raw if str(o).strip()]
    elif isinstance(options_raw, str) and options_raw.strip():
        # Try JSON array first, fall back to comma-separated
        try:
            parsed = json.loads(options_raw)
            if isinstance(parsed, list):
                options = [str(o).strip() for o in parsed if str(o).strip()]
            else:
                options = [o.strip() for o in options_raw.split(",") if o.strip()]
        except (json.JSONDecodeError, ValueError):
            options = [o.strip() for o in options_raw.split(",") if o.strip()]
    priority = args.get("priority", "normal")

    try:
        result = await ctx.notification_service.ask_question(
            session_id=ctx.session_id,
            title=title,
            body=body,
            options=options if options else None,
            priority=priority,
        )

        nid = result["notification_id"]
        return ToolResult.text(
            f"Question sent ({nid}). The user's answer will be automatically "
            f"injected as a message in this session."
        )
    except Exception as e:
        logger.error("ask_user tool failed: %s", e)
        return ToolResult.text(f"Failed to ask question: {e}")


def _parse_action_options(raw) -> list[dict[str, str]] | None:
    """Parse the ``options`` arg for propose_action.

    Accepts:
    - a list of ``{"label": ..., "value": ...}`` dicts (passed through)
    - a list of strings (interpreted as ``label == value``)
    - a JSON-encoded string of either of the above
    - falsy / empty -> None (caller falls back to dispatcher defaults)
    """
    if raw is None or raw == "":
        return None
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (json.JSONDecodeError, ValueError):
            return None
    if not isinstance(raw, list) or not raw:
        return None
    out: list[dict[str, str]] = []
    for item in raw:
        if isinstance(item, dict):
            value = str(item.get("value", "")).strip()
            label = str(item.get("label", value)).strip()
            if not value:
                continue
            out.append({"label": label or value, "value": value})
        elif isinstance(item, str):
            v = item.strip()
            if v:
                out.append({"label": v, "value": v})
    return out or None


async def propose_action_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Ask the user to approve/decline/snooze a queued action.

    Unlike ask_user, the answer routes through a server-side dispatcher
    keyed by ``target_kind`` and acts on ``target_id`` directly — it is
    NOT injected back into this session.
    """
    if not ctx.notification_service:
        return ToolResult.text("Notification service not available.")

    target_kind = str(args.get("target_kind", "")).strip()
    target_id = str(args.get("target_id", "")).strip()
    title = str(args.get("title", "")).strip()
    if not target_kind or not target_id or not title:
        return ToolResult.text(
            "propose_action: target_kind, target_id, and title are required."
        )

    title = unescape_newlines(title)
    body = unescape_newlines(args.get("body", ""))
    options = _parse_action_options(args.get("options"))
    priority = args.get("priority", "high")
    expires_at = args.get("expires_at") or None

    try:
        result = await ctx.notification_service.propose_action(
            session_id=ctx.session_id,
            target_kind=target_kind,
            target_id=target_id,
            title=title,
            body=body,
            options=options,
            priority=priority,
            expires_at=expires_at,
        )

        nid = result["notification_id"]
        return ToolResult.text(
            f"Approval requested ({nid}). When the user picks a button, "
            f"the {target_kind} dispatcher acts on {target_id}; the answer "
            f"is NOT injected back into this session."
        )
    except Exception as e:
        logger.error("propose_action tool failed: %s", e)
        return ToolResult.text(f"Failed to propose action: {e}")


async def notification_silence_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Manage deterministic notification silence rules (add / list / remove).

    Silences suppress known-benign ``notify`` classes at the service
    chokepoint: a match is persisted but not delivered, and the sending
    agent is told so it can force-send a wrong match. Create rules only
    on explicit user instruction or a recorded MEMORY ruling.
    """
    if not ctx.db:
        return ToolResult.text("Database not available.")

    op = str(args.get("op", "")).strip().lower()
    if op == "add":
        return await _silence_add(ctx, args)
    if op == "list":
        return await _silence_list(ctx)
    if op == "remove":
        return await _silence_remove(ctx, args)
    return ToolResult.text(
        "notification_silence: 'op' must be one of add, list, remove."
    )


async def _silence_add(ctx: ToolContext, args: dict) -> ToolResult:
    pattern = str(args.get("pattern", "")).strip()
    if not pattern:
        return ToolResult.text("notification_silence add: 'pattern' is required.")
    try:
        compiled = re.compile(pattern, re.IGNORECASE)
    except re.error as exc:
        return ToolResult.text(
            f"notification_silence add: invalid regex {pattern!r}: {exc}"
        )

    reason = str(args.get("reason", "")).strip()
    try:
        ttl_hours = float(args.get("ttl_hours", 0) or 0)
    except (TypeError, ValueError):
        ttl_hours = 0.0
    expires_at = None
    if ttl_hours > 0:
        expires_at = (
            datetime.now(timezone.utc) + timedelta(hours=ttl_hours)
        ).isoformat()

    silence_id = f"sil-{uuid.uuid4().hex[:8]}"
    await ctx.db.create_silence(
        silence_id=silence_id,
        pattern=pattern,
        reason=reason,
        created_by=ctx.session_id,
        expires_at=expires_at,
        attribution=ctx.attribution,
    )
    # Take effect immediately for the running service.
    if ctx.notification_service:
        ctx.notification_service.invalidate_silence_cache()

    example = str(args.get("example", "")).strip()
    example_line = ""
    if example:
        verdict = "WOULD match" if compiled.search(example) else "would NOT match"
        example_line = f"\nExample {example!r} {verdict} this pattern."

    ttl_str = "permanent" if not expires_at else f"expires in {ttl_hours:g}h"
    reason_str = f" — {reason}" if reason else ""
    return ToolResult.text(
        f"Silence created: {silence_id}  pattern={pattern}  ({ttl_str}){reason_str}\n"
        "Future 'notify' calls whose title+body match this pattern will be "
        "suppressed (persisted as silenced, not delivered)." + example_line
    )


async def _silence_list(ctx: ToolContext) -> ToolResult:
    rows = await ctx.db.list_silences()
    if not rows:
        return ToolResult.text("No active notification silences.")
    lines: list[str] = []
    for r in rows:
        expires_at = r.get("expires_at")
        expiry = (
            "permanent" if not expires_at
            else f"expires {str(expires_at)[:16].replace('T', ' ')}"
        )
        hits = r.get("hit_count") or 0
        overrides = r.get("override_count") or 0
        counters = f"{hits} hits"
        if overrides:
            counters += f", {overrides} override" + ("s" if overrides != 1 else "")
        reason = r.get("reason") or ""
        reason_str = f" — {reason}" if reason else ""
        flag = "  ⚠ over-broad? (force-overridden)" if overrides else ""
        lines.append(
            f"{r['id']}  {r['pattern']}  {r.get('action', 'silence')}  "
            f"{counters}  {expiry}{reason_str}{flag}"
        )
    return ToolResult.text(
        "Active notification silences:\n" + "\n".join(lines)
    )


async def _silence_remove(ctx: ToolContext, args: dict) -> ToolResult:
    silence_id = str(args.get("silence_id", "")).strip()
    if not silence_id:
        return ToolResult.text(
            "notification_silence remove: 'silence_id' is required."
        )
    ok = await ctx.db.delete_silence(silence_id)
    if not ok:
        return ToolResult.text(f"No silence found with id {silence_id}.")
    # The row is deleted, so no column can hold who removed it.
    attribution = ctx.attribution
    logger.info(
        "Silence %s removed by actor %s for %s",
        silence_id, attribution.actor_id, attribution.caused_by_actor_id,
    )
    if ctx.notification_service:
        ctx.notification_service.invalidate_silence_cache()
    return ToolResult.text(f"Silence removed: {silence_id}.")


async def react_handler(ctx: ToolContext, args: dict) -> ToolResult:
    if not ctx.engine:
        return ToolResult.text("Engine not available.")

    emoji = args["emoji"]

    try:
        success = await ctx.engine.router.set_reaction(ctx.session_id, emoji)
        if success:
            return ToolResult.text(f"Reaction set: {emoji}")
        return ToolResult.text(
            "Cannot set reaction: no message context or channel does not support reactions."
        )
    except Exception as e:
        logger.error("react tool failed: %s", e)
        return ToolResult.text(f"Failed to set reaction: {e}")


async def send_sticker_handler(ctx: ToolContext, args: dict) -> ToolResult:
    if not ctx.engine:
        return ToolResult.text("Engine not available.")

    sticker = args["sticker"]

    try:
        success = await ctx.engine.router.send_sticker(ctx.session_id, sticker)
        if success:
            return ToolResult.text("Sticker sent.")
        return ToolResult.text(
            "Cannot send sticker: no message context or channel does not support stickers."
        )
    except Exception as e:
        logger.error("send_sticker tool failed: %s", e)
        return ToolResult.text(f"Failed to send sticker: {e}")


async def send_file_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Deliver a file via the channel router.

    Telegram → ``send_document``; web panel renders the persisted tool_call
    block as the image (image files) or a download card. Falls back to a web-panel message when the
    bound channel cannot deliver files natively.

    Workspace containment is enforced via :py:meth:`Path.relative_to` —
    a string-prefix check would let ``/srv/ws-evil/secret.txt`` slip past
    a workspace of ``/srv/ws``.
    """
    file_path = args.get("file_path", "")
    if not file_path:
        return ToolResult.text("Error: file_path is required.")

    resolved = Path(file_path).resolve()
    if not resolved.is_file():
        return ToolResult.text(f"Error: file not found: {file_path}")

    if ctx.workspace:
        try:
            resolved.relative_to(ctx.workspace.resolve())
        except ValueError:
            return ToolResult.text("Error: file must be within the workspace.")

    filename = resolved.name
    file_size = resolved.stat().st_size

    delivered = False
    if ctx.engine is not None:
        try:
            active_channel = ctx.engine.get_active_channel(ctx.session_id)
            delivered = await ctx.engine.router.send_file(
                ctx.session_id, str(resolved), channel=active_channel,
            )
        except Exception as e:
            logger.error("send_file dispatch failed: %s", e)
            delivered = False

    if delivered:
        return ToolResult.text(f"Sent file: {filename} ({file_size:,} bytes)")

    return ToolResult.text(
        f"File ready: {filename} ({file_size:,} bytes). "
        "Native delivery not available on this channel — open the web panel to download."
    )


async def send_channel_message_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Post to a conversation the caller names, on the transport it names.

    The target is passed straight through and never inferred from the
    session's last inbound message, so this works from a cron run with no
    chat context — and cannot silently retarget a different conversation
    when it does have one.

    A policy refusal comes back as plain text, not ``is_error``: the agent
    asked a reasonable question and got a reasoned "no", which is an answer
    rather than a malfunction. A transport failure *is* ``is_error``, so
    turn telemetry does not record a message that never arrived as a
    successful call.
    """
    if not ctx.engine:
        return ToolResult.text("Engine not available.", is_error=True)

    channel = args.get("channel", "").strip()
    target = args.get("target", "").strip()
    text = unescape_newlines(args.get("text", ""))

    if not channel:
        return ToolResult.text("Error: channel is required.", is_error=True)
    if not target:
        return ToolResult.text("Error: target is required.", is_error=True)
    if not text.strip():
        return ToolResult.text("Error: text is required.", is_error=True)

    try:
        decision = await ctx.engine.router.deliver_addressed(
            channel, target, text, session_id=ctx.session_id,
        )
    except Exception as e:
        logger.error("send_channel_message dispatch failed: %s", e)
        # A long message is split into several posts, so a failure partway
        # through leaves the earlier parts delivered. Say so: a plain
        # "failed" reads as "nothing happened" and invites a retry that
        # posts those parts a second time.
        return ToolResult.text(
            f"Failed to send message on {channel}: {e}. If the message was "
            f"long, earlier parts of it may already have been posted — check "
            f"the conversation before retrying.",
            is_error=True,
        )

    if decision.allowed:
        thread = f" To reply in its thread, use target {decision.thread_target}." if decision.thread_target else ""
        return ToolResult.text(f"Message sent to {channel} target {target}.{thread}")
    return ToolResult.text(
        f"Refused: cannot send to {channel} target {target} — {decision.reason}"
    )


# The images the web UI shows from a send_image call, by extension, and the
# largest it copies. The same types and limit as a chat upload.
_WEB_IMAGE_TYPES = {
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".gif": "image/gif", ".webp": "image/webp",
}
_WEB_IMAGE_MAX_BYTES = 20 * 1024 * 1024


async def _snapshot_for_web(ctx: ToolContext, path: Path) -> str | None:
    """Copy a sent image into the session's uploads; return its URL, or None.

    The web UI shows the copy, not the file: an image sent from ``tmp/`` and
    deleted later still shows when the chat is read again, and the session's
    uploads go when the session does. Any session can be read in the web UI,
    whichever channel it runs on, so every sent image is copied.
    """
    media_type = _WEB_IMAGE_TYPES.get(path.suffix.lower())
    if media_type is None or ctx.db is None:
        return None
    from nerve.gateway.routes.files import session_upload_dir

    upload_dir = session_upload_dir(ctx.session_id)
    if upload_dir is None:
        return None
    disk_path: Path | None = None
    try:
        size = path.stat().st_size
        if size > _WEB_IMAGE_MAX_BYTES:
            return None
        file_id = uuid.uuid4().hex[:16]
        disk_path = upload_dir / f"{file_id}_{path.name}"

        def _copy() -> None:
            upload_dir.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, disk_path)

        await asyncio.to_thread(_copy)
        await ctx.db.save_uploaded_file(
            file_id=file_id, session_id=ctx.session_id, filename=path.name,
            media_type=media_type, file_type="image", file_size=size,
            disk_path=str(disk_path),
        )
    except Exception as e:
        logger.warning("send_image: could not keep a copy for the web UI: %s", e)
        # No row names the copy, so deleting the session would not remove it.
        if disk_path is not None:
            with contextlib.suppress(OSError):
                disk_path.unlink(missing_ok=True)
        return None
    return f"/api/files/uploads/{file_id}"


def _has_control_chars(value: str) -> bool:
    """True for a newline or another control character, which no file name
    or address the tool sends needs, and which would let a name pass for a
    line of the result."""
    return any(ord(c) < 32 or ord(c) == 127 for c in value)


async def send_image_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Send an image inline via the channel router.

    Accepts either a local *file_path* (workspace-contained) or a remote
    *url*.  An optional *caption* is forwarded to the channel.

    A local image is also copied into the session's uploads, and the result
    names the copy on a ``web_url:`` line, which the web UI's card shows.
    """
    file_path = args.get("file_path", "")
    url = args.get("url", "")
    caption = args.get("caption", "")

    if not file_path and not url:
        return ToolResult.text("Error: provide either file_path or url.")
    if file_path and url:
        return ToolResult.text("Error: provide file_path or url, not both.")
    if url and not url.lower().startswith(("https://", "http://")):
        return ToolResult.text("Error: url must be an http(s) URL.")
    if _has_control_chars(file_path) or _has_control_chars(url):
        return ToolResult.text(
            "Error: file_path and url must not contain a newline or another control character."
        )

    # Workspace containment for local files
    web_url = None
    if file_path:
        resolved = Path(file_path).resolve()
        if not resolved.is_file():
            return ToolResult.text(f"Error: file not found: {file_path}")
        if ctx.workspace:
            try:
                resolved.relative_to(ctx.workspace.resolve())
            except ValueError:
                return ToolResult.text("Error: file must be within the workspace.")
        file_path = str(resolved)
        web_url = await _snapshot_for_web(ctx, resolved)

    from nerve.channels.base import DeliveryUnconfirmed

    delivered = False
    as_file = False
    unconfirmed = ""
    active_channel = None
    if ctx.engine is not None:
        try:
            active_channel = ctx.engine.get_active_channel(ctx.session_id)
            delivered = await ctx.engine.router.send_image(
                ctx.session_id,
                file_path=file_path,
                url=url,
                caption=caption,
                channel=active_channel,
            )
            if not delivered and file_path and active_channel not in (None, "web"):
                # The channel can't show it inline (Slack, a hosted channel)
                # or refused it (a Telegram photo over 10 MB): send the file.
                as_file = delivered = await ctx.engine.router.send_file(
                    ctx.session_id, file_path, channel=active_channel,
                )
        except DeliveryUnconfirmed as e:
            # The image may be in the chat: no file fallback, which could
            # deliver it twice.
            unconfirmed = e.reason
        except Exception as e:
            logger.error("send_image dispatch failed: %s", e)
            delivered = False

    source = Path(file_path).name if file_path else url
    suffix = f"\nweb_url: {web_url}" if web_url else ""
    if unconfirmed:
        return ToolResult.text(
            f"Image sent, but {active_channel} did not confirm it arrived ({unconfirmed}); "
            f"do not send it again: {source}{suffix}"
        )
    if delivered:
        how = "Image sent as a file" if as_file else "Image sent"
        return ToolResult.text(f"{how}: {source}{suffix}")
    if active_channel not in (None, "web"):
        # The person is on that channel and got nothing: say so.
        return ToolResult.text(
            f"Error: the image could not be delivered on {active_channel}: {source}."
            + (" The web UI shows it." if web_url else " Try send_file, or share a link.")
            + suffix,
        )
    if web_url:
        # No channel took it (a cron run, say), but the web UI shows the copy.
        return ToolResult.text(f"Image shown in the web UI only: {source}{suffix}")

    return ToolResult.text(
        "Error: image delivery is not available on this channel. "
        "Try send_file as a fallback, or open the web panel."
    )


NOTIFY_SPEC = ToolSpec(
    name="notify",
    description=(
        "Send an async notification to the user. Fire-and-forget — does not wait for a response. "
        "Use for status updates, completion alerts, reminders, or any message that doesn't need a reply."
    ),
    input_schema=NOTIFY_SCHEMA,
    handler=notify_handler,
)

ASK_USER_SPEC = ToolSpec(
    name="ask_user",
    description=(
        "Ask the user a question via async notification. "
        "Returns immediately — when the user answers, their reply is "
        "automatically injected into this session. "
        "Use predefined options for quick answers (rendered as buttons), or the user can type a free-text reply."
    ),
    input_schema=ASK_USER_SCHEMA,
    handler=ask_user_handler,
)

PROPOSE_ACTION_SPEC = ToolSpec(
    name="propose_action",
    description=(
        "Ask the user to approve, decline, or snooze a queued action. "
        "Unlike ask_user, the answer routes through a server-side dispatcher "
        "keyed by target_kind (e.g. 'mechanical-action') and acts on target_id "
        "directly. The answer is NOT injected back into this session. "
        "Use for queued mechanical actions, pending plans, or any binary "
        "decision the user owns and the agent has already prepared."
    ),
    input_schema=PROPOSE_ACTION_SCHEMA,
    handler=propose_action_handler,
)

NOTIFICATION_SILENCE_SPEC = ToolSpec(
    name="notification_silence",
    description=(
        "Manage notification silence rules — deterministic, server-side "
        "suppression of known-benign alert classes (the monitoring-system "
        "'silence' pattern). A matching 'notify' is persisted but NOT "
        "delivered; priority is never changed, and the sending agent is "
        "told it was silenced (with reason + pattern) so it can re-send "
        "with force=true if the match was wrong.\n"
        "ops: 'add' (pattern [required] + reason [+ ttl_hours, example]), "
        "'list' (active rules with hit/override counts — a non-zero "
        "override count flags an over-broad pattern), 'remove' (silence_id).\n"
        "CONTRACT: create a silence ONLY on explicit user instruction or a "
        "recorded MEMORY ruling that an alert class is benign, and always "
        "state the rule you created. Questions and approvals are never "
        "silenced."
    ),
    input_schema=NOTIFICATION_SILENCE_SCHEMA,
    handler=notification_silence_handler,
)

REACT_SPEC = ToolSpec(
    name="react",
    description=(
        "Set an emoji reaction on the user's last message. "
        "Use to acknowledge messages, express emotions, or respond non-verbally. "
        "Works on channels that support reactions (e.g., Telegram)."
    ),
    input_schema=REACT_SCHEMA,
    handler=react_handler,
)

SEND_STICKER_SPEC = ToolSpec(
    name="send_sticker",
    description=(
        "Send a Telegram sticker to the current chat. "
        "Use the file_id received when a user sends you a sticker."
    ),
    input_schema=SEND_STICKER_SCHEMA,
    handler=send_sticker_handler,
)

SEND_FILE_SPEC = ToolSpec(
    name="send_file",
    description=(
        "Send a file to the user as a downloadable attachment in the chat. "
        "On Telegram the file is delivered as a document. On the web panel an image (PNG, JPEG, "
        "GIF, WebP, AVIF, SVG) shows in the chat, and another file shows as a download card; "
        "where the Rendering line of the session context says so, an .html, .md or .csv file "
        "also shows as a page under its card. Use this when the user asks you to share, export, "
        "or send them a file, or to show them an image such as a screenshot or a chart, or a "
        "page or a table."
    ),
    input_schema=SEND_FILE_SCHEMA,
    handler=send_file_handler,
)

SEND_CHANNEL_MESSAGE_SPEC = ToolSpec(
    name="send_channel_message",
    description=(
        "Post a message to a chat conversation you name, on the transport "
        "you name — e.g. a Slack channel. Unlike 'notify', this does not go "
        "to the user's notification inbox, and unlike a normal reply it is "
        "not tied to the current chat, so it works from a cron run with no "
        "conversation attached. The destination must be approved by that "
        "channel's write policy (Slack: it must match slack.allow_channels); "
        "a refusal comes back with the reason. Unsolicited direct messages "
        "are not supported."
    ),
    input_schema=SEND_CHANNEL_MESSAGE_SCHEMA,
    handler=send_channel_message_handler,
)


SEND_IMAGE_SPEC = ToolSpec(
    name="send_image",
    description=(
        "Send an image to the user displayed inline in the chat. "
        "On Telegram the image is delivered as a photo (not a document attachment). "
        "Provide either a local file_path or a remote url, plus an optional caption. "
        "Use this when you want to share a picture, screenshot, chart, or any visual content."
    ),
    input_schema=SEND_IMAGE_SCHEMA,
    handler=send_image_handler,
)


NOTIFICATION_SPECS = [
    NOTIFY_SPEC,
    ASK_USER_SPEC,
    PROPOSE_ACTION_SPEC,
    NOTIFICATION_SILENCE_SPEC,
    REACT_SPEC,
    SEND_STICKER_SPEC,
    SEND_FILE_SPEC,
    SEND_CHANNEL_MESSAGE_SPEC,
    SEND_IMAGE_SPEC,
]

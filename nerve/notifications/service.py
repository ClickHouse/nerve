"""Notification service — centralized fanout, answer routing, and persistence.

Coordinates between MCP tools (agent-side), channels (delivery), and the
answer routing mechanism (user-side). Supports fire-and-forget notifications,
async questions with multi-channel delivery (web UI + Telegram + Slack), and
``approval``-kind notifications that route to a server-side dispatcher when
the user picks an inline option (see ``nerve.notifications.handlers``).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from nerve.identity import actor_id_of, attribution_for
from nerve.links import link_stays_whole, markdown_link, session_url, without_code
from nerve.notifications import handlers as _handlers
from nerve.notifications import platform_push, webpush
from nerve.notifications.date_render import render_iso_dates
from nerve.notifications.quiet_hours import deliver_silently

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine
    from nerve.config import NerveConfig
    from nerve.db import Database
    from nerve.identity import Actor

logger = logging.getLogger(__name__)


# Emoji decoration applied to the canonical approval decisions when we
# render their buttons. Keys are the option ``value`` strings; missing
# values fall back to the raw label.
_APPROVAL_EMOJIS: dict[str, str] = {
    "approve": "✅",       # white heavy check mark
    "decline": "❌",       # cross mark
    "snooze_24h": "\U0001F4A4",  # zzz
}

# Telegram caps an inline button's callback_data at 64 bytes.
_CALLBACK_DATA_MAX_BYTES = 64

# An http or https address that Telegram makes a link of: its host has a dot
# or is an IPv6 address.
_OWN_ADDRESS_RE = re.compile(
    r"https?://(?:\[[0-9A-Fa-f:.]+\]|[^\s/?#\[\]]*[^\s/?#\[\].]\.[^\s/?#\[\].])",
    re.IGNORECASE,
)



def _at_address(text: str, start: int, address: str) -> bool:
    """Whether the address that begins at ``start`` in ``text`` is under
    ``address``, a scheme with a host and an optional port: the same up to
    there, and then no more of a host or a port."""
    end = start + len(address)
    if text[start:end].lower() != address.lower():
        return False
    return end == len(text) or not (text[end].isalnum() or text[end] in "._:-")


# The line that a Telegram or Slack card gets when its question or approval
# closes without an answer.
_EXPIRED_LINE = "⏰ Expired unanswered"
_DISMISSED_LINE = "🔕 Dismissed without an answer"


def _fit_callback_value(notification_id: str, value: str) -> str:
    """Cut ``value`` so ``notif:<id>:<value>`` fits, dropping a split UTF-8 tail."""
    prefix = len(f"notif:{notification_id}:".encode("utf-8"))
    room = _CALLBACK_DATA_MAX_BYTES - prefix
    return value.encode("utf-8")[:room].decode("utf-8", errors="ignore")


def _stored_options(notif: dict[str, Any] | None) -> list:
    """Return the row's stored options, or ``[]`` when it has none."""
    if not notif or not notif.get("options"):
        return []
    try:
        options = json.loads(notif["options"])
    except (TypeError, ValueError):
        return []
    return options if isinstance(options, list) else []


def _uncut_answer(notification_id: str, payload: str, options: list) -> str:
    """Map a ``notif:<id>:<payload>`` answer back to the option that sent it.

    The payload is the option text cut to fit the callback_data cap, as sent
    by approval buttons and by question buttons older than ``notifopt:``.
    Return the one stored option that cuts to ``payload``; if several
    different options do, the payload marked ``[truncated]``; if none does,
    the payload unchanged.
    """
    matches = {
        option for option in options
        if isinstance(option, str)
        and _fit_callback_value(notification_id, option) == payload
    }
    if len(matches) == 1:
        return matches.pop()
    if matches:
        return f"[truncated] {payload}"
    return payload


def _resolve_workspace(config: NerveConfig | None) -> Path | None:
    """Resolve the workspace directory.

    Mirrors ``handlers._resolve_workspace`` so the service can locate
    ``scripts/_mechanical_action.py`` for audit-log writes. Priority:
    ``$NERVE_WORKSPACE_PATH`` first (test override), then
    ``config.workspace``.
    """
    override = os.environ.get("NERVE_WORKSPACE_PATH")
    if override:
        return Path(override).expanduser()
    if config is not None and getattr(config, "workspace", None):
        return Path(config.workspace).expanduser()
    return None


def _load_mechanical_action_helper(workspace: Path):
    """Import the workspace's ``_mechanical_action`` helper by path.

    The helper is a workspace-side stdlib module, not part of the Nerve
    package, so we load it via ``importlib.util`` the same way the
    workspace scripts do. Cached on first load via a module-level dict
    so repeated approval answers do not re-spec the file each time.
    """
    cached = _HELPER_CACHE.get(str(workspace))
    if cached is not None:
        return cached

    import importlib.util

    helper_path = workspace / "scripts" / "_mechanical_action.py"
    if not helper_path.is_file():
        raise FileNotFoundError(
            f"mechanical-action helper not found at {helper_path}"
        )
    spec = importlib.util.spec_from_file_location(
        f"_mechanical_action__{abs(hash(str(workspace))) & 0xFFFFFF:06x}",
        helper_path,
    )
    if spec is None or spec.loader is None:
        raise ImportError(
            f"cannot build module spec for {helper_path}"
        )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    _HELPER_CACHE[str(workspace)] = module
    return module


_HELPER_CACHE: dict[str, Any] = {}


class NotificationService:
    """Manages notification lifecycle: create, deliver, answer, route."""

    def __init__(self, config: NerveConfig, db: Database, engine: AgentEngine):
        self.config = config
        self.db = db
        self.engine = engine
        self._hide_session_label: set[str] = set()  # Session ID prefixes that suppress the label
        # In-memory cache of active silence rules (compiled regexes).
        # ``None`` = not loaded yet; rebuilt lazily and invalidated on any
        # silence mutation (tool / API). Silences are few (tens), so a
        # full reload on change is cheap.
        self._silence_cache: list[dict] | None = None
        self._silence_cache_lock = asyncio.Lock()

    def hide_session_label_for(self, session_prefix: str) -> None:
        """Register a session ID (or prefix) that should not show the session label."""
        self._hide_session_label.add(session_prefix)

    # ------------------------------------------------------------------ #
    #  Silence matching (deterministic, server-side alert suppression)     #
    # ------------------------------------------------------------------ #

    def invalidate_silence_cache(self) -> None:
        """Drop the compiled-rule cache so the next match reloads from DB.

        Called by the management tool and the REST routes after any
        add/remove so a new rule takes effect immediately.
        """
        self._silence_cache = None

    async def _get_silence_rules(self) -> list[dict]:
        """Return the cached list of compiled silence rules, loading lazily.

        Each entry is ``{id, pattern, regex, reason, action}``. A rule
        whose pattern fails to compile is dropped (logged) — a bad regex
        disables only that rule and never blocks delivery (fail-open).
        """
        if self._silence_cache is not None:
            return self._silence_cache
        async with self._silence_cache_lock:
            # Re-check under the lock: another coroutine may have loaded it.
            if self._silence_cache is not None:
                return self._silence_cache
            try:
                rows = await self.db.get_active_silences()
            except Exception as exc:  # defensive: never block delivery
                logger.warning("silence cache load failed: %s", exc)
                self._silence_cache = []
                return self._silence_cache
            compiled: list[dict] = []
            for row in rows:
                pattern = row.get("pattern") or ""
                try:
                    regex = re.compile(pattern, re.IGNORECASE)
                except re.error as exc:
                    logger.warning(
                        "silence %s has invalid regex %r: %s — skipping",
                        row.get("id"), pattern, exc,
                    )
                    continue
                compiled.append({
                    "id": row.get("id"),
                    "pattern": pattern,
                    "regex": regex,
                    "reason": row.get("reason") or "",
                    "action": row.get("action") or "silence",
                })
            self._silence_cache = compiled
            return compiled

    async def _match_silence(self, title: str, body: str) -> dict | None:
        """Return the first active silence rule matching ``title``+``body``.

        Matching is ``re.search`` (case-insensitive) over
        ``f"{title}\\n{body}"``. First rule wins (oldest-first order).
        Returns ``None`` if nothing matches. Never raises — a defensive
        try/except keeps a pathological rule from blocking delivery.
        """
        rules = await self._get_silence_rules()
        if not rules:
            return None
        haystack = f"{title}\n{body}"
        for rule in rules:
            try:
                if rule["regex"].search(haystack):
                    return rule
            except Exception as exc:  # pragma: no cover - defensive
                logger.warning(
                    "silence %s match raised: %s", rule.get("id"), exc,
                )
                continue
        return None

    def _should_show_session_label(self, session_id: str) -> bool:
        """Check whether the session label should be appended to this notification."""
        for prefix in self._hide_session_label:
            if session_id == prefix or session_id.startswith(prefix + ":"):
                return False
        return True

    # ------------------------------------------------------------------ #
    #  Core API (called by MCP tools)                                      #
    # ------------------------------------------------------------------ #

    async def send_notification(
        self,
        session_id: str,
        title: str,
        body: str = "",
        priority: str = "normal",
        channels: list[str] | None = None,
        silent: bool = False,
        force: bool = False,
        metadata: dict[str, Any] | None = None,
        stream_wait: float = 0.0,
    ) -> str:
        """Fire-and-forget notification. Returns notification_id.

        Before delivery, the title+body is checked against active
        **silence** rules (deterministic suppression of known-benign
        alert classes — see :meth:`_match_silence`). A matched ``notify``
        is persisted with ``status='silenced'`` and **not delivered**;
        priority is never modified. The caller learns it was silenced via
        the notification metadata (and the tool layer surfaces the reason
        + pattern), and can re-send with ``force=True`` to bypass a match
        it judges incorrect.

        Silences apply to ``notify`` only — ``ask_question`` /
        ``propose_action`` go through their own paths and are never
        suppressed (a silenced question would hang its session forever).

        Args:
            channels: Override default notification channels (e.g. ["telegram"]).
            silent: If True, deliver without sound (Telegram disable_notification).
                During quiet hours the fan-out does this for each item that
                is not ``urgent``.
            force: If True, bypass silence matching and deliver normally.
                A forced send that *still* matched a rule is delivered but
                stamped + counted as an override for audit.
            metadata: Fields to store in the row's metadata and to send
                with the web event. ``plan_id`` and ``task_id`` name the
                plan and the task that the notification is about: the web
                UI shows links to them, and Telegram shows an "Open plan"
                button.
            stream_wait: How many seconds the delivery may wait, once for all
                channels, until a stream of the channel gateway can take the
                notification for Slack and for browser push. The other
                channels do not wait. The caller waits too.
        """
        notification_id = f"notif-{uuid.uuid4().hex[:8]}"
        refs = dict(metadata or {})
        # Render <YYYY-MM-DD[ HH:MM]> placeholders before silence matching
        # so rules can target the human-readable form ("24 June") and so
        # persisted/delivered text matches what the user sees.
        locale = self.config.notifications.date_locale
        title = render_iso_dates(title, locale=locale)
        body = render_iso_dates(body, locale=locale)
        match = await self._match_silence(title, body)

        if match and not force:
            # --- SILENCE: record + persist, do NOT deliver ---
            hit_count = await self.db.record_silence_hit(match["id"])
            await self.db.create_notification(
                notification_id=notification_id,
                session_id=session_id,
                type="notify",
                title=title,
                body=body,
                priority=priority,            # priority UNCHANGED
                status="silenced",
                metadata={
                    **refs,
                    "silenced_by": match["id"],
                    "silence_reason": match["reason"],
                    "silence_action": match["action"],
                    "silence_pattern": match["pattern"],
                    "silence_hit_count": hit_count,
                },
            )
            await self._broadcast_silenced_web(
                notification_id, session_id, title, body, priority, match,
                metadata=refs,
            )
            return notification_id  # no _fanout → no telegram ping

        # --- DELIVER (normal, or force-override of a match) ---
        extra_meta: dict[str, Any] = {}
        if match and force:
            override_count = await self.db.record_silence_override(match["id"])
            extra_meta = {
                "force_sent_over_silence": match["id"],
                "force_override_count": override_count,
                "silence_pattern": match["pattern"],
            }
        await self.db.create_notification(
            notification_id=notification_id,
            session_id=session_id,
            type="notify",
            title=title,
            body=body,
            priority=priority,
            metadata={**refs, **extra_meta} or None,
        )

        await self._fanout(
            notification_id, session_id, "notify", title, body, priority,
            channels=channels, silent=silent,
            extra_web={"metadata": refs} if refs else None,
            plan_id=refs.get("plan_id"),
            stream_wait=stream_wait,
        )

        return notification_id

    async def ask_question(
        self,
        session_id: str,
        title: str,
        body: str = "",
        options: list[str] | None = None,
        priority: str = "normal",
        expiry_hours: int | None = None,
    ) -> dict:
        """Pose a question to the user (always async).

        Returns immediately with notification_id. When the user answers,
        the answer is injected as a user message into the originating session.
        """
        notification_id = f"ask-{uuid.uuid4().hex[:8]}"
        locale = self.config.notifications.date_locale
        title = render_iso_dates(title, locale=locale)
        body = render_iso_dates(body, locale=locale)
        hours = expiry_hours or self.config.notifications.default_expiry_hours
        expires_at = (
            datetime.now(timezone.utc) + timedelta(hours=hours)
        ).isoformat()

        await self.db.create_notification(
            notification_id=notification_id,
            session_id=session_id,
            type="question",
            title=title,
            body=body,
            priority=priority,
            options=options,
            expires_at=expires_at,
        )

        await self._fanout(
            notification_id, session_id, "question", title, body,
            priority, options=options,
        )

        return {"notification_id": notification_id, "status": "sent"}

    async def propose_action(
        self,
        session_id: str,
        target_kind: str,
        target_id: str,
        title: str,
        body: str = "",
        options: list[dict[str, str]] | None = None,
        priority: str = "high",
        expires_at: str | None = None,
        expiry_hours: int | None = None,
    ) -> dict:
        """File an actionable ``approval``-kind notification.

        ``target_kind`` + ``target_id`` route the user's answer through
        ``nerve.notifications.handlers`` instead of the question
        answer-injection path. ``options`` accepts a list of
        ``{"label": ..., "value": ...}`` dicts; when omitted, the
        dispatcher's canonical option set is used (Approve / Decline /
        Snooze 24h for the mechanical-action dispatcher).

        Returns ``{"notification_id": <id>, "status": "sent"}``.
        """
        notification_id = f"approval-{uuid.uuid4().hex[:8]}"
        locale = self.config.notifications.date_locale
        title = render_iso_dates(title, locale=locale)
        body = render_iso_dates(body, locale=locale)

        # Resolve options. Default to the registered dispatcher's
        # canonical set when none was passed. Falling back to the
        # mechanical-action default keeps PR 1's only wired path
        # working without forcing the caller to recite the same triplet.
        if options is None:
            options = _handlers.default_approval_options()
        elif not options:
            raise ValueError("propose_action: options must not be empty")

        # Normalize: store as a list of value strings (matching the
        # existing question-kind contract) plus a parallel label map in
        # metadata so the Telegram + web layers can render the labels
        # without re-parsing options on every send.
        option_values = [str(opt["value"]) for opt in options]
        option_labels = {
            str(opt["value"]): str(opt.get("label", opt["value"]))
            for opt in options
        }

        if expires_at is None:
            hours = (
                expiry_hours
                or self.config.notifications.default_expiry_hours
            )
            expires_at = (
                datetime.now(timezone.utc) + timedelta(hours=hours)
            ).isoformat()

        await self.db.create_notification(
            notification_id=notification_id,
            session_id=session_id,
            type="approval",
            title=title,
            body=body,
            priority=priority,
            options=option_values,
            expires_at=expires_at,
            metadata={
                "target_kind": target_kind,
                "target_id": target_id,
                "option_labels": option_labels,
            },
            target_kind=target_kind,
            target_id=target_id,
        )

        await self._fanout(
            notification_id, session_id, "approval", title, body,
            priority, options=option_values, option_labels=option_labels,
        )

        return {"notification_id": notification_id, "status": "sent"}

    # ------------------------------------------------------------------ #
    #  Answer routing                                                       #
    # ------------------------------------------------------------------ #

    async def answer_delivered_notification(
        self,
        notification_id: str,
        answer: str,
        *,
        channel: str,
        target: str,
        actor: str | None = None,
        answerer: Actor | None = None,
    ) -> dict[str, Any] | None:
        """Answer an explicit notification within its delivery scope.

        ``actor`` and ``answerer`` have the meaning that they have in
        :meth:`handle_answer`. The post-answer row lets an adapter render the
        result without reaching through the service to its database.
        """
        delivery = await self.db.get_notification_delivery(
            notification_id, channel, target,
        )
        if not delivery:
            return None
        accepted = await self.handle_answer(
            notification_id,
            answer,
            answered_by=channel,
            actor=actor,
            answerer=answerer,
        )
        if not accepted:
            return None
        return await self.db.get_notification(notification_id)

    async def answer_latest_question(
        self,
        answer: str,
        *,
        channel: str,
        target: str,
        actor: str | None = None,
    ) -> dict[str, Any] | None:
        """Answer the newest pending question delivered to one exact target."""
        pending = await self.db.find_pending_question_for_delivery(channel, target)
        if not pending:
            return None
        accepted = await self.handle_answer(
            pending["id"],
            answer,
            answered_by=channel,
            actor=actor,
        )
        if not accepted:
            return None
        return await self.db.get_notification(pending["id"])

    async def reply_session(
        self,
        *,
        channel: str,
        message_id: str,
        target: str | None = None,
    ) -> str | None:
        """The session that takes a reply to a delivered notification, or ``None``.

        The notification is the one delivered on ``channel`` as the message
        ``message_id``: in ``target``, or in whichever target when the caller
        knows only the message. The session that raised it takes the reply
        while it exists and is not archived.
        """
        if target is None:
            notif = await self.db.find_notification_for_message(channel, message_id)
        else:
            notif = await self.db.find_notification_for_delivery(
                channel, target, message_id,
            )
        session_id = (notif or {}).get("session_id")
        session = await self.db.get_session(session_id) if session_id else None
        if not session or session.get("status") == "archived":
            return None
        return session_id

    async def handle_answer(
        self,
        notification_id: str,
        answer: str,
        answered_by: str,
        actor: str | None = None,
        *,
        answerer: Actor | None = None,
        steer: bool = True,
    ) -> bool:
        """Process a user's answer to a question or approval.

        ``answered_by`` identifies the transport; ``actor`` identifies the
        person within that transport and is retained for audit.
        ``answerer`` is the person who answered: the signed-in actor of the
        web answer route, or the person that a channel gateway resolved for
        a hosted channel answer. A self-hosted channel answer names a
        provider user and no person, so it passes ``None``. The row records
        the answerer in ``answered_by_actor_id``; the answer relayed into the
        asking session is a message written by the answerer, and the agent's
        work in that turn has the session's cause; an approval dispatcher
        receives the answerer as its ``actor``.

        - For ``type=approval`` rows: claim the row, look up the
          dispatcher in the handler registry, run it, audit-log the
          outcome, then flip the row's status. Snooze answers keep the
          row pending and stamp ``redeliver_at`` so the periodic
          maintenance tick (:meth:`redeliver_due`) fans it out again
          with a fresh card.
        - For ``type=question`` rows (legacy): persist the answer,
          inject it back into the originating session, broadcast. While a
          turn of the session takes steered messages, the answer goes into
          that turn; else it runs as a turn of its own, after the running
          one. With ``steer`` False it always runs as a turn of its own: for
          a caller that reports the turn of the answer. For an archived or
          deleted session, persist and broadcast only: no turn.
        - Fire-and-forget ``type=notify`` rows do not flow through this
          method; the dismiss endpoint handles those.

        Raises:
            NotAcceptingTurnsError: a question answer while the engine
                drains. The question stays pending.
        """
        notif = await self.db.get_notification(notification_id)
        if not notif or notif["status"] != "pending":
            return False

        if notif.get("type") == "approval":
            return await self._handle_approval_answer(
                notif, answer, answered_by, actor, answerer=answerer,
            )

        session_id = notif["session_id"]

        # External (satellite) sessions are MCP-driven by an outside agent
        # (Codex, Claude Code, ...). Nerve doesn't own their conversation
        # loop, so injecting a user message and calling engine.run() would
        # spin up a stray native turn that the external agent never sees.
        # Mark the answer stored, broadcast to the UI, and stop.
        session_record = await self.db.get_session(session_id)
        is_external = bool(
            session_record and session_record.get("source") == "external"
        )
        # An archived or deleted session runs no more turns: the answer is
        # stored and shown, but nothing is delivered to the session.
        is_closed = (
            session_record is None
            or session_record.get("status") == "archived"
        )

        # During a drain the turn that delivers the answer is refused. Keep
        # the question pending, so the person can answer after the restart.
        if not is_external and not is_closed and not self.engine.accepting_turns:
            from nerve.agent.engine import NotAcceptingTurnsError

            raise NotAcceptingTurnsError()

        success = await self.db.answer_notification(
            notification_id, answer, answered_by, actor=actor,
            attribution=attribution_for(answerer),
        )
        if not success:
            return False

        answerer_id = actor_id_of(answerer)
        attribution = {"answered_by_actor": actor} if actor else {}
        answered_at = await self._answered_at(notification_id)

        from nerve.agent.streaming import broadcaster

        if is_closed:
            logger.info(
                "Answer to %s stored; session %s is %s, no turn",
                notification_id, session_id,
                "missing" if session_record is None else "archived",
            )
        if is_external or is_closed:
            await broadcaster.broadcast("__global__", {
                "type": "notification_answered",
                "notification_id": notification_id,
                "session_id": session_id,
                "answer": answer,
                "answered_by": answered_by,
                "answered_at": answered_at,
                "actor_id": answerer_id,
                **attribution,
            })
            return True

        # Inject answer as user message into the session
        injected_message = f"[Answer to: {notif['title']}]\n\n{answer}"
        # The id of the relayed message, as a client gives one to a message
        # that it sends: the chat matches the bubble of the answer with its
        # entry in the turn queue or among the steered messages by it.
        client_msg_id = str(uuid.uuid4())

        # Broadcast the injected user message to the chat UI
        await broadcaster.broadcast(session_id, {
            "type": "answer_injected",
            "session_id": session_id,
            "notification_id": notification_id,
            "title": notif["title"],
            "answer": answer,
            "answered_by": answered_by,
            "content": injected_message,
            # The relayed message is written by the answerer.
            "actor_id": answerer_id,
            "client_msg_id": client_msg_id,
            **attribution,
        })

        # Dispatch unconditionally. With ``steer``, a turn that takes
        # steered messages gets the answer now, and the agent reads it at its
        # next step. Without such a turn, ``engine.run`` serializes per
        # session, so a mid-turn session picks the answer up when its current
        # turn finishes (FIFO), same pattern as the wakeup dispatcher. The
        # old ``is_running`` skip here silently dropped answers that arrived
        # while the session was busy.
        try:
            self._dispatch_into_session(
                session_id,
                injected_message,
                source=f"notification:{answered_by}",
                channel=answered_by,
                actor=answerer,
                client_msg_id=client_msg_id,
                origin=answered_by,
                steer=steer,
            )
        except Exception as e:
            logger.error(
                "Failed to inject answer for %s into session %s: %s",
                notification_id, session_id, e,
            )

        # Broadcast answer event to web UI (notifications page)
        await broadcaster.broadcast("__global__", {
            "type": "notification_answered",
            "notification_id": notification_id,
            "session_id": session_id,
            "answer": answer,
            "answered_by": answered_by,
            "answered_at": answered_at,
            "actor_id": answerer_id,
            **attribution,
        })

        return True

    async def _answered_at(self, notification_id: str) -> str | None:
        """The stored answer time of a row, for the answer broadcast."""
        row = await self.db.get_notification(notification_id)
        return row.get("answered_at") if row else None

    async def _handle_approval_answer(
        self,
        notif: dict[str, Any],
        answer: str,
        answered_by: str,
        actor: str | None = None,
        *,
        answerer: Actor | None = None,
    ) -> bool:
        """Route an approval answer through the dispatcher registry.

        Claims the row before the dispatcher runs. The status read in
        :meth:`handle_answer` cannot decide who acts, because the dispatch
        it precedes takes long enough for a second press to pass the same
        read, and the action behind an approval card is not repeatable. A
        card in a shared channel has as many pressers as the channel has
        members, so the claim is what keeps one decision to one action.
        """
        notification_id = notif["id"]
        session_id = notif["session_id"]
        target_kind = notif.get("target_kind") or ""
        target_id = notif.get("target_id") or ""

        if not await self.db.claim_pending_approval(
            notification_id, attribution=attribution_for(answerer),
        ):
            logger.info(
                "approval %s is already claimed; the %r press from %s is "
                "ignored", notification_id, answer, actor or answered_by,
            )
            return False

        dispatcher = _handlers.get(target_kind) if target_kind else None
        if dispatcher is None:
            logger.warning(
                "approval %s has no dispatcher for target_kind=%r; "
                "marking answered without action",
                notification_id, target_kind,
            )
            result = _handlers.DispatchResult(
                ok=False,
                audit_event={
                    "event": "approval-acted",
                    "notification_id": notification_id,
                    "target_kind": target_kind,
                    "target_id": target_id,
                    "decision": answer,
                    "ok": False,
                    "error": (
                        f"no dispatcher registered for {target_kind!r}"
                    ),
                },
            )
        else:
            try:
                import inspect

                if inspect.iscoroutinefunction(dispatcher):
                    # Async dispatchers (e.g. review-loop decisions) run on
                    # the event loop — they need the loop-bound DB/services.
                    result = await dispatcher(
                        notif, target_id, answer, self.config,
                        actor=answerer,
                    )
                else:
                    result = await asyncio.to_thread(
                        dispatcher, notif, target_id, answer, self.config,
                        actor=answerer,
                    )
            except Exception as exc:  # defensive: never crash the route
                logger.exception(
                    "approval dispatch raised for %s (target=%s:%s, "
                    "decision=%s): %s",
                    notification_id, target_kind, target_id, answer, exc,
                )
                result = _handlers.DispatchResult(
                    ok=False,
                    audit_event={
                        "event": "approval-acted",
                        "notification_id": notification_id,
                        "target_kind": target_kind,
                        "target_id": target_id,
                        "decision": answer,
                        "ok": False,
                        "error": f"dispatcher raised: {exc}",
                    },
                )

        answerer_id = actor_id_of(answerer)
        attribution: dict[str, Any] = {"answered_by": answered_by}
        if actor:
            attribution["answered_by_actor"] = actor
        audit_attribution = dict(attribution)
        if answerer_id:
            audit_attribution["answered_by_actor_id"] = answerer_id
        await self._append_approval_audit(
            {**result.audit_event, **audit_attribution},
        )

        # Snooze keeps the row pending and stamps ``redeliver_at`` so
        # the periodic maintenance tick (:meth:`redeliver_due`) fans it
        # out again at the snooze time. ``expires_at`` moves past the
        # re-delivery point so the expiry sweep cannot kill the row
        # before it resurfaces.
        snoozed = result.snooze_until is not None and result.ok
        snooze_until = result.snooze_until
        if snoozed:
            try:
                snooze_dt = datetime.fromisoformat(snooze_until)
            except ValueError:
                # A dispatcher returned a malformed timestamp. Fall back
                # to a 24h snooze rather than crash the answer route
                # (which would leave the row pending with its Telegram
                # buttons already consumed — the exact silent-loss shape
                # this path exists to prevent).
                logger.warning(
                    "dispatcher returned malformed snooze_until %r for %s; "
                    "defaulting to +24h",
                    snooze_until, notification_id,
                )
                snooze_dt = datetime.now(timezone.utc) + timedelta(hours=24)
                snooze_until = snooze_dt.isoformat()
            expiry_hours = self.config.notifications.default_expiry_hours
            new_expires_at = (
                snooze_dt + timedelta(hours=expiry_hours)
            ).isoformat()
            settled = await self.db.snooze_notification(
                notification_id, snooze_until, new_expires_at,
                attribution=attribution_for(answerer),
            )
            if result.after_snooze is not None:
                await result.after_snooze(settled)
        else:
            settled = await self.db.answer_notification(
                notification_id, answer, answered_by, actor=actor,
                attribution=attribution_for(answerer),
            )
        if not settled:
            # The expiry sweep can take a claimed row while its dispatcher
            # runs, which leaves the action done and the row expired. The
            # claim already stored who decided.
            logger.warning(
                "approval %s stopped being pending during its dispatch; the "
                "%r decision ran, and the expired row names who decided but "
                "not the answer",
                notification_id, answer,
            )

        from nerve.agent.streaming import broadcaster
        payload = {
            "type": "notification_answered",
            "notification_id": notification_id,
            "session_id": session_id,
            "answer": answer,
            "approval_status": "snoozed" if snoozed else "answered",
            "dispatch_ok": result.ok,
            "actor_id": answerer_id,
            **attribution,
        }
        if snoozed:
            payload["snooze_until"] = snooze_until
        else:
            payload["answered_at"] = await self._answered_at(notification_id)
        await broadcaster.broadcast("__global__", payload)

        return True

    async def _append_approval_audit(self, event: dict[str, Any]) -> None:
        """Append an approval-lifecycle record to the mechanical-actions log.

        Uses the same audit log that the propose-mechanical-action
        primitive writes to (``~/.nerve/mechanical-actions/audit.jsonl``)
        so the proposal lifecycle (``proposed`` -> ``approval-acted``
        -> ``approved``/``declined``/``executed``, plus
        ``approval-expired`` when a card dies unanswered) is visible in
        one place. The shared helper module
        ``scripts/_mechanical_action.py`` lives under the workspace, so
        we import it dynamically by path rather than as a real Python
        package.
        """
        workspace = _resolve_workspace(self.config)
        if workspace is None:
            logger.debug(
                "approval audit: no workspace configured; event=%s",
                event.get("event"),
            )
            return
        try:
            helper = _load_mechanical_action_helper(workspace)
        except Exception as exc:  # defensive: never crash the route
            logger.warning(
                "approval audit: cannot load helper at %s: %s",
                workspace, exc,
            )
            return

        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        # Re-use the helper's append path. Use a tag the helper hasn't
        # whitelisted yet by patching VALID_EVENTS just for our event,
        # so the helper validation stays strict for everything else.
        record = {"ts": ts, **event}
        valid = getattr(helper, "VALID_EVENTS", None)
        event_name = event.get("event")
        if isinstance(valid, set) and event_name and event_name not in valid:
            valid.add(event_name)

        try:
            await asyncio.to_thread(helper.append_audit, record, None)
        except Exception as exc:
            logger.warning(
                "approval audit append failed: %s (event=%s)",
                exc, event.get("event"),
            )

    def _dispatch_into_session(
        self,
        session_id: str,
        message: str,
        *,
        source: str,
        actor: Actor | None,
        channel: str | None = None,
        internal: bool = False,
        client_msg_id: str | None = None,
        origin: str | None = None,
        steer: bool = False,
    ) -> None:
        """Fire-and-forget ``engine.run()`` into a session.

        Safe to call while the session is mid-turn: ``engine.run``
        holds a per-session lock, so the injected message waits behind
        any in-flight turn and runs when it finishes (FIFO) — the
        wakeup-dispatcher pattern. Never skip-on-busy here; that drops
        the message.

        ``steer``: the message goes into the session's running turn when
        that turn takes steered messages (``engine.run(mode="steer")``), and
        waits as above when it does not. ``client_msg_id`` is the id that
        the session's clients know the message by. ``origin`` is where the
        message was written (a channel name), as for a message of that
        channel: a turn that a message of the web chat starts takes steered
        messages.

        ``actor`` writes the turn's user row. For a relayed answer it is the
        person who answered, or ``None`` when the answer came through a
        channel that names no person. For a notice that this service writes
        itself (an expiry note) it is the system actor. The turn runs in an
        existing session, so the agent's work in it records that session's
        cause.
        """
        task = asyncio.create_task(
            self.engine.run(
                session_id=session_id,
                user_message=message,
                source=source,
                channel=channel,
                internal=internal,
                actor=actor,
                client_msg_id=client_msg_id,
                origin=origin,
                mode="steer" if steer else "queue",
            )
        )
        task.add_done_callback(self._on_answer_task_done)

    def _on_answer_task_done(self, task: asyncio.Task) -> None:
        """Log errors from answer injection tasks.

        Attached as a done_callback so exceptions from fire-and-forget
        asyncio.create_task() calls are surfaced instead of silently lost.
        """
        if task.cancelled():
            return
        exc = task.exception()
        from nerve.agent.engine import SessionClosedError

        if isinstance(exc, SessionClosedError):
            logger.info("Answer injection dropped: %s", exc)
        elif exc:
            logger.error("Answer injection task failed: %s", exc)

    async def handle_dismiss(
        self, notification_id: str, *, actor: Actor | None = None,
    ) -> bool:
        """Dismiss a pending notification.

        ``actor`` is the person who dismissed it, recorded in
        ``dismissed_by_actor_id``. Every dismissal sends a
        ``notification_dismissed`` web broadcast. A question or an approval
        then ends without an answer, as at expiry: the Telegram and Slack
        cards say so and lose their buttons, an approval gets an
        ``approval-dismissed`` audit event, and the asking session of a
        question gets an internal note, written by ``actor``.

        Raises:
            NotAcceptingTurnsError: the dismissal of a question while the
                engine drains, when its session takes the note. The
                question stays pending.
        """
        notif = await self.db.get_notification(notification_id)
        if not notif or notif["status"] != "pending":
            return False

        kind = notif.get("type")
        session_id = notif["session_id"]
        title = notif.get("title") or ""
        takes_note = kind == "question" and await self._takes_note(
            session_id, "dismissal note",
        )
        # During a drain the turn with the note is refused. Keep the
        # question pending, so the person can dismiss it after the restart.
        if takes_note and not self.engine.accepting_turns:
            from nerve.agent.engine import NotAcceptingTurnsError

            raise NotAcceptingTurnsError()

        if not await self.db.dismiss_notification(
            notification_id, attribution=attribution_for(actor),
        ):
            return False

        from nerve.agent.streaming import broadcaster
        try:
            await broadcaster.broadcast("__global__", {
                "type": "notification_dismissed",
                "notification_id": notification_id,
                "session_id": session_id,
                "notification_type": kind,
                "title": title,
                "actor_id": actor_id_of(actor),
            })
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(
                "dismissal broadcast failed for %s: %s", notification_id, exc,
            )

        if kind in ("question", "approval"):
            await self._edit_telegram_closed(notif, _DISMISSED_LINE)
            await self._edit_slack_closed(notif, _DISMISSED_LINE)

        if kind == "approval":
            await self._append_approval_audit({
                "event": "approval-dismissed",
                "notification_id": notification_id,
                "target_kind": notif.get("target_kind") or "",
                "target_id": notif.get("target_id") or "",
                "redelivery_count": notif.get("redelivery_count") or 0,
                "dismissed_by_actor_id": actor_id_of(actor),
            })

        if takes_note:
            self._dispatch_into_session(
                session_id,
                f"[Question dismissed without an answer: {title}]",
                source="notification:dismiss",
                actor=actor,
                internal=True,
            )
        return True

    # ------------------------------------------------------------------ #
    #  Fanout to channels                                                  #
    # ------------------------------------------------------------------ #

    async def _fanout(
        self,
        notification_id: str,
        session_id: str,
        notif_type: str,
        title: str,
        body: str,
        priority: str,
        options: list[str] | None = None,
        channels: list[str] | None = None,
        silent: bool = False,
        option_labels: dict[str, str] | None = None,
        extra_web: dict[str, Any] | None = None,
        plan_id: str | None = None,
        stream_wait: float = 0.0,
    ) -> None:
        """Deliver notification to all configured channels in parallel.

        ``option_labels`` is used by ``approval``-kind notifications: it
        maps the canonical option ``value`` (sent back on the callback
        as the answer string) to the human-facing label rendered on the
        button. ``None`` for the legacy ``question`` path, where the
        label and the value are identical.

        ``extra_web`` merges additional fields into the web broadcast
        payload only — the re-delivery tick uses it to flag
        ``redelivered: true`` so the UI can badge a resurfaced card.

        ``plan_id`` names the plan of a ``notify`` row. Telegram adds an
        "Open plan" button for it.

        ``stream_wait`` is the time that Slack and Web Push have, side by
        side, until a stream of the channel gateway can take the item.

        Without ``channels`` the configured list goes out, with the panel
        in it (:meth:`NotificationsConfig.delivery_channels`), and Web Push
        to the browsers that turned it on (:func:`webpush.deliver`). In
        external mode the platform delivers Web Push, and the notification
        is handed over to it (:func:`platform_push.hand_over`). A channel whose
        ``notifications.levels`` entry is ``important`` skips an item below
        that level (:meth:`NotificationsConfig.wants`).

        During quiet hours an item that is not ``urgent`` goes out without
        sound (:func:`deliver_silently`): Telegram gets
        ``disable_notification`` and the web event gets ``silent: true``.
        """
        silent = silent or deliver_silently(self.config, priority)
        settings = self.config.notifications
        target_channels = [
            name for name in (channels or [*settings.delivery_channels(), webpush.PUSH_CHANNEL])
            if settings.wants(name, notif_type, priority)
        ]

        async def _deliver(channel_name: str) -> str | None:
            """Deliver to a single channel, return name on success."""
            try:
                if channel_name == "web":
                    await self._deliver_web(
                        notification_id, session_id, notif_type,
                        title, body, priority, options,
                        option_labels=option_labels,
                        extra={**(extra_web or {}), "silent": True} if silent else extra_web,
                    )
                    await self.db.record_notification_delivery(
                        notification_id, "web",
                    )
                    if stream_wait:
                        # The panel lists the item during the wait of the
                        # other channels, and after a stop that ends it.
                        await self.db.update_notification(
                            notification_id, channels_delivered=json.dumps(["web"]),
                        )
                    return "web"
                elif channel_name == "telegram":
                    msg_id = await self._deliver_telegram(
                        notification_id, session_id, notif_type,
                        title, body, priority, options,
                        silent=silent, option_labels=option_labels,
                        plan_id=plan_id,
                    )
                    if msg_id:
                        await self.db.update_notification(
                            notification_id,
                            telegram_message_id=str(msg_id),
                        )
                    return "telegram" if msg_id else None
                elif channel_name == "slack":
                    msg_id = await self._deliver_slack(
                        notification_id, session_id, notif_type,
                        title, body, priority, options,
                        option_labels=option_labels, stream_wait=stream_wait,
                    )
                    if not msg_id:
                        return None
                    return "slack"
                elif channel_name == webpush.PUSH_CHANNEL:
                    if webpush.platform_sends():
                        pushed = await platform_push.hand_over(
                            self.engine.get_channel_runtime("hosted"), self.config,
                            notification_id=notification_id, notif_type=notif_type,
                            title=title, body=body, priority=priority, silent=silent,
                            stream_wait=stream_wait,
                        )
                    else:
                        pushed = await webpush.deliver(
                            self.db, self.config, notification_id=notification_id,
                            notif_type=notif_type, title=title, body=body,
                            priority=priority, silent=silent,
                        )
                    return webpush.PUSH_CHANNEL if pushed else None
                else:
                    logger.warning(
                        "notifications.channels names %r, which nothing "
                        "delivers to; notification %s skips it",
                        channel_name, notification_id,
                    )
            except Exception as e:
                logger.error(
                    "Failed to deliver %s to %s: %s",
                    notification_id, channel_name, e,
                )
            return None

        results = await asyncio.gather(
            *(_deliver(ch) for ch in target_channels),
            return_exceptions=True,
        )
        channels_delivered = [r for r in results if isinstance(r, str)]

        await self.db.update_notification(
            notification_id,
            channels_delivered=json.dumps(channels_delivered),
        )

    async def _deliver_web(
        self,
        notification_id: str,
        session_id: str,
        notif_type: str,
        title: str,
        body: str,
        priority: str,
        options: list[str] | None,
        option_labels: dict[str, str] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Broadcast notification to web UI via the global broadcaster.

        For approval-kind rows we also include ``option_labels`` so the
        web NotificationCard can render readable button text while the
        button click still sends the canonical ``value`` back through
        the answer endpoint. ``extra`` fields (e.g. ``redelivered``)
        are merged into the payload verbatim.
        """
        from nerve.agent.streaming import broadcaster
        message = {
            "type": "notification",
            "notification_id": notification_id,
            "notification_type": notif_type,
            "session_id": session_id,
            "title": title,
            "body": body,
            "priority": priority,
            "options": options,
        }
        if option_labels:
            message["option_labels"] = option_labels
        if extra:
            message.update(extra)
        await broadcaster.broadcast("__global__", message)

    async def _broadcast_silenced_web(
        self,
        notification_id: str,
        session_id: str,
        title: str,
        body: str,
        priority: str,
        match: dict | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Surface a silenced ``notify`` on the web UI without delivering it.

        Reuses the ``__global__`` notification event shape but flags
        ``silenced=True`` so the web client renders a greyed row and skips
        the toast/sound. We also stamp ``channels_delivered=["web"]`` so
        the row appears in the web notifications list (which filters by
        the ``web`` channel) — the suppression must stay *visible*, only
        the escalation is filtered.
        """
        from nerve.agent.streaming import broadcaster

        await self.db.update_notification(
            notification_id, channels_delivered=json.dumps(["web"]),
        )
        await self.db.record_notification_delivery(notification_id, "web")

        message: dict[str, Any] = {
            "type": "notification",
            "notification_id": notification_id,
            "notification_type": "notify",
            "session_id": session_id,
            "title": title,
            "body": body,
            "priority": priority,
            "options": None,
            "silenced": True,
        }
        if match:
            message["silence_reason"] = match.get("reason", "")
            message["silence_pattern"] = match.get("pattern", "")
            message["silenced_by"] = match.get("id", "")
        if metadata:
            message["metadata"] = metadata
        await broadcaster.broadcast("__global__", message)

    def _resolve_telegram_chat_id(self) -> int | None:
        """Resolve the Telegram chat ID for notification delivery."""
        chat_id = self.config.notifications.telegram_chat_id
        if chat_id:
            return chat_id
        allowed = self.config.telegram.allowed_users
        if allowed:
            return allowed[0]
        logger.warning("No telegram_chat_id configured for notifications")
        return None

    def _resolve_telegram_target(self) -> str | None:
        """The configured sink as a channel target: the chat, or a topic in it."""
        from nerve.channels.telegram import format_target

        chat_id = self._resolve_telegram_chat_id()
        if not chat_id:
            return None
        return format_target(chat_id, self.config.notifications.telegram_thread_id)

    async def _telegram_topic_of(self, session_id: str) -> str | None:
        """The topic a session lives in, as a channel target, or ``None``.

        A session bound to a Telegram topic gets its pushes there, next to
        the conversation they are about, rather than in the sink.
        """
        if not session_id or not self.config.telegram.topics.enabled:
            return None
        for key in await self.db.get_channel_keys_for_session(session_id):
            channel, _, target = key.partition(":")
            if channel == "telegram" and ":" in target:
                return target
        return None

    def _labels_session(self, target: str) -> bool:
        """Whether a card sent to *target* names its session.

        Inside the session's own topic the topic is the label. The sink,
        a topic included, gathers every session's pushes, so it keeps it.
        """
        return ":" not in target or target == self._resolve_telegram_target()

    def _get_telegram_channel(self):
        """Get the TelegramChannel instance, or None if unavailable."""
        channel = self.engine.router.get_channel("telegram")
        if not channel or not hasattr(channel, '_app') or channel._app is None:
            return None
        return channel

    def _get_telegram_bot(self):
        """Get the Telegram bot instance, or None if unavailable."""
        channel = self._get_telegram_channel()
        if not channel:
            return None
        return channel._app.bot

    async def _session_link(self, session_id: str) -> str | None:
        """A Markdown link to the page of a session in the web UI, or ``None``.

        There is a link with ``gateway.public_url`` and a stored session: an
        ID such as ``system`` names no session. The link text is the
        session's title, or its ID while it has no title.
        """
        url = session_url(self.config, session_id)
        if not url:
            return None
        try:
            session = await self.db.get_session(session_id)
        except Exception as exc:
            # The link is a convenience: a failed lookup must not cost the
            # delivery of the notification.
            logger.warning(
                "Session lookup for the link of %s failed: %s", session_id, exc,
            )
            return None
        if not session:
            return None
        label = (session.get("title") or "").strip() or session_id
        return markdown_link(label, url)

    async def _build_notification_text(
        self, session_id: str, title: str, body: str, priority: str,
        *, label_session: bool = True,
    ) -> str:
        """Compose the chat message text for a notification.

        Shared by Telegram and Slack, and within each by the initial
        delivery, the re-delivery tick, and the expiry edit (which rebuilds
        the original text to append a status line). Markdown is converted
        per channel at send time.

        The last line names the session that raised the notification, unless
        the label is switched off for it (``show_session_label``). It is a
        link to the session in the web UI when there is one
        (:meth:`_session_link`) and the text before it leaves the link whole
        (:func:`nerve.links.link_stays_whole`). Otherwise it names the session
        by its ID.
        ``label_session=False`` leaves the label out, for a card inside the
        session's own topic.
        """
        priority_prefix = self.config.notifications.priority_prefixes.get(priority, "")
        if title:
            text = f"{priority_prefix}{title}"
            if body:
                text += f"\n\n{body}"
        else:
            text = body or ""
        if label_session and self._should_show_session_label(session_id):
            text += "\n\nSession: "
            link = await self._session_link(session_id)
            text += link if link and link_stays_whole(text, link) else session_id
        return text

    def _telegram_link_preview(self, session_id: str, title: str, body: str, text: str):
        """The link preview options of a Telegram message with this ``text``.

        Telegram shows a preview of the first address in a message. Where
        that would be a page of the web UI, the preview is a card of the web
        UI's own page under every notification, so it is switched off. A
        message keeps Telegram's default when the first ``http://`` or
        ``https://`` address in its title or body leads somewhere else, and
        when it has no session link. An address inside code is none: Telegram
        makes no link of it, and the session link would be the first.
        """
        url = session_url(self.config, session_id)
        if not url or f"]({url})" not in text:
            return None
        own = _OWN_ADDRESS_RE.search(without_code(f"{title}\n{body}"))
        if own and not _at_address(own.string, own.start(), self.config.gateway.public_url):
            return None
        from telegram import LinkPreviewOptions
        return LinkPreviewOptions(is_disabled=True)

    async def _deliver_telegram(
        self,
        notification_id: str,
        session_id: str,
        notif_type: str,
        title: str,
        body: str,
        priority: str,
        options: list[str] | None,
        silent: bool = False,
        option_labels: dict[str, str] | None = None,
        plan_id: str | None = None,
    ) -> str | None:
        """Send notification to Telegram, with inline keyboard for questions/approvals.

        A ``notify`` with a ``plan_id`` gets an "Open plan" button. It sends
        the ``plan:view:`` callback of the ``/plans`` command, which shows the
        plan in the chat with its review actions.
        """
        bot = self._get_telegram_bot()
        if not bot:
            logger.warning("Telegram bot not available for notification %s", notification_id)
            return None

        from nerve.channels.telegram import _TOPIC_GONE_ERRORS, _error_says

        topic = await self._telegram_topic_of(session_id)
        sink = self._resolve_telegram_target()
        if topic and topic != sink:
            try:
                return await self._send_telegram_to(
                    topic, bot, notification_id, notif_type, session_id, title,
                    body, priority, options, silent, option_labels, plan_id,
                )
            except Exception as exc:
                if not _error_says(exc, _TOPIC_GONE_ERRORS):
                    raise
                # A person deleted the session's topic. Unbind it, so later
                # pushes stop trying it, and deliver this one to the sink.
                logger.info(
                    "Telegram topic %s of session %s is gone; unbound it, "
                    "notification %s goes to the notification chat",
                    topic, session_id, notification_id,
                )
                router = getattr(self.engine, "router", None)
                if router is not None and hasattr(router, "forget_channel"):
                    await router.forget_channel(f"telegram:{topic}")
        if not sink:
            return None
        return await self._send_telegram_to(
            sink, bot, notification_id, notif_type, session_id, title,
            body, priority, options, silent, option_labels, plan_id,
        )

    async def _send_telegram_to(
        self,
        target: str,
        bot: object,
        notification_id: str,
        notif_type: str,
        session_id: str,
        title: str,
        body: str,
        priority: str,
        options: list[str] | None,
        silent: bool,
        option_labels: dict[str, str] | None,
        plan_id: str | None,
    ) -> str | None:
        """Send one notification card to *target* (a chat, or a topic in it)."""
        from nerve.channels.telegram import parse_target
        chat_id, thread_id = parse_target(target)

        text = await self._build_notification_text(
            session_id, title, body, priority,
            label_session=self._labels_session(target),
        )
        link_preview = self._telegram_link_preview(session_id, title, body, text)

        if notif_type in ("question", "approval") and options:
            button_labels: list[str | tuple[str, str]] = []
            for value in options:
                if notif_type == "approval":
                    label = (
                        (option_labels or {}).get(value)
                        or value.replace("_", " ").title()
                    )
                    emoji = _APPROVAL_EMOJIS.get(value, "")
                    rendered = f"{emoji} {label}".strip() if emoji else label
                    button_labels.append((rendered, value))
                else:
                    button_labels.append(value)
            msg_id = await self._send_telegram_inline(
                chat_id, notification_id, text, button_labels, silent=silent,
                link_preview=link_preview,
                thread_id=thread_id,
            )
        else:
            markup = None
            callback_data = f"plan:view:{plan_id}"
            if plan_id and len(callback_data.encode("utf-8")) <= _CALLBACK_DATA_MAX_BYTES:
                from telegram import InlineKeyboardButton, InlineKeyboardMarkup
                markup = InlineKeyboardMarkup(
                    [[InlineKeyboardButton("Open plan", callback_data=callback_data)]]
                )
            from nerve.channels.telegram import TelegramChannel

            msg = None
            channel = self._get_telegram_channel()
            if markup is None and isinstance(channel, TelegramChannel):
                # A plain card can be a rich message. One with a button
                # cannot: "Open plan" edits the card's text in place.
                msg = await channel.send_rich_notification(
                    chat_id, thread_id, text, silent=silent,
                    link_preview=link_preview,
                )
            if msg is None:
                msg = await self._send_telegram_html(
                    bot, chat_id, text, reply_markup=markup, silent=silent,
                    link_preview=link_preview,
                    thread_id=thread_id,
                )
            msg_id = str(msg.message_id)

        # Cache for reaction context lookups, and record the reply route so a
        # user replying to this notification reaches the session that raised
        # it (e.g. a cron/background session).
        if msg_id:
            channel = self._get_telegram_channel()
            if channel:
                channel._cache_message(int(msg_id), chat_id, text, thread_id)
                await channel._record_reply_route(int(msg_id), chat_id, session_id)
            # The target names the topic too, so /reply and a button tap
            # answer the card only where it was delivered.
            await self.db.record_notification_delivery(
                notification_id,
                "telegram",
                target=target,
                message_id=str(msg_id),
            )

        return msg_id

    @staticmethod
    async def _send_telegram_html(
        bot: object,
        chat_id: int,
        text: str,
        *,
        reply_markup: object | None = None,
        silent: bool = False,
        link_preview: object | None = None,
        thread_id: int | None = None,
    ) -> object:
        """Send a message with markdown→HTML conversion and plain-text fallback.

        ``link_preview`` is Telegram's ``link_preview_options`` for the
        message (:meth:`_telegram_link_preview`); ``None`` leaves Telegram's
        default.
        """
        from nerve.channels.telegram import _in_thread, _md_to_tg_html
        from telegram.constants import ParseMode

        preview = {"link_preview_options": link_preview} if link_preview is not None else {}
        html_text = _md_to_tg_html(text)
        try:
            return await bot.send_message(
                chat_id=chat_id, text=html_text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
                disable_notification=silent,
                **preview,
                **_in_thread(thread_id),
            )
        except Exception:
            return await bot.send_message(
                chat_id=chat_id, text=text,
                reply_markup=reply_markup,
                disable_notification=silent,
                **preview,
                **_in_thread(thread_id),
            )

    async def _send_telegram_inline(
        self,
        chat_id: int,
        notification_id: str,
        text: str,
        options: list[str | tuple[str, str]],
        silent: bool = False,
        link_preview: object | None = None,
        thread_id: int | None = None,
    ) -> str | None:
        """Send Telegram message with inline keyboard buttons.

        ``options`` accepts either a flat list of strings (question kind:
        each option is both the label and the answer) or a list of
        ``(label, value)`` tuples (approval kind: emoji-prefixed label,
        canonical value sent back on the callback).

        Option text can outgrow the 64-byte callback_data cap, so a question
        button sends ``notifopt:<id>:<index>``, which
        :meth:`resolve_telegram_answer` maps back to the stored option. An
        approval button sends ``notif:<id>:<value>``.
        """
        bot = self._get_telegram_bot()
        if not bot:
            return None

        from telegram import InlineKeyboardButton, InlineKeyboardMarkup

        buttons = []
        for index, entry in enumerate(options):
            if isinstance(entry, tuple):
                label, value = entry
                callback_data = (
                    f"notif:{notification_id}:"
                    f"{_fit_callback_value(notification_id, value)}"
                )
            else:
                label = entry
                callback_data = f"notifopt:{notification_id}:{index}"
            buttons.append([InlineKeyboardButton(label, callback_data=callback_data)])

        keyboard = InlineKeyboardMarkup(buttons)

        msg = await self._send_telegram_html(
            bot, chat_id, text, reply_markup=keyboard, silent=silent,
            link_preview=link_preview,
            thread_id=thread_id,
        )

        await self.db.update_notification(
            notification_id, telegram_chat_id=str(chat_id),
        )

        return str(msg.message_id)

    async def resolve_telegram_answer(
        self, notification_id: str, payload: str, *, by_index: bool,
    ) -> str | None:
        """Return the answer a tapped inline button stands for.

        A ``notifopt:`` question button (``by_index``) names an option by
        index: resolve it to the stored option, or to ``None`` when the
        row is gone or the index is out of range. A ``notif:`` button
        carries the answer text itself (see :func:`_uncut_answer`).
        """
        options = _stored_options(await self.db.get_notification(notification_id))
        if not by_index:
            return _uncut_answer(notification_id, payload, options)
        try:
            index = int(payload)
        except ValueError:
            return None
        return options[index] if 0 <= index < len(options) else None

    # ------------------------------------------------------------------ #
    #  Slack delivery                                                      #
    # ------------------------------------------------------------------ #

    def _get_slack_channel(self):
        """Get the connected SlackChannel, or None if unavailable."""
        channel = self.engine.router.get_channel("slack")
        if not channel or not getattr(channel, "is_available", False):
            return None
        return channel

    async def _deliver_slack(
        self,
        notification_id: str,
        session_id: str,
        notif_type: str,
        title: str,
        body: str,
        priority: str,
        options: list[str] | None,
        option_labels: dict[str, str] | None = None,
        stream_wait: float = 0.0,
    ) -> str | None:
        """Send a notification to Slack, with Block Kit buttons for answers.

        ``stream_wait`` is for hosted Slack, which posts on a stream of the
        channel gateway: how many seconds the post may wait for one.
        """
        post_options: dict[str, Any] = {}
        hosted = self.engine.get_channel_runtime("hosted") if stream_wait else None
        if hosted is not None and "slack" in hosted.channels and self.config.slack.enabled:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + stream_wait
            await hosted.operations.connections("notify", "slack", stream_wait=stream_wait)
            post_options["stream_wait"] = max(0.0, deadline - loop.time())
        channel = self._get_slack_channel()
        if not channel:
            # Slack is in the default channel list, so most installations
            # reach here with it switched off. An absent channel is that
            # case and stays quiet; a registered one that cannot take
            # traffic is worth a line.
            if self.engine.router.get_channel("slack") is None:
                logger.debug(
                    "Slack is not running; notification %s skips it",
                    notification_id,
                )
            else:
                logger.warning(
                    "Slack channel not available for notification %s",
                    notification_id,
                )
            return None

        text = await self._build_notification_text(session_id, title, body, priority)

        button_options: list[tuple[str, str]] = []
        if notif_type in ("question", "approval") and options:
            for value in options:
                if notif_type == "approval":
                    label = (
                        (option_labels or {}).get(value)
                        or value.replace("_", " ").title()
                    )
                    emoji = _APPROVAL_EMOJIS.get(value, "")
                    rendered = f"{emoji} {label}".strip() if emoji else label
                else:
                    rendered = value
                button_options.append((rendered, value))

        delivery = await channel.post_notification(
            notification_id,
            text,
            button_options or None,
            **post_options,
        )
        if not delivery:
            return None
        target, message_id = delivery
        await self.db.record_notification_delivery(
            notification_id,
            "slack",
            target=target,
            message_id=message_id,
        )
        return message_id

    async def _edit_slack_closed(
        self, notif: dict[str, Any], status_line: str,
    ) -> None:
        """Best-effort edit of the Slack card of a row that closed unanswered.

        Rebuilds the original text from the row and appends ``status_line``,
        dropping the now-dead buttons. All failures are swallowed by design.
        """
        channel = self._get_slack_channel()
        if not channel:
            return
        delivery = await self.db.get_latest_notification_delivery(
            notif["id"], "slack",
        )
        if not delivery or not delivery.get("message_id"):
            return

        text = await self._build_notification_text(
            notif["session_id"],
            notif.get("title") or "",
            notif.get("body") or "",
            notif.get("priority") or "normal",
        )
        text += f"\n\n{status_line}"
        await channel.expire_notification(
            delivery["target"],
            str(delivery["message_id"]),
            text,
        )

    # ------------------------------------------------------------------ #
    #  Maintenance (called by the periodic background tick)                #
    # ------------------------------------------------------------------ #

    async def redeliver_due(self) -> int:
        """Re-fan-out pending rows whose ``redeliver_at`` has passed.

        This is the re-delivery tick that makes "Snooze 24h" a real
        round trip: the snoozed row resurfaces as a fresh Telegram card
        (new inline keyboard, new message id stored) and a fresh web
        broadcast flagged ``redelivered: true``. Each cycle bumps
        ``redelivery_count``; at ``config.notifications.max_redeliveries``
        the row expires (with reporting) instead of re-sending, so an
        auto-snoozing loop can't nag forever.

        Returns the number of notifications re-delivered.
        """
        rows = await self.db.get_due_redeliveries()
        if not rows:
            return 0

        max_redeliveries = self.config.notifications.max_redeliveries
        redelivered = 0
        capped: list[dict[str, Any]] = []

        for notif in rows:
            if (notif.get("redelivery_count") or 0) >= max_redeliveries:
                capped.append(notif)
                continue
            try:
                await self._redeliver_one(notif)
                redelivered += 1
            except Exception as exc:  # defensive: one bad row ≠ dead tick
                logger.error(
                    "re-delivery failed for %s: %s", notif.get("id"), exc,
                )

        if capped:
            expired: list[dict[str, Any]] = []
            for notif in capped:
                if await self.db.expire_notification(notif["id"]):
                    row = dict(notif)
                    row["status"] = "expired"
                    expired.append(row)
            logger.info(
                "%d snoozed notification(s) hit the re-delivery cap (%d) "
                "and expired: %s",
                len(expired), max_redeliveries,
                ", ".join(r["id"] for r in expired),
            )
            await self._report_expired(expired)

        return redelivered

    async def _redeliver_one(self, notif: dict[str, Any]) -> None:
        """Fan a single snoozed row back out to its channels."""
        notification_id = notif["id"]
        options = json.loads(notif["options"]) if notif.get("options") else None
        try:
            metadata = json.loads(notif["metadata"]) if notif.get("metadata") else {}
        except (TypeError, ValueError):
            metadata = {}
        option_labels = metadata.get("option_labels") or None
        new_count = (notif.get("redelivery_count") or 0) + 1

        # Restart the expiry window: a resurfaced card needs a full
        # answering window, and (edge case) a row whose original expiry
        # already passed must not be reaped by the expire pass of the
        # very sweep that just re-delivered it.
        new_expires_at = (
            datetime.now(timezone.utc)
            + timedelta(hours=self.config.notifications.default_expiry_hours)
        ).isoformat()

        # Bump the counter *before* the fanout so a mid-fanout crash
        # can't replay the send every 15 minutes.
        marked = await self.db.mark_notification_redelivered(
            notification_id, new_expires_at,
        )
        if not marked:
            return  # answered/expired between select and mark

        logger.info(
            "Re-delivering snoozed notification %s (cycle %d)",
            notification_id, new_count,
        )
        await self._fanout(
            notification_id,
            notif["session_id"],
            notif["type"],
            notif.get("title") or "",
            notif.get("body") or "",
            notif.get("priority") or "normal",
            options=options,
            option_labels=option_labels,
            extra_web={"redelivered": True, "redelivery_count": new_count},
        )

    async def expire_stale(self) -> int:
        """Expire pending notifications past their expiry time.

        Unlike the original blind status flip, every expired
        ``question``/``approval`` is reported: the asking session gets
        an internal note (questions), the mechanical-actions audit log
        gets an ``approval-expired`` event (approvals), the web UI gets
        a ``notification_expired`` broadcast, and the Telegram card is
        edited to show it expired. ``notify``-kind expiry stays silent.

        Does nothing while the engine drains: the turn with the note would
        be refused. The sweep after the restart expires the rows.
        """
        if not self.engine.accepting_turns:
            return 0
        rows = await self.db.expire_due_notifications()
        if rows:
            await self._report_expired(rows)
        return len(rows)

    async def expire_session_questions(self, session_id: str) -> int:
        """Expire the pending questions of a session that was archived or
        deleted, and report each one as :meth:`expire_stale` does (web
        broadcast, Telegram and Slack card edits). The session gets no note:
        :meth:`_takes_note` refuses an archived or missing session.
        Approvals stay pending, because their answer acts on their target,
        not on the session. Returns the number of expired questions.
        """
        rows = await self.db.expire_pending_questions_for_session(session_id)
        if rows:
            logger.info(
                "Expired %d pending question(s) of closed session %s",
                len(rows), session_id,
            )
            await self._report_expired(rows)
        return len(rows)

    async def _report_expired(self, rows: list[dict[str, Any]]) -> None:
        """Report expired questions/approvals to every interested party.

        Silent-by-construction expiry was the bug: the asking session
        believed the user simply never replied, and the user's card just
        vanished. Each reporting leg is individually best-effort so one
        failure (e.g. a Telegram edit on an old message) never blocks
        the others.
        """
        reportable = [
            r for r in rows if r.get("type") in ("question", "approval")
        ]
        if not reportable:
            return

        from nerve.agent.streaming import broadcaster

        for notif in reportable:
            # Web: gray the card live.
            try:
                await broadcaster.broadcast("__global__", {
                    "type": "notification_expired",
                    "notification_id": notif["id"],
                    "session_id": notif["session_id"],
                    "notification_type": notif["type"],
                    "title": notif.get("title") or "",
                })
            except Exception as exc:  # pragma: no cover - defensive
                logger.warning(
                    "expiry broadcast failed for %s: %s", notif["id"], exc,
                )

            # Chat channels: mark the card expired, drop dead buttons.
            await self._edit_telegram_closed(notif, _EXPIRED_LINE)
            await self._edit_slack_closed(notif, _EXPIRED_LINE)

            # Approvals: the proposer is the mechanical pipeline, not a
            # conversation — record the expiry in its audit log.
            if notif.get("type") == "approval":
                await self._append_approval_audit({
                    "event": "approval-expired",
                    "notification_id": notif["id"],
                    "target_kind": notif.get("target_kind") or "",
                    "target_id": notif.get("target_id") or "",
                    "redelivery_count": notif.get("redelivery_count") or 0,
                })

        # Questions: tell the asking session its question died, so the
        # agent can adapt (re-ask, escalate, or record "no decision").
        # Batched per session — one injection per sweep, not per row.
        questions = [r for r in reportable if r.get("type") == "question"]
        by_session: dict[str, list[dict[str, Any]]] = {}
        for notif in questions:
            by_session.setdefault(notif["session_id"], []).append(notif)
        for session_id, session_rows in by_session.items():
            await self._inject_expiry_note(session_id, session_rows)

    async def _inject_expiry_note(
        self, session_id: str, rows: list[dict[str, Any]],
    ) -> None:
        """Inject an expired-unanswered note into the asking session.

        Dispatched unconditionally — ``engine.run`` serializes per
        session, so a mid-turn session just processes the note when its
        current turn finishes (same pattern as the wakeup dispatcher
        and ``handle_answer``). Skipped for the sessions that
        :meth:`_takes_note` refuses; those got the web broadcast and
        nothing more.
        """
        if not await self._takes_note(session_id, "expiry note"):
            return

        if len(rows) == 1:
            message = (
                f"[Question expired unanswered: {rows[0].get('title') or ''}]"
            )
        else:
            titles = "\n".join(
                f"- {r.get('title') or ''}" for r in rows
            )
            message = f"[Questions expired unanswered]\n{titles}"

        self._dispatch_into_session(
            session_id,
            message,
            source="notification:expiry",
            actor=self.db.system_actor,
            internal=True,
        )

    async def _takes_note(self, session_id: str, purpose: str) -> bool:
        """Whether a session gets a note about its closed question.

        False for an external (satellite) session, whose conversation
        loop Nerve does not own, and for an archived or missing session.
        ``purpose`` names the note in the log.
        """
        try:
            session = await self.db.get_session(session_id)
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(
                "%s: session lookup failed for %s: %s",
                purpose, session_id, exc,
            )
            return False
        if not session:
            reason = "missing"
        elif session.get("status") == "archived":
            reason = "archived"
        elif session.get("source") == "external":
            reason = "external"
        else:
            return True
        logger.info(
            "%s: session %s is %s, no note", purpose, session_id, reason,
        )
        return False

    async def _edit_telegram_closed(
        self, notif: dict[str, Any], status_line: str,
    ) -> None:
        """Best-effort edit of the Telegram card of a row that closed unanswered.

        Rebuilds the original message text from the row (same builder
        the delivery used) and appends ``status_line``, dropping the
        now-dead inline keyboard. Telegram refuses edits on old
        messages (>48h) — all failures are swallowed by design.
        """
        delivery = await self.db.get_latest_notification_delivery(
            notif["id"], "telegram",
        )
        target = str(
            (delivery or {}).get("target")
            or notif.get("telegram_chat_id")
            or ""
        )
        message_id = (
            (delivery or {}).get("message_id")
            or notif.get("telegram_message_id")
        )
        if not message_id:
            return
        bot = self._get_telegram_bot()
        if not bot:
            return
        target = target or self._resolve_telegram_target()
        if not target:
            return
        from nerve.channels.telegram import parse_target
        chat_id, _ = parse_target(target)

        title = notif.get("title") or ""
        body = notif.get("body") or ""
        text = await self._build_notification_text(
            notif["session_id"], title, body, notif.get("priority") or "normal",
            label_session=self._labels_session(target),
        )
        # An edit sets the preview again, so it gets the choice of the delivery.
        link_preview = self._telegram_link_preview(notif["session_id"], title, body, text)
        preview = {"link_preview_options": link_preview} if link_preview is not None else {}
        text += f"\n\n{status_line}"

        from nerve.channels.telegram import _md_to_tg_html
        from telegram.constants import ParseMode

        try:
            await bot.edit_message_text(
                chat_id=chat_id, message_id=int(message_id),
                text=_md_to_tg_html(text), parse_mode=ParseMode.HTML,
                **preview,
            )
        except Exception:
            try:
                await bot.edit_message_text(
                    chat_id=chat_id, message_id=int(message_id),
                    text=text,
                    **preview,
                )
            except Exception as exc:
                logger.debug(
                    "telegram card edit failed for %s: %s",
                    notif["id"], exc,
                )

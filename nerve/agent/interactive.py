"""Interactive tool handler — pauses agent execution for user input.

Backend-neutral pause/approve machinery. A backend adapter (e.g.
:class:`nerve.agent.backends.claude.ClaudeToolPermissions` for the SDK's
``can_use_tool`` callback, or the Codex approval-request handlers)
translates its runtime's permission surface into
:meth:`InteractiveToolHandler.request_interaction` /
:meth:`InteractiveToolHandler.request_approval` calls; the hub broadcasts
to the UI via WebSocket ``interaction`` events and resumes once the user
responds.

No agent-runtime types (``claude_agent_sdk`` / Codex protocol) may be
imported here — this module sits on the engine side of the backend seam.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Coroutine
from uuid import uuid4

if TYPE_CHECKING:
    from nerve.identity import Actor

logger = logging.getLogger(__name__)

# Default timeout for interactive tool waits (1 hour)
INTERACTION_TIMEOUT = 3600

# Claude CLI built-ins whose permission ``can_use_tool`` decides itself (the
# PreToolUse grant hook leaves them alone). When the CLI asks, all three are
# denied on a non-interactive channel; on an interactive one
# ``AskUserQuestion`` and ``ExitPlanMode`` pause for the person, and
# ``EnterPlanMode`` is allowed at once (entering plan mode only restricts the
# agent; the bundled CLI does not even ask for it). Defined here (not in the
# claude backend) so the neutral registry and tests can reference the set
# without importing backend modules.
INTERACTIVE_TOOLS = frozenset({
    "AskUserQuestion",
    "ExitPlanMode",
    "EnterPlanMode",
})

# Approval kinds surfaced by sandboxed backends (Codex approval requests).
APPROVAL_KINDS = frozenset({
    "command_approval",
    "file_approval",
    "permission_approval",
})

# The ``tool_name`` of a GitHub-write approval (nerve/agent/github_gate.py).
GITHUB_WRITE_TOOL = "GitHubWrite"
UNREACHABLE_MESSAGE = (
    "This command writes to GitHub and needs the person's approval, but nobody "
    "can approve it from this session (no web UI and no notification channel). "
    "Ask them with the notify or ask_user tool and let them run it from a chat."
)

# Tools that modify files — trigger pre-execution snapshot
FILE_MODIFY_TOOLS = frozenset({
    "Edit",
    "Write",
    "NotebookEdit",
})

# Max file size to snapshot (1 MB)
_MAX_SNAPSHOT_SIZE = 1_024 * 1_024

# Type for async snapshot callback: fn(session_id, file_path, content)
SnapshotCallback = Callable[[str, str, str | None], Coroutine[Any, Any, None]]


@dataclass
class PendingInteraction:
    """A pending user interaction waiting for resolution."""
    interaction_id: str
    tool_name: str
    tool_input: dict[str, Any]
    event: asyncio.Event = field(default_factory=asyncio.Event)
    result: dict[str, Any] | None = None
    denied: bool = False
    deny_message: str = ""
    #: The ``interaction_type`` the UI was sent (``question``, ``plan_exit``,
    #: one of :data:`APPROVAL_KINDS`, …).
    interaction_type: str = ""
    #: The actor of the connection that sent the answer, when the channel
    #: names one (the web chat does).
    answered_by: "Actor | None" = None


@dataclass
class InteractionOutcome:
    """How a pause resolved — the backend adapter maps this onto its
    runtime's permission vocabulary."""

    denied: bool = False
    cancelled: bool = False          # session stopped while waiting
    #: Nobody answered within the pause's timeout (``denied`` is set too).
    timed_out: bool = False
    message: str = ""
    result: dict[str, Any] | None = None
    #: The actor who sent the answer, ``None`` when the channel names no one.
    answered_by: "Actor | None" = None

    @property
    def approved(self) -> bool:
        return not self.denied and not self.cancelled


class InteractiveToolHandler:
    """Per-session hub that pauses turns for user input.

    Created for each session and registered in the global registry; the
    WebSocket server routes user answers to the correct hub. Backend
    adapters call :meth:`request_interaction` (interactive built-ins) or
    :meth:`request_approval` (sandbox approval requests) and translate
    the :class:`InteractionOutcome`.

    Also tracks which files were already snapshotted this session so
    permission adapters can capture pre-modification content exactly once
    (see :meth:`mark_snapshotted`).
    """

    def __init__(
        self,
        session_id: str,
        broadcast_fn,
        snapshot_fn: SnapshotCallback | None = None,
        interactive_capable: bool = True,
    ):
        """
        Args:
            session_id: The Nerve session this hub belongs to.
            broadcast_fn: async fn(session_id, message_dict) — the broadcaster.
            snapshot_fn: Optional async fn(session_id, file_path, content) —
                         persists original file content before modification.
            interactive_capable: Whether the session channel supports
                                 interactive pauses (WebSocket UI).
                                 Non-interactive channels (Telegram, cron)
                                 auto-deny to prevent deadlocks.
        """
        self.session_id = session_id
        self._broadcast = broadcast_fn
        self.snapshot_fn = snapshot_fn
        self.interactive_capable = interactive_capable
        self._pending: dict[str, PendingInteraction] = {}
        self._captured_files: set[str] = set()  # paths snapshotted this session
        # Set by the engine: ``describe_agent(task_id)`` names the sub-agent
        # that asked (``{"agent_id", "task_id", "label"}`` or None), and
        # ``on_agent_interaction(task_id, pending)`` marks it waiting for an
        # answer. A question from the orchestrator has no agent.
        self.describe_agent: Callable[[str], dict | None] | None = None
        self.on_agent_interaction: Callable[[str, bool], None] | None = None
        # Set by the engine: ``on_plan_pending(interaction_id, tool_input)``
        # hears of each plan that waits for a decision (``plan_exit``), right
        # after its ``interaction`` event, and writes a summary of it in the
        # background. Called synchronously: it must not block the pause.
        self.on_plan_pending: Callable[[str, dict], None] | None = None
        # Set by the engine for sessions a person can answer in: posts a
        # GitHub-write approval where the person sees it outside the web UI
        # (Telegram). ``relay(interaction_id, payload)`` runs once the
        # ``interaction`` event went out and returns an async
        # ``finish(outcome)`` that reports "approved", "declined" or
        # "expired" back there, or None when it posted nothing.
        self.approval_relay: (
            Callable[[str, dict[str, Any]], Coroutine[Any, Any, Callable[[str], Coroutine[Any, Any, None]] | None]]
            | None
        ) = None
        # The turn that runs now (set by the engine): the person's message
        # that started it (None for an autonomous turn or a system message)
        # and the channel it came from. The GitHub write gate reads them.
        self.turn_message: str | None = None
        self.turn_source: str | None = None
        self._turn_started: float | None = None

    # -- the running turn ----------------------------------------------- #

    def begin_turn(self, message: str | None, source: str | None) -> None:
        """A turn starts. *message* is the person's own message, or None."""
        self.turn_message = message
        self.turn_source = source
        self._turn_started = time.monotonic()

    def end_turn(self) -> None:
        self.turn_message = None
        self.turn_source = None
        self._turn_started = None

    def turn_person_message(self, max_age: float = 4 * 3600) -> str | None:
        """The person's message of the running turn, while it is recent."""
        if self.turn_message is None or self._turn_started is None:
            return None
        if time.monotonic() - self._turn_started > max_age:
            return None
        return self.turn_message

    # -- snapshot bookkeeping ------------------------------------------- #

    def mark_snapshotted(self, file_path: str) -> bool:
        """Record *file_path* as snapshotted; True when newly recorded."""
        if file_path in self._captured_files:
            return False
        self._captured_files.add(file_path)
        return True

    # -- pause requests -------------------------------------------------- #

    async def request_interaction(
        self,
        tool_name: str,
        tool_input: dict[str, Any],
        timeout: float | None = None,
        *,
        agent_task_id: str | None = None,
    ) -> InteractionOutcome:
        """Pause for an interactive built-in (question / plan approval) or
        for Nerve's own form tool (``ask_form``, which calls this directly).

        ``agent_task_id`` is the runtime's id of the sub-agent that asked
        (a foreground agent); the ``interaction`` event then names it, and
        the agent shows as waiting for an answer until the pause ends.
        """
        if not self.interactive_capable:
            logger.info(
                "Session %s: auto-denying %s (non-interactive channel)",
                self.session_id, tool_name,
            )
            return InteractionOutcome(
                denied=True,
                message=f"{tool_name} is not available in this channel.",
            )
        agent = self._agent_ref(agent_task_id) if agent_task_id else None
        if agent_task_id:
            self._mark_agent_waiting(agent_task_id, True)
        try:
            return await self._pause(
                tool_name, tool_input, _interaction_type(tool_name),
                timeout=timeout, agent=agent,
            )
        finally:
            if agent_task_id:
                self._mark_agent_waiting(agent_task_id, False)

    def _agent_ref(self, task_id: str) -> dict:
        """``{"agent_id", "task_id", "label"}`` of the asking agent (its
        record's id when one is known)."""
        ref = None
        if self.describe_agent is not None:
            try:
                ref = self.describe_agent(task_id)
            except Exception:  # noqa: BLE001 — naming never breaks a pause
                logger.debug("describe_agent failed for %s", task_id, exc_info=True)
        if not ref:
            return {"agent_id": None, "task_id": task_id, "label": task_id}
        return {
            "agent_id": ref.get("agent_id"),
            "task_id": ref.get("task_id") or task_id,
            "label": ref.get("label") or task_id,
        }

    def _mark_agent_waiting(self, task_id: str, pending: bool) -> None:
        if self.on_agent_interaction is None:
            return
        try:
            self.on_agent_interaction(task_id, pending)
        except Exception:  # noqa: BLE001
            logger.debug("on_agent_interaction failed for %s", task_id, exc_info=True)

    def _plan_pending(self, interaction_id: str, tool_input: dict[str, Any]) -> None:
        if self.on_plan_pending is None:
            return
        try:
            self.on_plan_pending(interaction_id, tool_input)
        except Exception:  # noqa: BLE001 — a summary never breaks a pause
            logger.debug("on_plan_pending failed for %s", interaction_id[:8], exc_info=True)

    async def request_approval(
        self, kind: str, payload: dict[str, Any],
    ) -> InteractionOutcome:
        """Pause for a backend approval request (command / file change).

        ``kind`` must be one of :data:`APPROVAL_KINDS`; ``payload`` is the
        backend's request context (command, cwd, file changes, reason...)
        rendered by the UI's approval card.
        """
        if not self.interactive_capable:
            logger.info(
                "Session %s: auto-declining %s (non-interactive channel)",
                self.session_id, kind,
            )
            return InteractionOutcome(
                denied=True,
                message="Approval requests are not available in this channel.",
            )
        return await self._pause(kind, payload, kind)

    async def request_github_approval(
        self, payload: dict[str, Any],
    ) -> InteractionOutcome:
        """Pause a shell command that writes to GitHub until the person
        approves it (see nerve/agent/github_gate.py).

        Shown as a ``command_approval`` card in the web UI, and posted by
        :attr:`approval_relay` (Telegram) where the engine set one. A
        session with neither (cron, hooks) is declined at once.
        """
        if not self.interactive_capable and self.approval_relay is None:
            logger.info(
                "Session %s: GitHub write declined (no person to ask here)",
                self.session_id,
            )
            return InteractionOutcome(denied=True, message=UNREACHABLE_MESSAGE)
        return await self._pause(
            GITHUB_WRITE_TOOL, payload, "command_approval", relay=self.approval_relay,
        )

    async def _pause(
        self,
        tool_name: str,
        tool_input: dict[str, Any],
        interaction_type: str,
        timeout: float | None = None,
        agent: dict | None = None,
        relay: Callable[..., Coroutine[Any, Any, Any]] | None = None,
    ) -> InteractionOutcome:
        """Broadcast to the UI, wait for the user's response.

        ``agent`` names the sub-agent that asked (``None``: the
        orchestrator). ``relay`` also posts the pause outside the web UI
        (see :attr:`approval_relay`); on a channel without the web UI, a
        relay that posts nothing ends the pause at once, declined."""
        interaction_id = str(uuid4())
        pending = PendingInteraction(
            interaction_id=interaction_id,
            tool_name=tool_name,
            tool_input=tool_input,
            interaction_type=interaction_type,
        )
        self._pending[interaction_id] = pending

        # Broadcast to UI
        await self._broadcast(self.session_id, {
            "type": "interaction",
            "session_id": self.session_id,
            "interaction_id": interaction_id,
            "interaction_type": interaction_type,
            "tool_name": tool_name,
            "tool_input": tool_input,
            "agent": agent,
        })
        if interaction_type == "plan_exit":
            self._plan_pending(interaction_id, tool_input)
        # Tell every connected client this session is now waiting for input,
        # so the sidebar can show the "waiting" indicator (blue dot).
        await self._broadcast_awaiting()

        logger.info(
            "Session %s: waiting for user input on %s (interaction %s)",
            self.session_id, tool_name, interaction_id[:8],
        )

        finish: Callable[[str], Coroutine[Any, Any, None]] | None = None
        outcome_label = "expired"
        try:
            if relay is not None:
                try:
                    finish = await relay(interaction_id, tool_input)
                except Exception:  # noqa: BLE001 — the web card still stands
                    logger.warning(
                        "Session %s: approval relay failed for %s",
                        self.session_id, interaction_id[:8], exc_info=True,
                    )
                if finish is None and not self.interactive_capable:
                    outcome_label = "unreachable"
                    logger.info(
                        "Session %s: nobody can answer %s here; declined",
                        self.session_id, interaction_id[:8],
                    )
                    return InteractionOutcome(denied=True, message=UNREACHABLE_MESSAGE)
            try:
                wait_timeout = INTERACTION_TIMEOUT if timeout is None else max(0.1, timeout)
                await asyncio.wait_for(pending.event.wait(), timeout=wait_timeout)
            except asyncio.TimeoutError:
                logger.warning(
                    "Session %s: interaction %s timed out after %ds",
                    self.session_id, interaction_id[:8], wait_timeout,
                )
                return InteractionOutcome(
                    denied=True,
                    timed_out=True,
                    message=(
                        f"No response received after "
                        f"{_humanize_seconds(wait_timeout)} — timed out."
                    ),
                )
            except asyncio.CancelledError:
                outcome_label = "cancelled"
                logger.info(
                    "Session %s: interaction %s cancelled",
                    self.session_id, interaction_id[:8],
                )
                return InteractionOutcome(
                    denied=True, cancelled=True,
                    message="Session stopped by user.",
                )

            if pending.denied:
                outcome_label = (
                    "cancelled" if pending.deny_message == "Session stopped." else "declined"
                )
                logger.info(
                    "Session %s: %s denied by user", self.session_id, tool_name,
                )
                return InteractionOutcome(
                    denied=True,
                    message=pending.deny_message or "Declined by user.",
                )

            outcome_label = "approved"
            return InteractionOutcome(result=pending.result, answered_by=pending.answered_by)
        finally:
            if finish is not None:
                try:
                    await finish(outcome_label)
                except Exception:  # noqa: BLE001 — reporting back is best effort
                    logger.debug(
                        "approval relay finish failed for %s", interaction_id[:8],
                        exc_info=True,
                    )
            # Always drop the pending entry and refresh the waiting indicator,
            # regardless of how the wait resolved (answered, denied, timeout,
            # cancelled). has_pending then reflects any remaining interaction.
            self._pending.pop(interaction_id, None)
            await self._broadcast_awaiting()
            # Tell every client this interaction is settled so parallel clients
            # clear their pending poll/plan prompt (the answering client cleared
            # it locally). Buffered for reconnect replay on the session channel.
            # Best-effort: a broadcast failure must not break the interaction flow.
            try:
                await self._broadcast(self.session_id, {
                    "type": "interaction_resolved",
                    "session_id": self.session_id,
                    "interaction_id": interaction_id,
                })
            except Exception as e:  # pragma: no cover - defensive
                logger.debug(
                    "Failed to broadcast interaction_resolved for %s: %s",
                    self.session_id, e,
                )

    async def _broadcast_awaiting(self) -> None:
        """Broadcast this session's waiting-for-input state to all clients.

        Sent on the global channel so every connected client updates the
        sidebar indicator for this session, even when viewing another one.
        Best-effort: a broadcast failure must not break the interaction flow.
        """
        try:
            await self._broadcast("__global__", {
                "type": "session_awaiting_input",
                "session_id": self.session_id,
                "awaiting": self.has_pending,
            })
        except Exception as e:  # pragma: no cover - defensive
            logger.debug(
                "Failed to broadcast awaiting-input state for %s: %s",
                self.session_id, e,
            )

    def resolve(
        self,
        interaction_id: str,
        result: dict[str, Any] | None = None,
        answered_by: "Actor | None" = None,
    ) -> bool:
        """Resolve a pending interaction with the user's answer.

        ``answered_by`` is the actor of the connection that sent the answer.
        The outcome carries it, for a tool that acts in the name of that
        person (``library_offer_install``).

        Returns True if the interaction was found and resolved.
        """
        pending = self._pending.get(interaction_id)
        if not pending:
            logger.warning("No pending interaction %s", interaction_id[:8])
            return False

        pending.result = result
        pending.answered_by = answered_by
        pending.denied = False
        pending.event.set()
        return True

    def deny(self, interaction_id: str, message: str = "") -> bool:
        """Deny/reject a pending interaction.

        Returns True if the interaction was found and denied.
        """
        pending = self._pending.get(interaction_id)
        if not pending:
            logger.warning("No pending interaction %s to deny", interaction_id[:8])
            return False

        pending.denied = True
        pending.deny_message = message
        pending.event.set()
        return True

    def cancel_all(self) -> None:
        """Cancel all pending interactions (e.g., on session stop)."""
        for pending in self._pending.values():
            if not pending.event.is_set():
                pending.denied = True
                pending.deny_message = "Session stopped."
                pending.event.set()
        self._pending.clear()

    @property
    def has_pending(self) -> bool:
        return len(self._pending) > 0

    def pending(self) -> list[PendingInteraction]:
        """The interactions that wait for the person, oldest first."""
        return list(self._pending.values())

    def pending_interaction_types(self) -> list[str]:
        """The ``interaction_type`` of each interaction waiting for the
        person, oldest first: ``question`` (``AskUserQuestion``), ``form``
        (Nerve's ``ask_form``), ``library_install`` (Nerve's
        ``library_offer_install``), ``plan_exit`` (``ExitPlanMode``) or an
        approval kind. Empty when nothing waits."""
        return [pending.interaction_type for pending in list(self._pending.values())]


# ------------------------------------------------------------------ #
#  File snapshot helpers                                               #
# ------------------------------------------------------------------ #

def _read_file_safe(file_path: str) -> str | None:
    """Read file content for snapshotting. Returns None if file doesn't exist."""
    try:
        p = Path(file_path)
        if not p.is_file():
            return None
        if p.stat().st_size > _MAX_SNAPSHOT_SIZE:
            logger.debug("Skipping snapshot for %s: file too large", file_path)
            return None
        return p.read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return None
    except Exception as e:
        logger.warning("Failed to read file for snapshot %s: %s", file_path, e)
        return None


# ------------------------------------------------------------------ #
#  Global handler registry                                            #
# ------------------------------------------------------------------ #

_handlers: dict[str, InteractiveToolHandler] = {}


def register_handler(session_id: str, handler: InteractiveToolHandler) -> None:
    """Register a handler so the WebSocket server can route answers."""
    _handlers[session_id] = handler


def unregister_handler(session_id: str) -> None:
    """Remove a handler from the registry."""
    handler = _handlers.pop(session_id, None)
    if handler:
        handler.cancel_all()


def get_handler(session_id: str) -> InteractiveToolHandler | None:
    """Get the handler for a session."""
    return _handlers.get(session_id)


# The ``target_kind`` of the approval notification a GitHub write files
# (``NotificationService.propose_action``); its target id is the interaction.
GITHUB_WRITE_KIND = "github-write"
_GITHUB_WRITE_OPTIONS = [
    {"label": "Approve", "value": "approve"},
    {"label": "Decline", "value": "decline"},
]
# What a card says when the write was settled somewhere else.
_SETTLED_LINES = {
    "approved": "✅ Approved in another place",
    "declined": "❌ Declined in another place",
    "expired": "⏰ Expired unanswered",
    "cancelled": "🔕 Cancelled",
    "unreachable": "🔕 Cancelled",
}
# An approval waits this long (interactions time out after an hour too).
_GITHUB_WRITE_EXPIRY_HOURS = 1


def _github_write_text(payload: dict[str, Any]) -> tuple[str, str]:
    """The approval notification's title and Markdown body."""
    command = str((payload.get("item") or {}).get("command") or "")
    if len(command) > 2500:
        command = command[:2500] + "…"
    reason = str(payload.get("reason") or "")[:600]
    fence = "````" if "```" in command else "```"
    body = f"{fence}\n{command}\n{fence}" + (f"\n{reason}" if reason else "")
    return "🔐 GitHub write needs your OK", body


async def file_github_approval(
    service: Any, session_id: str, interaction_id: str, payload: dict[str, Any],
) -> Callable[[str], Coroutine[Any, Any, None]] | None:
    """File a GitHub write as an approval notification, for every channel.

    The answer comes back through the ``github-write`` dispatcher, which
    resolves the pending interaction. Returns the relay's ``finish``: it
    closes a card that is still pending once the interaction ended another
    way (the web card, expiry, a stop). Returns None when no channel
    outside the web UI took the card, so a session nobody watches in the
    web UI is declined at once rather than waiting an hour.
    """
    title, body = _github_write_text(payload)
    result = await service.propose_action(
        session_id, GITHUB_WRITE_KIND, interaction_id, title, body,
        options=_GITHUB_WRITE_OPTIONS, priority="high",
        expiry_hours=_GITHUB_WRITE_EXPIRY_HOURS,
    )
    notification_id = result["notification_id"]
    row = await service.db.get_notification(notification_id) or {}
    try:
        import json

        delivered = json.loads(row.get("channels_delivered") or "[]")
    except (TypeError, ValueError):
        delivered = []
    reached = [c for c in delivered if c != "web"]

    async def finish(outcome: str) -> None:
        current = await service.db.get_notification(notification_id)
        if current and current.get("status") == "pending":
            await service.handle_dismiss(
                notification_id, settled=outcome,
                settled_line=_SETTLED_LINES.get(outcome, _SETTLED_LINES["cancelled"]),
            )

    if not reached:
        await finish("unreachable")
        return None
    return finish


async def _dispatch_github_write(
    notification: dict[str, Any],
    target_id: str,
    decision: str,
    config: Any,
    *,
    actor: Any,
) -> Any:
    """An answer to a GitHub-write approval card, from any channel."""
    from nerve.notifications import handlers as notification_handlers

    approve = decision == "approve"
    session_id = answer_github_approval(target_id, approve)
    return notification_handlers.DispatchResult(
        ok=session_id is not None,
        audit_event={
            "event": "approval-acted",
            "notification_id": notification.get("id"),
            "target_kind": GITHUB_WRITE_KIND,
            "target_id": target_id,
            "decision": decision,
            "ok": session_id is not None,
            **({} if session_id else {"error": "no session waits on this approval"}),
        },
    )


def _register_github_write_dispatcher() -> None:
    from nerve.notifications import handlers as notification_handlers

    notification_handlers.register(GITHUB_WRITE_KIND, _dispatch_github_write)


_register_github_write_dispatcher()


def answer_github_approval(interaction_id: str, approve: bool) -> str | None:
    """Approve or decline a pending GitHub-write approval from outside the
    web UI (a Telegram button). Returns the session id, or None when no
    session waits on it (answered already, expired, or another kind)."""
    for session_id, handler in list(_handlers.items()):
        pending = handler._pending.get(interaction_id)
        if pending is None or pending.tool_name != GITHUB_WRITE_TOOL:
            continue
        if approve:
            handler.resolve(interaction_id, None)
        else:
            handler.deny(interaction_id, "Declined by user.")
        return session_id
    return None


def get_awaiting_ids() -> set[str]:
    """Return session IDs currently paused waiting for user input.

    Mirrors ``SessionManager.get_running_ids`` for the interactive layer:
    the REST sessions list uses it so a freshly-loaded UI shows the
    "waiting for input" indicator without relying on the live broadcast.
    """
    return {sid for sid, handler in _handlers.items() if handler.has_pending}


# The Nerve tool calls that wait on purpose (session_wait), by session.
_waiting_calls: dict[str, int] = {}


@contextlib.contextmanager
def waiting_tool_call(session_id: str) -> Iterator[None]:
    """Mark a Nerve tool call of *session_id* that waits on purpose, for its
    whole run: the runtime is silent meanwhile, and not hung (see
    :func:`defer_idle_timeout`). The call bounds its own wait."""
    _waiting_calls[session_id] = _waiting_calls.get(session_id, 0) + 1
    try:
        yield
    finally:
        left = _waiting_calls.get(session_id, 1) - 1
        if left > 0:
            _waiting_calls[session_id] = left
        else:
            _waiting_calls.pop(session_id, None)


def defer_idle_timeout(hub: Any, session_id: str, *, logged: bool) -> bool:
    """True when an idle timeout of *session_id*'s runtime is no hang.

    A runtime that asked the person something (a question, a plan decision,
    an approval) is silent until Nerve answers, and Nerve answers when the
    person does. So while *hub* (the session's handler, or ``None``) has an
    interaction pending, the caller keeps waiting instead of treating the
    runtime as hung. The wait stays bounded: the pause has its own timeout
    (:data:`INTERACTION_TIMEOUT`); when it ends the runtime gets its answer,
    speaks again, and the idle timeout applies as before. The same holds
    while a Nerve tool call of the session waits on purpose
    (:func:`waiting_tool_call`): the call ends its own wait.

    Logs the deferral unless *logged* (callers log once per silent stretch).
    """
    pending = hub is not None and hub.has_pending
    if not pending and not _waiting_calls.get(session_id):
        return False
    if not logged:
        logger.info(
            "idle timeout deferred for session %s: %s", session_id,
            f"waiting for the person ({', '.join(hub.pending_interaction_types())} pending)"
            if pending else "a tool call waits",
        )
    return True


def _interaction_type(tool_name: str) -> str:
    """Map tool name to a UI-friendly interaction type.

    ``EnterPlanMode`` never pauses (see :data:`INTERACTIVE_TOOLS`), so there
    is no interaction type for it. ``ask_form`` and ``library_offer_install``
    are Nerve tools, not CLI built-ins: their handlers pause through the hub
    themselves, and the permission adapters never see them as interactive."""
    return {
        "AskUserQuestion": "question",
        "ExitPlanMode": "plan_exit",
        "ask_form": "form",
        "library_offer_install": "library_install",
    }.get(tool_name, "unknown")


def _humanize_seconds(seconds: int) -> str:
    """Human-readable duration for timeout messages (e.g. '1 hour', '5 minutes')."""
    if seconds >= 3600 and seconds % 3600 == 0:
        hours = seconds // 3600
        return f"{hours} hour{'s' if hours != 1 else ''}"
    minutes = max(1, seconds // 60)
    return f"{minutes} minute{'s' if minutes != 1 else ''}"

"""Session manager — full lifecycle, persistence, and SDK client management.

Single source of truth for session state. All session mutations go through here.
Persists channel mappings, tracks SDK clients, handles fork/resume/archive.

Session lifecycle:
    created -> active -> idle -> archived
                      |-> stopped -> active (resume)
                      |-> error -> active (retry)
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import secrets
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any, Awaitable, Callable, Literal

from nerve.agent.context_window import METADATA_KEY as CONTEXT_WINDOW_METADATA_KEY
from nerve.agent.context_window import session_context_window
from nerve.agent.effort import METADATA_KEY as EFFORT_METADATA_KEY
from nerve.agent.effort import session_effort
from nerve.db import Database
from nerve.db.sessions import CAP_GROUPS
from nerve.identity import (
    CAUSE_FROM_ACTOR,
    UNATTRIBUTED,
    Actor,
    Attribution,
    CauseArg,
    attribution_for,
)
from nerve.session_origin import (
    DETAIL_FORK_OF,
    DETAIL_HOOK,
    TRIGGER_API,
    TRIGGER_CHAT,
    Origin,
    channel_origin,
    cron_origin,
)

logger = logging.getLogger(__name__)


def new_cron_run_id() -> str:
    """A unique run ID for a cron session ID ``cron:<job>:<run ID>``.

    The UTC start time (``YYYYmmdd-HHMMSS``) keeps the IDs in time order;
    eight random hex digits make two runs that start in the same second
    (for example two people who use "Run now") get two sessions, each with
    its own cause. ``nerve/db/usage.py`` matches this shape.
    """
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    return f"{stamp}-{secrets.token_hex(4)}"


# Cleanup defaults
DEFAULT_ARCHIVE_AFTER_DAYS = 30
DEFAULT_MAX_SESSIONS = 500
# Sources treated as interactive for the opt-in short idle auto-close. Cron and
# source-runner sessions are excluded so their context continuity is preserved.
INTERACTIVE_SOURCES = ["web", "telegram", "discord", "slack", "whatsapp"]


class SessionStatus(StrEnum):
    CREATED = "created"
    ACTIVE = "active"
    IDLE = "idle"
    STOPPED = "stopped"
    ARCHIVED = "archived"
    ERROR = "error"


# Why a session's runtime client went away (``remove_client``). The agent
# registry maps it to the end reason of the agents that ran on the client.
ClientGoneReason = Literal[
    "process_exit", "process_ended", "model_switch", "effort_switch",
    "context_window_switch", "force_stop", "archived", "deleted",
    "hung_runtime", "idle_reap", "gateway_restart",
]
# What ``interrupt_turn`` did.
InterruptOutcome = Literal["stopped", "not_running", "not_stopped", "killed"]

# The reason an archive refuses a session whose agents still run.
BUSY_AGENTS_REASON = "background agents running"
BUSY_RUNNING_REASON = "session is running"


class SessionBusyError(RuntimeError):
    """The session cannot be archived now: a turn of it runs or waits for a
    concurrency slot (``BUSY_RUNNING_REASON``), or background agents still
    run in it (``BUSY_AGENTS_REASON``, archiving would stop them; pass
    ``force=True`` to archive anyway)."""


class SessionNotFoundError(ValueError):
    """A switch names a session that does not exist. A ``ValueError``, which
    is what the switch raised before the error had a name."""


class SessionManager:
    """Manages agent sessions with full lifecycle tracking.

    Owns:
    - Session CRUD with explicit status transitions
    - Channel-to-session mapping (DB-persisted, survives restarts)
    - SDK client registry and health
    - Running task tracking and stop (interrupt + cancel)
    - Session fork and resume info
    - Automatic archival and cleanup
    - Orphan recovery on startup
    """

    # Called as ``on_client_removed(session_id, reason)`` when
    # ``remove_client`` actually removed a client (the engine wires the agent
    # registry's ``on_client_gone``: agents die with their runtime). Never
    # raises into the caller. Class-level defaults for ``__new__`` doubles.
    on_client_removed: Callable[[str, str], None] | None = None
    # ``has_live_agents(session_id)``: background agents still run in the
    # session (the archive guard). Wired to the agent registry.
    has_live_agents: Callable[[str], bool] | None = None
    # Awaited as ``on_archived(session_id)`` after an archive changed the
    # status (the engine wires the expiry of the session's questions).
    # Never raises into the caller.
    on_archived: Callable[[str], Awaitable[None]] | None = None
    # ``run_lock_held(session_id)``: something holds the session's run lock
    # (see :meth:`has_turn_work`). Wired to the engine's run locks.
    run_lock_held: Callable[[str], bool] | None = None
    # Called as ``listener(session_id, running)`` right after a session
    # starts or stops running a turn (see ``add_running_listener``).
    _running_listeners: tuple[Callable[[str, bool], None], ...] = ()

    def __init__(
        self,
        db: Database,
        sticky_period_minutes: int = 120,
        *,
        default_backend: str = "claude",
        cron_backend: str | None = None,
        backend_models: dict[str, str] | None = None,
        default_cwd: str | None = None,
    ):
        self.db = db
        self.sticky_period_minutes = sticky_period_minutes
        self.default_backend = default_backend
        self.cron_backend = cron_backend or default_backend
        self.backend_models = dict(backend_models or {})
        self.default_cwd = default_cwd
        # In-memory SDK client registry (rebuilt on demand from DB)
        self._clients: dict[str, Any] = {}
        self._client_locks: dict[str, asyncio.Lock] = {}
        # Idle tracking: session_id -> monotonic time of last run() completion
        self._last_activity: dict[str, float] = {}
        # Running task tracking
        self._running_tasks: dict[str, asyncio.Task] = {}
        # The task that runs the session's current orchestrator turn: a
        # framed autonomous drain (and, later, run() once it holds the run
        # lock). It is the Stop target; a registered task is the fallback.
        self._turn_tasks: dict[str, asyncio.Task] = {}
        self._running_sessions: set[str] = set()
        # Stop-requested flag: set when /stop arrives before the SDK client
        # is registered.  _run_inner() checks this after creating the client.
        self._stop_requested: set[str] = set()
        # Serialize status transitions
        self._transition_lock = asyncio.Lock()
        # Callback for memorizing session before close/archive/delete.
        # Set by AgentEngine after init to wire up memU bridge.
        self._on_memorize: Any | None = None
        # session_id -> one reason per archive or delete in progress
        # (see :meth:`closing`).
        self._closing: dict[str, list[str]] = {}
        # Called with the session id after an archive changed the status, in
        # the background (``AgentEngine.session_ending``: channels let go of
        # the session's topics).
        self._on_archived: Any | None = None

    # ------------------------------------------------------------------ #
    #  Lifecycle: Create / Get                                             #
    # ------------------------------------------------------------------ #

    async def get_or_create(
        self,
        session_id: str,
        title: str | None = None,
        source: str = "web",
        metadata: dict | None = None,
        backend: str | None = None,
        model: str | None = None,
        cwd: str | None = None,
        *,
        actor: Actor | None,
        cause: CauseArg = CAUSE_FROM_ACTOR,
        origin: Origin | None = None,
        parent_session_id: str | None = None,
    ) -> dict:
        """Get an existing session or create a new one.

        ``actor``, ``cause``, ``origin`` (the trigger and origin details,
        see :mod:`nerve.session_origin`) and ``parent_session_id`` (the
        session that it nests under in the sidebar) are only used when a row
        is actually created.
        An existing session keeps the creator and the cause it was stamped
        with, so re-resolving a session someone else started never
        re-attributes it. ``actor`` is required keyword-only, like the store
        method underneath it; ``cause`` defaults to the actor.
        """
        session = await self.db.get_session(session_id)
        if not session:
            session = await self._create_session(
                session_id, title=title, source=source, metadata=metadata,
                parent_session_id=parent_session_id,
                backend=backend, model=model, cwd=cwd, actor=actor, cause=cause,
                origin=origin,
            )
        return session

    async def _create_session(
        self,
        session_id: str,
        title: str | None = None,
        source: str = "web",
        metadata: dict | None = None,
        parent_session_id: str | None = None,
        forked_from_message: str | None = None,
        backend: str | None = None,
        model: str | None = None,
        cwd: str | None = None,
        *,
        actor: Actor | None,
        cause: CauseArg = CAUSE_FROM_ACTOR,
        origin: Origin | None = None,
        fork_source_native_id: str | None = None,
        fork_source_turn_id: str | None = None,
    ) -> dict:
        """Create a new session with status=created and log the event."""
        if backend is None:
            try:
                override = (metadata or {}).get("backend_override")
            except AttributeError:
                override = None
            backend = str(override or (
                self.cron_backend if source in ("cron", "hook")
                else self.default_backend
            )).strip().lower()
        if model is None:
            model = self.backend_models.get(backend)
        if cwd is None:
            cwd = self.default_cwd
        session = await self.db.create_session(
            session_id, title=title, source=source, metadata=metadata,
            status=SessionStatus.CREATED,
            parent_session_id=parent_session_id,
            forked_from_message=forked_from_message,
            backend=backend,
            model=model,
            cwd=cwd,
            actor=actor,
            cause=cause,
            # The event names the creator and the session's cause only when
            # this insert made the row.
            created_event=attribution_for(actor, cause),
            origin=origin,
            fork_source_native_id=fork_source_native_id,
            fork_source_turn_id=fork_source_turn_id,
        )
        logger.info(
            "Created session: %s (parent=%s)", session_id, parent_session_id,
        )
        return session

    # ------------------------------------------------------------------ #
    #  Lifecycle: Status transitions                                       #
    # ------------------------------------------------------------------ #

    async def transition(
        self, session_id: str, new_status: SessionStatus,
        details: dict | None = None,
        *, attribution: Attribution = UNATTRIBUTED,
        only_from: tuple[str, ...] | None = None,
    ) -> bool:
        """Atomically transition a session's status and log the event.

        ``attribution`` is for a transition that a principal asks for (a
        resume). A transition that records the state of the runtime keeps it
        unattributed. A session that has ``new_status`` already stays as it
        is and records nothing, so of two callers that make the same
        transition at the same time only one is recorded. With
        ``only_from``, a session in another status also stays as it is.
        Returns ``True`` when the status changed.
        """
        async with self._transition_lock:
            return await self.db.change_session_status(
                session_id, new_status.value,
                event_type=new_status.value, details=details,
                attribution=attribution, only_from=only_from,
            )

    # The ``mark_*`` methods record the state of the runtime. They write
    # nothing to an archived or missing session: only unarchive takes a
    # session out of ``archived``. Each returns ``True`` when it wrote.

    async def mark_active(
        self,
        session_id: str,
        sdk_session_id: str | None = None,
        connected_at: str | None = None,
    ) -> bool:
        """Mark session as active with an SDK client.

        ``connected_at`` is the (stable) time the SDK client connected; callers
        pass the original value when resuming an existing client so it is
        preserved across turns. ``last_activity_at`` must instead always advance
        to the real current time, because it drives channel stickiness
        (see :meth:`_is_within_sticky_period`). Pinning it to ``connected_at``
        froze it at session start, so any session older than
        ``sticky_period_minutes`` was wrongly rotated onto a fresh session on
        the next inbound message even when a turn had just completed.
        """
        now = datetime.now(timezone.utc).isoformat()
        fields: dict[str, Any] = {
            "status": SessionStatus.ACTIVE.value,
            "connected_at": connected_at or now,
            "last_activity_at": now,
        }
        if sdk_session_id is not None:
            fields["sdk_session_id"] = sdk_session_id
        if not await self.db.update_unarchived_session_fields(session_id, fields):
            return False
        await self.db.log_session_event(session_id, "started", {
            "sdk_session_id": sdk_session_id,
        })
        return True

    async def mark_idle(
        self, session_id: str, preserve_sdk_id: bool = True,
    ) -> bool:
        """Mark session as idle (client disconnected but potentially resumable)."""
        fields: dict[str, Any] = {"status": SessionStatus.IDLE.value}
        if not preserve_sdk_id:
            fields["sdk_session_id"] = None
            fields["connected_at"] = None
        if not await self.db.update_unarchived_session_fields(session_id, fields):
            return False
        await self.db.log_session_event(session_id, "idle", {
            "resumable": preserve_sdk_id,
        })
        return True

    async def mark_stopped(self, session_id: str) -> bool:
        """Mark session as user-stopped."""
        if not await self.db.update_unarchived_session_fields(
            session_id, {"status": SessionStatus.STOPPED.value},
        ):
            return False
        await self.db.log_session_event(session_id, "stopped", {})
        return True

    async def mark_error(self, session_id: str, error_msg: str) -> bool:
        """Mark session as errored (SDK crashed)."""
        if not await self.db.update_unarchived_session_fields(session_id, {
            "status": SessionStatus.ERROR.value,
            "sdk_session_id": None,
            "connected_at": None,
        }):
            return False
        await self.db.log_session_event(session_id, "error", {
            "error": error_msg[:500],
        })
        return True

    # ------------------------------------------------------------------ #
    #  Channel mapping (DB-persisted)                                      #
    # ------------------------------------------------------------------ #

    async def get_last_session(
        self, channel_key: str,
    ) -> str | None:
        """Get the last used session for a channel without auto-creating.

        Returns the channel's mapped session regardless of sticky period,
        or None if no mapping exists or the mapped session was archived/deleted.
        """
        row = await self.db.get_channel_session(channel_key)
        if row:
            session = await self.db.get_session(row["session_id"])
            if session and session.get("status") != SessionStatus.ARCHIVED.value:
                return row["session_id"]
        return None

    async def get_active_session(
        self, channel_key: str, source: str = "web", *, actor: Actor | None,
        conversation_title: str = "",
    ) -> str:
        """Get or create the active session for a channel.

        Reuses the channel's mapped session when it is currently active
        (a turn is in flight) or when its last activity falls within the
        sticky period. Otherwise creates a fresh session and remaps.

        ``actor`` is stamped on the fresh session only — the person whose
        message rolled the channel over to a new conversation. A reused
        session keeps whoever started it.

        The fresh session's origin comes from ``source`` and ``channel_key``,
        with ``conversation_title`` as the conversation's display name (see
        :func:`nerve.session_origin.channel_origin`).
        """
        row = await self.db.get_channel_session(channel_key)
        if row:
            session = await self.db.get_session(row["session_id"])
            if session and self._is_within_sticky_period(session):
                return row["session_id"]

        # Create a fresh session
        session_id = self._generate_session_id()
        await self._create_session(
            session_id, source=source, actor=actor,
            origin=channel_origin(source, channel_key, conversation_title),
        )
        await self.db.set_channel_session(channel_key, session_id)
        return session_id

    def _is_within_sticky_period(self, session: dict) -> bool:
        """Check whether a session is still the channel's owner.

        Active sessions are always sticky regardless of the timestamp.
        A turn that hangs never reaches mark_active() at engine.run's
        end, so last_activity_at freezes at turn-start; without this
        carve-out, a hang lasting longer than sticky_period_minutes
        would orphan the session and route the user's follow-up
        message into a fresh, empty one. The engine's idle-message
        timeout in receive_response (cli_idle_timeout_seconds) bounds
        how long a truly hung session can hold the channel before it
        flips to idle/error and the next message can mint a fresh
        session.

        Idle sessions fall back to the time-based check so channels
        that have been quiet for longer than sticky_period_minutes
        roll over to a new session as before.

        An archived session is never sticky: the next message of the
        channel starts a new session.
        """
        status = session.get("status")
        if status == SessionStatus.ARCHIVED.value:
            return False
        if status == SessionStatus.ACTIVE.value:
            return True
        ts = session.get("last_activity_at") or session.get("updated_at")
        if not ts:
            return False
        try:
            normalized = ts if "T" in ts else ts.replace(" ", "T") + "Z"
            if not normalized.endswith(("Z", "+00:00")):
                normalized += "+00:00"
            last = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
            cutoff = datetime.now(timezone.utc) - timedelta(
                minutes=self.sticky_period_minutes,
            )
            return last >= cutoff
        except (ValueError, TypeError):
            return False

    @staticmethod
    def _generate_session_id() -> str:
        """Generate a short unique session ID."""
        return str(uuid.uuid4())[:8]

    async def set_active_session(
        self, channel_key: str, session_id: str,
    ) -> None:
        """Switch the active session for a channel (persisted to DB)."""
        session = await self.db.get_session(session_id)
        if not session:
            raise SessionNotFoundError(f"Session not found: {session_id}")
        await self.db.set_channel_session(channel_key, session_id)
        # An explicit switch is a deliberate choice: the next inbound message must
        # route to this session regardless of how long it has been idle. Mark it
        # freshly active so get_active_session's sticky-period check honours the
        # switch instead of minting a new session. Only last_activity_at moves —
        # updated_at means "last message activity", so merely opening a chat
        # never reorders the session list.
        await self.db.update_session_fields(
            session_id,
            {"last_activity_at": datetime.now(timezone.utc).isoformat()},
        )
        logger.info("Channel %s -> session %s", channel_key, session_id)

    # ------------------------------------------------------------------ #
    #  SDK client management                                               #
    # ------------------------------------------------------------------ #

    def get_client(self, session_id: str) -> Any | None:
        """Get the SDK client for a session (or None)."""
        return self._clients.get(session_id)

    def set_client(self, session_id: str, client: Any) -> None:
        """Register an SDK client for a session."""
        self._clients[session_id] = client

    def remove_client(
        self, session_id: str, *, reason: str = "process_ended",
    ) -> Any | None:
        """Remove and return the SDK client for a session.

        Every runtime teardown passes through here, so this is where the
        agents that ran on the client are reconciled: when a client was
        actually removed, ``on_client_removed(session_id, reason)`` runs (the
        agent registry marks the session's live agents interrupted with the
        reason's end reason). Its failures are logged, never raised.
        """
        self._client_locks.pop(session_id, None)
        self._last_activity.pop(session_id, None)
        client = self._clients.pop(session_id, None)
        if client is not None:
            self._notify_client_removed(session_id, reason)
        return client

    def _notify_client_removed(self, session_id: str, reason: str) -> None:
        hook = self.on_client_removed
        if hook is None:
            return
        try:
            hook(session_id, reason)
        except Exception:  # noqa: BLE001 — a teardown hook never breaks teardown
            logger.exception(
                "client-removed hook failed for %s (%s)", session_id, reason,
            )

    def _agents_live(self, session_id: str) -> bool:
        check = self.has_live_agents
        if check is None:
            return False
        try:
            return bool(check(session_id))
        except Exception:  # noqa: BLE001
            logger.exception("live-agents check failed for %s", session_id)
            return False

    def get_lock(self, session_id: str) -> asyncio.Lock:
        """Get or create a per-session lock for client creation."""
        if session_id not in self._client_locks:
            self._client_locks[session_id] = asyncio.Lock()
        return self._client_locks[session_id]

    def touch(self, session_id: str) -> None:
        """Update last activity timestamp for idle tracking."""
        self._last_activity[session_id] = asyncio.get_event_loop().time()

    def get_idle_client_ids(self, timeout_seconds: float) -> list[str]:
        """Return session IDs with a live client idle beyond *timeout_seconds*.

        Skips sessions that are currently running an agent turn.
        """
        now = asyncio.get_event_loop().time()
        idle = []
        for sid in list(self._clients):
            if sid in self._running_sessions:
                continue  # currently executing, not idle
            last = self._last_activity.get(sid)
            if last is None or (now - last) > timeout_seconds:
                idle.append(sid)
        return idle

    # ------------------------------------------------------------------ #
    #  Running task management                                             #
    # ------------------------------------------------------------------ #

    def register_task(self, session_id: str, task: asyncio.Task) -> None:
        """Register a running asyncio.Task for a session (enables stop).

        Does NOT mark the session as running — that's done by mark_running()
        inside engine.run() to avoid a race between create_task() scheduling
        and the task's actual execution.

        If a task is already registered for ``session_id`` and is still
        live, log a warning and replace it.  The replaced task isn't
        cancelled (callers may rely on it finishing), but it loses the
        ability to be stopped via ``/stop``.  The done-callback below is
        identity-checked so the *old* task finishing later doesn't pop the
        new entry from under us.
        """
        existing = self._running_tasks.get(session_id)
        if existing is not None and not existing.done():
            logger.warning(
                "register_task: replacing live task for session %s "
                "(possible concurrent run)", session_id,
            )
        self._running_tasks[session_id] = task

        def _on_done(t: asyncio.Task) -> None:
            # Only pop if *this* task is still the registered one — a later
            # register_task call may have replaced us, and clobbering its
            # entry would leak the new task out of the stop registry.
            if self._running_tasks.get(session_id) is t:
                self._running_tasks.pop(session_id, None)
        task.add_done_callback(_on_done)

    def mark_running(self, session_id: str) -> None:
        """Mark a session as currently running."""
        if session_id in self._running_sessions:
            return
        self._running_sessions.add(session_id)
        self._notify_running(session_id, True)

    def mark_not_running(self, session_id: str) -> None:
        """Mark a session as no longer running."""
        if session_id not in self._running_sessions:
            return
        self._running_sessions.discard(session_id)
        self._notify_running(session_id, False)

    def is_running(self, session_id: str) -> bool:
        """Check if a session has a running agent task."""
        return session_id in self._running_sessions

    def running_count(self) -> int:
        """How many sessions are running a turn now."""
        return len(self._running_sessions)

    def add_running_listener(self, listener: Callable[[str, bool], None]) -> None:
        """Call ``listener(session_id, running)`` whenever a session starts or
        stops running a turn.

        The listener runs synchronously inside the turn's framing, so it must
        only hand off (set a flag, wake a task). An exception it raises is
        logged and never reaches the turn.
        """
        if listener not in self._running_listeners:
            self._running_listeners = (*self._running_listeners, listener)

    def remove_running_listener(self, listener: Callable[[str, bool], None]) -> None:
        """Stop calling a listener added with :meth:`add_running_listener`."""
        self._running_listeners = tuple(
            item for item in self._running_listeners if item != listener
        )

    def _notify_running(self, session_id: str, running: bool) -> None:
        for listener in self._running_listeners:
            try:
                listener(session_id, running)
            except Exception:  # a listener never breaks a turn
                logger.exception(
                    "running listener failed for %s (running=%s)", session_id, running,
                )

    def set_turn_task(self, session_id: str, task: asyncio.Task | None) -> None:
        """Record the task that runs the session's current turn.

        ``None`` clears it. Only a turn sets it: ``run()`` once it holds the
        run lock, and an autonomous drain once it framed a real main-chain
        turn (never one that only ingests sub-agent traffic), so Stop reaches
        the turn rather than a queued message.
        """
        if task is None:
            self._turn_tasks.pop(session_id, None)
        else:
            self._turn_tasks[session_id] = task

    def clear_turn_task(self, session_id: str, task: asyncio.Task | None) -> None:
        """Clear the turn task if it is still ``task`` (identity-checked, so a
        later turn's registration survives an earlier one finishing)."""
        if self._turn_tasks.get(session_id) is task:
            self._turn_tasks.pop(session_id, None)

    def turn_task(self, session_id: str) -> asyncio.Task | None:
        """The live turn task of the session, or ``None`` (missing or done)."""
        task = self._turn_tasks.get(session_id)
        if task is None or task.done():
            return None
        return task

    def has_running_work(self, session_id: str) -> bool:
        """True while a turn of the session runs or its registered task lives."""
        task = self._running_tasks.get(session_id)
        return (
            self.is_running(session_id)
            or self.turn_task(session_id) is not None
            or (task is not None and not task.done())
        )

    def has_turn_work(self, session_id: str) -> bool:
        """:meth:`has_running_work`, or something holds the session's run
        lock (a queued message, an autonomous turn, an idle drain). Archive
        and delete refuse a session with turn work."""
        return self.has_running_work(session_id) or bool(
            self.run_lock_held and self.run_lock_held(session_id)
        )

    def get_running_ids(self) -> set[str]:
        """Return the set of currently running session IDs."""
        return set(self._running_sessions)

    def request_stop(self, session_id: str) -> None:
        """Set a deferred stop flag (checked by _run_inner after client init)."""
        self._stop_requested.add(session_id)

    def pop_stop_request(self, session_id: str) -> bool:
        """Return True and clear if a stop was requested for *session_id*."""
        try:
            self._stop_requested.remove(session_id)
            return True
        except KeyError:
            return False

    async def interrupt_turn(
        self, session_id: str, *, allow_hard_cancel: bool, lock_held: bool,
        wait_s: float = 5.0,
    ) -> InterruptOutcome:
        """Stop the session's current turn, and only the turn.

        * With no turn task, no interrupt is sent (without the CLI's per-task
          stop affordance an interrupt would end every background agent): a
          legacy-registered task that has not reached the run lock yet
          (``lock_held`` False: a workflow or plan task before its run, never
          a run queued behind the lock) is cancelled; a session that is
          running but has no turn task yet gets the deferred-stop flag;
          otherwise ``"not_running"``.
        * With a turn task, the client is interrupted and the task gets
          ``wait_s`` seconds to end (``"stopped"``). When it does not end (or
          there was nothing to interrupt), ``allow_hard_cancel`` cancels it
          (``"killed"``; its cancel path discards the client), otherwise
          ``"not_stopped"`` (the caller offers a force stop). The interrupt
          itself counts against ``wait_s``: a wedged runtime that never
          answers it (the SDK would wait a minute) gets the same answer in
          time.
        """
        task = self.turn_task(session_id)
        if task is None:
            legacy = self._running_tasks.get(session_id)
            if legacy is not None and not legacy.done() and not lock_held:
                legacy.cancel()
                logger.info("Cancelled the pre-lock task of session %s", session_id)
                return "stopped"
            if self.is_running(session_id):
                self.request_stop(session_id)
                logger.info("Deferred stop requested for session %s", session_id)
                return "stopped"
            return "not_running"

        client = self._clients.get(session_id)
        interrupted = False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_s
        if client is not None:
            try:
                await asyncio.wait_for(client.interrupt(), timeout=wait_s)
                interrupted = True
                logger.info("Interrupted the turn of session %s", session_id)
            except asyncio.TimeoutError:
                logger.warning(
                    "Interrupt of session %s got no answer in %.0fs", session_id, wait_s,
                )
            except Exception as e:  # noqa: BLE001
                logger.warning("Interrupt failed for %s: %s", session_id, e)
        if interrupted:
            # When the interrupt works the runtime ends the turn, its task
            # exits through the normal path and the client stays alive.
            done, _ = await asyncio.wait(
                {task}, timeout=max(0.0, deadline - loop.time()),
            )
            if done:
                logger.info("Session %s stopped gracefully via interrupt", session_id)
                return "stopped"
        if allow_hard_cancel:
            # The CancelledError path of the turn discards the client: its
            # state is inconsistent after a cancel mid-turn.
            task.cancel()
            logger.info("Cancelled the turn of session %s (interrupt did not end it)", session_id)
            return "killed"
        logger.info(
            "Turn of session %s did not stop after %.0fs; not cancelling it "
            "(background agents would die with the runtime)", session_id, wait_s,
        )
        return "not_stopped"

    async def stop_session(self, session_id: str) -> bool:
        """Stop the current turn of a running session (compatibility wrapper:
        interrupt, then hard-cancel when the interrupt does not end it).
        The engine's ``stop_turn`` is the Stop of the product; it keeps
        background agents alive."""
        outcome = await self.interrupt_turn(
            session_id, allow_hard_cancel=True, lock_held=False,
        )
        return outcome in ("stopped", "killed")

    # ------------------------------------------------------------------ #
    #  Fork & resume                                                       #
    # ------------------------------------------------------------------ #

    async def fork_session(
        self,
        source_session_id: str,
        at_message_id: str | None = None,
        title: str | None = None,
        source: str | None = None,
        *,
        actor: Actor | None,
    ) -> dict:
        """Create a forked session from an existing one.

        The fork is a new session that branches the source's *native*
        conversation (Claude ``--fork-session``, Codex ``thread/fork``) on
        its first turn — optionally truncated at a specific message point.
        The source's messages up to that point are copied into the fork so
        the new chat displays exactly the history the agent remembers.

        The fork row stores the source's native id and the fork turn
        (``fork_source_native_id``, ``fork_source_turn_id``). The engine
        forks from them, whatever happens to the source or to the fork's
        status, until the fork's first completed turn.

        Raises ``ValueError`` when the source doesn't exist, has no native
        conversation yet, or ``at_message_id`` can't be mapped to a native
        turn (pre-mapping history — see ``get_native_turn_at_message``).

        Args:
            source: Override the source field (default: inherit from parent).
            actor: Who asked for the fork — stamped on the new session. The
                copied messages keep their own senders (see
                ``copy_messages_to_session``), so forking someone else's chat
                never rewrites who said what in it.
        """
        parent = await self.db.get_session(source_session_id)
        if not parent:
            raise ValueError(f"Source session not found: {source_session_id}")
        if not parent.get("sdk_session_id"):
            raise ValueError(
                "Nothing to fork yet — this chat has no agent conversation."
            )

        # Resolve the fork point up front so a bad anchor fails the API
        # call, not the fork's first message. The same turn bounds the
        # copied messages and the native fork. A fork of the whole chat
        # branches at the source's last completed turn, so turns that the
        # source completes later are in neither. With no turn mapping (history
        # from before per-turn recording) it takes the whole conversation.
        fork_turn_id: str | None = None
        if at_message_id is not None:
            fork_turn_id = await self.db.get_native_turn_at_message(
                source_session_id, at_message_id,
            )
            if not fork_turn_id:
                raise ValueError(
                    "Cannot fork at that message: it has no native turn "
                    "mapping (recorded per turn since this feature shipped). "
                    "Fork the whole chat instead."
                )
        else:
            fork_turn_id = await self.db.get_last_native_turn(source_session_id)

        fork_id = f"fork-{str(uuid.uuid4())[:8]}"
        fork_title = title or f"Fork of {parent.get('title', source_session_id)}"
        # The fork runs like its source: same backend, model, cwd, effort and
        # context window.
        inherited = {
            EFFORT_METADATA_KEY: session_effort(parent),
            CONTEXT_WINDOW_METADATA_KEY: session_context_window(parent),
        }

        session = await self._create_session(
            fork_id,
            title=fork_title,
            # A fork of a session that another session started is a
            # person's chat, without the limits of a spawned session.
            source=source or (
                "web" if parent.get("source") == "agent" else parent.get("source", "web")
            ),
            metadata={k: v for k, v in inherited.items() if v} or None,
            parent_session_id=source_session_id,
            forked_from_message=at_message_id,
            backend=parent.get("backend") or "claude",
            model=parent.get("model"),
            cwd=parent.get("cwd"),
            actor=actor,
            # A person forks a chat in the web UI, whatever started the parent.
            origin=Origin(TRIGGER_CHAT, {DETAIL_FORK_OF: source_session_id}),
            fork_source_native_id=parent["sdk_session_id"],
            fork_source_turn_id=fork_turn_id,
        )
        session["title_source"] = "manual" if title else "fork"
        await self.db.update_session_fields(
            fork_id, {"title_source": session["title_source"]},
        )
        copied = await self.db.copy_messages_to_session(
            source_session_id, fork_id, up_to_native_turn_id=fork_turn_id,
        )
        session["message_count"] = copied
        logger.info(
            "Forked session %s from %s (%d messages copied%s)",
            fork_id, source_session_id, copied,
            f", at turn {fork_turn_id[:12]}" if fork_turn_id else "",
        )
        return session

    async def get_resume_info(self, session_id: str) -> dict | None:
        """Get SDK session ID and related info for resuming a session."""
        session = await self.db.get_session(session_id)
        if not session:
            return None
        return {
            "sdk_session_id": session.get("sdk_session_id"),
            "connected_at": session.get("connected_at"),
            "status": session.get("status"),
            "parent_session_id": session.get("parent_session_id"),
        }

    # ------------------------------------------------------------------ #
    #  Cron / Hook sessions                                                #
    # ------------------------------------------------------------------ #

    async def create_cron_session(
        self, job_id: str, run_id: str | None = None, *, actor: Actor | None,
        cause: CauseArg = CAUSE_FROM_ACTOR, backend: str | None = None,
    ) -> dict:
        """Create an isolated session for a single cron run.

        When run_id is provided, each run gets its own session to prevent
        unbounded message accumulation.

        ``backend`` is the backend the job names; ``None`` is the cron
        backend of the config.

        ``actor`` is the agent's system principal in production because a
        scheduled run is the instance's own work, regardless of who wrote the
        schedule. ``cause`` is the session's cause: by default the actor; the
        person for a run that a person started.
        """
        if run_id:
            session_id = f"cron:{job_id}:{run_id}"
        else:
            session_id = f"cron:{job_id}"
        return await self.get_or_create(
            session_id, title=f"Cron: {job_id}", source="cron", actor=actor,
            cause=cause, origin=cron_origin(job_id), backend=backend,
        )

    async def create_hook_session(
        self, hook_name: str, hook_id: str, *, actor: Actor | None,
    ) -> dict:
        """Create an isolated session for a webhook."""
        session_id = f"hook:{hook_name}:{hook_id}"
        return await self.get_or_create(
            session_id, title=f"Hook: {hook_name}", source="hook", actor=actor,
            origin=Origin(TRIGGER_API, {DETAIL_HOOK: hook_name}),
        )

    # ------------------------------------------------------------------ #
    #  Messages (delegate to DB)                                           #
    # ------------------------------------------------------------------ #

    async def add_messages(self, session_id: str, rows: list[dict]) -> list[int]:
        """Add several messages in one transaction: all of them or none (see
        :meth:`nerve.db.messages.MessageStore.add_messages`)."""
        return await self.db.add_messages(session_id, rows)

    async def add_message(
        self,
        session_id: str,
        role: str,
        content: str,
        channel: str | None = None,
        thinking: str | None = None,
        blocks: list | None = None,
        native_turn_id: str | None = None,
        bump_updated_at: bool = True,
        *,
        actor: Actor | None,
        created_at: str | None = None,
    ) -> int:
        """Add a message to a session's history.

        ``created_at``: the row's time in the database's own format
        (``YYYY-MM-DD HH:MM:SS``, UTC; rows sort by it). Default: now.

        ``actor`` is the principal whose input this row records, or ``None``
        for assistant and tool output. See
        :meth:`nerve.db.messages.MessageStore.add_message`.

        ``bump_updated_at=False`` records the message without moving the
        session's place in the sidebar — see
        :meth:`nerve.db.messages.MessageStore.add_message`.
        """
        return await self.db.add_message(
            session_id, role, content, channel=channel,
            thinking=thinking, blocks=blocks,
            native_turn_id=native_turn_id,
            created_at=created_at,
            bump_updated_at=bump_updated_at,
            actor=actor,
        )

    async def get_conversation_history(
        self, session_id: str, limit: int = 100,
    ) -> list[dict]:
        """Get the conversation history for a session."""
        return await self.db.get_messages(session_id, limit=limit)

    # ------------------------------------------------------------------ #
    #  Listing                                                             #
    # ------------------------------------------------------------------ #

    async def list_sessions(
        self, limit: int = 50, include_archived: bool = False,
    ) -> list[dict]:
        """List sessions, most recently updated first.

        Starred sessions are always included; ``limit`` only bounds the
        non-starred ones.
        """
        return await self.db.list_sessions(
            limit=limit, include_archived=include_archived,
        )

    async def list_interactive_sessions(
        self,
        limit: int,
        offset: int = 0,
        sources: tuple[str, ...] = ("telegram", "web"),
        current_id: str | None = None,
    ) -> list[dict]:
        """Paginated switchable sessions (current → starred → recent) for the
        channel /sessions keyboards. See
        :meth:`nerve.db.sessions.SessionStore.list_interactive_sessions`.
        """
        return await self.db.list_interactive_sessions(
            limit=limit, offset=offset, sources=sources, current_id=current_id,
        )

    async def set_starred(
        self, session_id: str, starred: bool, *,
        attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Star or unstar a session.

        Starred sessions are exempt from every auto-archival path (the idle
        cutoff, the age backstop, and the overflow eviction), so they stay
        resumable until explicitly unstarred or deleted. Returns the new
        starred state; raises ``ValueError`` if the session does not exist.
        A change records a ``starred`` or ``unstarred`` event with
        ``attribution``.
        """
        session = await self.db.get_session(session_id)
        if not session:
            raise ValueError(f"Session {session_id} not found")
        await self.db.change_session_fields(
            session_id, {"starred": 1 if starred else 0},
            attribution=attribution,
        )
        return starred

    async def toggle_starred(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Flip a session's starred flag.

        Returns the new starred state; raises ``ValueError`` if the session
        does not exist. The change records an event, as :meth:`set_starred`.
        """
        session = await self.db.get_session(session_id)
        if not session:
            raise ValueError(f"Session {session_id} not found")
        new_starred = not session.get("starred")
        await self.db.change_session_fields(
            session_id, {"starred": 1 if new_starred else 0},
            attribution=attribution,
        )
        return new_starred

    # ------------------------------------------------------------------ #
    #  Archive & cleanup                                                   #
    # ------------------------------------------------------------------ #

    async def archive_session(
        self, session_id: str, *,
        attribution: Attribution = UNATTRIBUTED,
        details: dict | None = None,
        force: bool = False,
    ) -> bool:
        """Archive a session: memorize, disconnect client, update status.

        The ``archived`` event takes ``attribution`` and ``details``. A
        session that is archived already stays as it is and records nothing;
        of two archives at the same time, only the one that changes the
        status is recorded. Returns ``True`` when this call archived the
        session; raises ``ValueError`` if the session does not exist.

        Archiving ends the session's runtime, and with it every background
        agent still running in it. Unless ``force``, a session with live
        agents is refused with :class:`SessionBusyError`; with ``force`` its
        agents end as interrupted (``archived``).

        A session with turn work is refused with :class:`SessionBusyError`,
        also with ``force``: a turn that runs or waits for a concurrency
        slot, or any holder of the session's run lock (a queued message, an
        autonomous turn, an idle drain). The session is then marked as
        closing until its status is written (:meth:`closing`).

        After the archive, the session's pending wakeups are deleted and
        ``on_archived`` runs (it expires the session's pending questions).
        """
        session = await self.db.get_session(session_id)
        if not session:
            raise ValueError(f"Session {session_id} not found")
        if session.get("status") == SessionStatus.ARCHIVED.value:
            return False
        if self.has_turn_work(session_id):
            raise SessionBusyError(BUSY_RUNNING_REASON)
        if not force and self._agents_live(session_id):
            raise SessionBusyError(BUSY_AGENTS_REASON)
        with self.closing(session_id, "archived"):
            archived = await self._archive_marked(
                session_id, attribution=attribution, details=details,
            )
        if archived:
            logger.info("Archived session %s", session_id)
            await self._close_archived_work(session_id)
        return archived

    async def _archive_marked(
        self, session_id: str, *, attribution: Attribution, details: dict | None,
    ) -> bool:
        """The work of :meth:`archive_session` while the session is marked:
        memorize, disconnect the client, write the status."""
        # Memorize in the background: memU indexing can take ~90s; awaiting it
        # here would hang the archive (and, in a cascade, the whole request on the root).
        if self._on_memorize:
            async def _memorize_bg(sid: str = session_id) -> None:
                try:
                    await self._on_memorize(sid)
                except Exception as e:
                    logger.warning("Background memorize for %s failed: %s", sid, e)
            asyncio.create_task(_memorize_bg())

        client = self.remove_client(session_id, reason="archived")
        if client is None and self._agents_live(session_id):
            # Records still live without a runtime: nothing runs them any
            # more, so settle them with the archive.
            self._notify_client_removed(session_id, "archived")
        if client:
            try:
                await client.disconnect()
            except Exception:
                pass
        now = datetime.now(timezone.utc).isoformat()
        return await self.db.change_session_status(
            session_id, SessionStatus.ARCHIVED.value,
            fields={
                "archived_at": now,
                "connected_at": None,
                "sdk_session_id": None,
            },
            event_type="archived", details=details, attribution=attribution,
        )

    @contextlib.contextmanager
    def closing(self, session_id: str, reason: str) -> Iterator[None]:
        """Mark the session as closing (``archived`` or ``deleted``) for the
        duration of the block (see :meth:`closing_reason`).

        The caller checks :meth:`has_turn_work` and enters the block with no
        await in between. A run checks the mark right after it holds the run
        lock, also with no await in between. So a run either makes the
        caller's check fail, or is refused.
        """
        self._closing.setdefault(session_id, []).append(reason)
        try:
            yield
        finally:
            marks = self._closing[session_id]
            marks.remove(reason)
            if not marks:
                del self._closing[session_id]

    def closing_reason(self, session_id: str) -> str | None:
        """``deleted`` or ``archived`` while :meth:`closing` marks the
        session (``deleted`` wins), else ``None``."""
        marks = self._closing.get(session_id)
        if not marks:
            return None
        return "deleted" if "deleted" in marks else "archived"

    async def _close_archived_work(self, session_id: str) -> None:
        """End the work that targets a session that was just archived: its
        pending wakeups (deleted) and, through ``on_archived``, its pending
        questions. Best effort: a failure is logged, the archive stands."""
        try:
            cancelled = await self.db.cancel_wakeups_for_session(session_id)
            if cancelled:
                logger.info(
                    "Archive of %s: deleted %d pending wakeup(s)",
                    session_id, cancelled,
                )
        except Exception as e:
            logger.warning("Archive of %s: wakeup cancel failed: %s", session_id, e)
        if self.on_archived is not None:
            try:
                await self.on_archived(session_id)
            except Exception as e:
                logger.warning("Archive of %s: on_archived failed: %s", session_id, e)
        if self._on_archived:
            # Channels let go of the session's topics, in the background: a
            # slow Telegram must not hold up the archive.
            async def _archived_bg(sid: str = session_id) -> None:
                try:
                    await self._on_archived(sid)
                except Exception as e:
                    logger.warning("Archive hook for %s failed: %s", sid, e)
            asyncio.create_task(_archived_bg())

    async def _resolve_descendants(self, root_id: str) -> list[str]:
        """Every session in ``root_id``'s subtree, discovery order (root first).

        Walks children via ``parent_session_id`` breadth-first with a seen-set
        cycle guard (same pattern as the drag-to-nest guard) so a malformed
        parent loop still terminates. Because a parent is always discovered
        before its children, reversing this list yields a bottom-up order.
        """
        order: list[str] = []
        seen: set[str] = set()
        queue: list[str] = [root_id]
        while queue:
            cur = queue.pop(0)
            if cur in seen:
                continue
            seen.add(cur)
            order.append(cur)
            for child in await self.db.list_child_sessions(cur):
                cid = child.get("id")
                if cid and cid not in seen:
                    queue.append(cid)
        return order

    async def archive_session_cascade(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
        force: bool = False,
    ) -> dict:
        """Archive a session and its ENTIRE descendant subtree, bottom-up.

        The default archive behavior. Resolves the full descendant set up front,
        then archives deepest-first so no archived session is ever briefly left
        with a still-active descendant. Fault tolerant: a node that cannot be
        archived (e.g. currently running) is skipped, and its un-archived
        ancestors are left alone — never producing an archived parent over an
        active child. Fully-archivable sibling subtrees still complete.

        A node whose background agents still run is skipped with the reason
        ``"background agents running"`` unless ``force`` (archiving it ends
        them).

        Returns ``{"archived": [ids], "skipped": [{"id", "reason"}]}``.

        Each ``archived`` event takes ``attribution``; the event of a
        descendant names the root in ``cascade_root``. A session that is
        archived already counts as archived and records no event.
        """
        # Compute the whole subtree BEFORE mutating anything.
        order = await self._resolve_descendants(session_id)
        children_of: dict[str, list[str]] = {sid: [] for sid in order}
        # Build parent->children within the resolved set.
        subtree = set(order)
        for sid in order:
            for child in await self.db.list_child_sessions(sid):
                cid = child.get("id")
                if cid in subtree:
                    children_of[sid].append(cid)

        archived: list[str] = []
        skipped: dict[str, str] = {}
        # Bottom-up: children precede parents in the reversed discovery order.
        for sid in reversed(order):
            # Refuse to archive over a descendant that did not archive.
            blocking = [c for c in children_of.get(sid, []) if c not in archived]
            if blocking:
                skipped[sid] = f"descendant(s) not archived: {', '.join(blocking)}"
                continue
            if self.is_running(sid):
                skipped[sid] = "session is running"
                continue
            if not force and self._agents_live(sid):
                skipped[sid] = BUSY_AGENTS_REASON
                continue
            try:
                await self.archive_session(
                    sid, attribution=attribution,
                    details={"cascade_root": session_id} if sid != session_id else None,
                    force=force,
                )
                archived.append(sid)
            except SessionBusyError as e:  # a turn or agents started meanwhile
                skipped[sid] = str(e)
            except Exception as e:  # keep going; sibling subtrees still complete
                logger.warning("Cascade archive failed for %s: %s", sid, e)
                skipped[sid] = str(e)
        return {
            "archived": archived,
            "skipped": [{"id": sid, "reason": reason} for sid, reason in skipped.items()],
        }

    async def unarchive_session(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Restore an archived session to ``idle`` so it's resumable again.

        The ``unarchived`` event takes ``attribution``. A session that is not
        archived stays as it is and records nothing. Returns ``True`` when
        this call restored the session; raises ``ValueError`` if the session
        does not exist.
        """
        session = await self.db.get_session(session_id)
        if not session:
            raise ValueError(f"Session {session_id} not found")
        # touch: updated_at moves, so the session sorts to the top of the feed.
        restored = await self.db.change_session_status(
            session_id, SessionStatus.IDLE.value,
            fields={"archived_at": None},
            only_from=(SessionStatus.ARCHIVED.value,),
            touch=True,
            event_type="unarchived", attribution=attribution,
        )
        if restored:
            logger.info("Unarchived session %s", session_id)
        return restored

    async def list_starred_sessions(self) -> list[dict]:
        """Starred, non-archived sessions — always returned, never truncated."""
        return await self.db.list_starred_sessions()

    async def list_conversation_sessions(
        self, limit: int | None = None, offset: int = 0,
    ) -> list[dict]:
        """One page of the sidebar feed — non-archived, non-system, non-starred."""
        return await self.db.list_conversation_sessions(limit=limit, offset=offset)

    async def count_conversation_sessions(self) -> int:
        """Number of pageable conversations (drives the feed's has_more)."""
        return await self.db.count_conversation_sessions()

    async def list_archived_sessions(
        self, limit: int | None = None, offset: int = 0,
    ) -> list[dict]:
        """One page of archived sessions for the sidebar's lazy Archived group."""
        return await self.db.list_archived_sessions(limit=limit, offset=offset)

    async def count_archived_sessions(self) -> int:
        """Number of archived sessions (cheap badge count)."""
        return await self.db.count_archived_sessions()

    async def list_system_sessions(
        self, limit: int | None = None, offset: int = 0,
    ) -> list[dict]:
        """One page of system (cron/hook) sessions for the lazy System group."""
        return await self.db.list_system_sessions(limit=limit, offset=offset)

    async def count_system_sessions(self) -> int:
        """Number of pageable system sessions (cheap badge count)."""
        return await self.db.count_system_sessions()

    async def run_cleanup(
        self,
        archive_after_days: int = DEFAULT_ARCHIVE_AFTER_DAYS,
        max_sessions: int = DEFAULT_MAX_SESSIONS,
        interactive_archive_after_hours: int = 0,
    ) -> dict:
        """Auto-archive stale sessions and enforce limits.

        When ``interactive_archive_after_hours`` > 0 (opt-in; 0 disables and leaves the
        default behavior unchanged), interactive sessions (web/telegram/…)
        idle longer than that are archived and memorized promptly — including
        ones parked on an unanswered ``ask_user`` question. Every archive
        expires the session's pending questions (see :meth:`archive_session`).
        Cron/persistent sessions are excluded from the short cutoff and only
        hit the ``archive_after_days`` backstop. Starred sessions are exempt
        from every auto-archival path (short cutoff, backstop, and the
        max-session overflow eviction) and are off-budget for the
        ``max_sessions`` cap — they are neither counted toward it nor evicted,
        so the cap governs only cap-eligible (non-starred) sessions. A starred
        session is kept until it is explicitly unstarred or deleted. The cap
        holds for the conversations, the system sessions (the runs of cron
        jobs and hooks) and the spawned sessions (started by the agent's
        session tools) separately: each group keeps up to ``max_sessions``
        sessions and loses its own oldest beyond that.
        Returns cleanup statistics.
        """
        now = datetime.now(timezone.utc)
        # Automatic archives are Nerve's own work.
        system = attribution_for(self.db.system_actor)

        async def _archive(sid: str, reason: str) -> bool:
            """Archive one session; a session with a running turn or with
            background agents is skipped (an automatic archive never ends
            them)."""
            try:
                await self.archive_session(
                    sid, attribution=system, details={"reason": reason},
                )
                return True
            except SessionBusyError as e:
                logger.info("Session cleanup: skipping %s (%s)", sid, e)
                return False

        # Opt-in short idle cutoff for interactive sessions. Skipped entirely
        # when interactive_archive_after_hours == 0, so default behavior is unchanged.
        archived_interactive = 0
        if interactive_archive_after_hours and interactive_archive_after_hours > 0:
            icutoff = (now - timedelta(hours=interactive_archive_after_hours)).isoformat()
            interactive = await self.db.get_stale_interactive_sessions(
                icutoff, INTERACTIVE_SOURCES,
            )
            for s in interactive:
                if self._agents_live(s["id"]):
                    logger.info(
                        "Session cleanup: skipping %s (%s)", s["id"], BUSY_AGENTS_REASON,
                    )
                    continue
                if await _archive(s["id"], "idle_interactive"):
                    archived_interactive += 1

        # Long backstop cutoff for everything (incl. non-interactive).
        cutoff = (now - timedelta(days=archive_after_days)).isoformat()

        # Archive idle/stopped sessions older than cutoff
        stale = await self.db.get_stale_sessions(cutoff)
        archived_stale = 0
        for s in stale:
            if await _archive(s["id"], "stale"):
                archived_stale += 1

        # Enforce max session count (archive oldest beyond limit). The cap
        # counts the conversations, the system sessions (the runs of cron
        # jobs and hooks) and the spawned sessions (started by the agent's
        # session tools) each by themselves, and cuts each group by its own
        # oldest sessions: the runs of busy jobs and the sessions that the
        # agent starts then never push a person's conversation out. Starred
        # sessions are off-budget: excluded from the count and never evicted,
        # so the cap governs only cap-eligible (non-starred) sessions.
        overflow = 0
        for group in CAP_GROUPS:
            count = await self.db.count_active_sessions(exclude_starred=True, group=group)
            if count <= max_sessions:
                continue
            excess = await self.db.get_oldest_sessions(count - max_sessions, group=group)
            for s in excess:
                if await _archive(s["id"], "overflow"):
                    overflow += 1

        stats = {
            "archived_interactive": archived_interactive,
            "archived_stale": archived_stale,
            "archived_overflow": overflow,
        }
        if archived_interactive or archived_stale or overflow:
            logger.info("Session cleanup: %s", stats)
        return stats

    # ------------------------------------------------------------------ #
    #  Orphan recovery                                                     #
    # ------------------------------------------------------------------ #

    async def recover_orphaned_sessions(self) -> int:
        """Find sessions marked active in DB that have no live client.

        Called on startup. Sessions with sdk_session_id are marked idle
        (resumable); sessions without are marked stopped.

        Satellite sessions (``source="external"``) are skipped — they're
        managed by a different runtime (Codex, Claude Code, ...) and a
        missing Claude SDK client is the expected state, not an orphan.

        Returns count of sessions recovered.
        """
        orphans = await self.db.get_sessions_by_status(
            [SessionStatus.ACTIVE.value],
        )
        recovered = 0
        for session in orphans:
            sid = session["id"]
            if sid in self._clients:
                continue  # Still has a live client

            if session.get("source") == "external":
                # External satellites don't have (or want) an SDK client.
                # Leave them alone — the owning runtime keeps them active
                # for as long as it has the thread open.
                continue

            if session.get("sdk_session_id"):
                await self.transition(sid, SessionStatus.IDLE, {
                    "reason": "orphan_recovery",
                })
                logger.info(
                    "Orphan recovery: %s -> idle (resumable, sdk=%s)",
                    sid, session["sdk_session_id"][:12],
                )
            else:
                # Memorize before marking as stopped (non-resumable, context will be lost)
                if self._on_memorize:
                    try:
                        await self._on_memorize(sid)
                    except Exception as e:
                        logger.warning("Memorize during orphan recovery failed for %s: %s", sid, e)
                await self.transition(sid, SessionStatus.STOPPED, {
                    "reason": "orphan_recovery_no_sdk_id",
                })
                logger.info(
                    "Orphan recovery: %s -> stopped (not resumable)", sid,
                )
            recovered += 1

        if recovered:
            logger.info(
                "Recovered %d orphaned session(s) on startup", recovered,
            )
        return recovered

"""Agent engine — backend-agnostic agent orchestration.

Orchestrates per-session agent clients (Claude Agent SDK, OpenAI Codex
app-server — see :mod:`nerve.agent.backends`) and delegates all session
state to SessionManager. The engine consumes only normalized
:mod:`nerve.agent.backends.events`; every runtime-specific type stays
inside its backend module. Sessions are resumable across server restarts
via each backend's native resume mechanism, routed by the sticky
``sessions.backend`` column (docs/plans/codex-backend.md §3).
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import inspect
import json
import logging
import math
import os
import re
import secrets
import signal
import time
import weakref
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field, replace as dc_replace
from datetime import datetime, timedelta, timezone
from typing import Any

from nerve import __version__ as nerve_version
from nerve.agent.agents import AgentRegistry
from nerve.agent.agents.errors import (
    AgentNotFound,
    AlreadyStarted,
    NoRuntime,
    NotOwner,
    QueueEntryNotFound,
    Unsupported,
)
from nerve.agent.agents.model import brief as agent_brief, iso_z, kind_for_spawn
from nerve.agent.backends import (
    AgentBackend,
    AgentClient,
    BackendDeps,
    BackendError,
    ContextObserved,
    ForkSourceMissingError,
    ModelObserved,
    SessionSpec,
    SteerDelivered,
    SubagentStarted,
    SubagentUsage,
    SystemEvent,
    TextDelta,
    ThinkingDelta,
    ToolResult,
    ToolOutputDelta,
    ToolUse,
    TransportDiedError,
    TurnCompleted,
    TurnInput,
    TurnRefusedError,
    build_backends,
)
from nerve.agent.backends.base import SIDE_QUESTION_SECONDS, ContextLostError
from nerve.agent.backends.events import COMPACT_BOUNDARY, CallUsage, TurnStatus
from nerve.agent.cache_policy import resolve_cache_ttl
from nerve.agent.context_window import (
    JOB_METADATA_KEY as CONTEXT_WINDOW_JOB_KEY,
)
from nerve.agent.context_window import (
    format_context_window,
    job_context_window,
    requested_context_window,
)
from nerve.agent.effort import PERSISTENT, session_effort
from nerve.agent.interactive import (
    InteractiveToolHandler,
    defer_idle_timeout,
    register_handler,
    unregister_handler,
    get_handler,
)
from nerve.agent.plan_summary import summarize_plan
from nerve.agent.prompts import (
    build_session_preamble,
    build_system_prompt,
    current_time_str,
    memory_unavailable_note,
    prepend_session_preamble,
    set_skill_manager,
    surface_excluded_tools,
    web_sender_name,
)
from nerve.agent.skill_command import skill_command_note
from nerve.agent.session_titles import REPLACEABLE_SOURCES, STYLE_EXAMPLES, outcome_title
from nerve.agent.spawn_policy import (
    SPAWNED_SOURCE,
    spawned_excluded_tools,
    spawned_prompt_section,
)
from nerve.agent.spawned_sessions import SpawnedSessions
from nerve.agent.sessions import SessionManager, SessionStatus, new_cron_run_id
from nerve.agent.streaming import TurnListener, broadcaster
from nerve.agent.turn_clock import (
    NextRunFn,
    TurnClock,
    format_time,
    local_zone,
    next_run_sentence,
)
from nerve.agent.tools import (
    ToolContext,
    ToolRegistry,
    build_default_registry,
)
from nerve.agent.turn_records import TurnRecord, end_unfinished_turns
# Legacy back-compat: ``init_tools`` populates ``nerve.agent.tools``'s
# module globals so test fixtures that patch them and the shared
# ``plan_service`` helper (which builds its ctx via ``_legacy_ctx``)
# keep working. The new runtime path uses ``self.registry`` + a
# per-session ``ToolContext`` and ignores those globals.
from nerve.agent.tools import init_tools
from nerve.config import McpServerConfig, NerveConfig, RESUME_QUEUE_FILE
from nerve.db import Database
from nerve.identity import (
    CAUSE_FROM_ACTOR,
    UNATTRIBUTED,
    Actor,
    Attribution,
    CauseArg,
    attribution_for,
    resolve_cause,
)
from nerve.inference_principal import (
    inference_origin,
    inference_principal,
    inference_trigger,
)
from nerve.mcp_apps import is_third_party_tool, tool_event_result
from nerve.mcp_gateway import McpGatewayCatalog
from nerve.memory.backend import (
    MemoryBackendUnavailable,
    create_memory_bridge,
    recall_for_startup,
)
from nerve.observability import langfuse as lf_observability
from nerve.observability.langfuse import attributes as lf_attrs
from nerve.paths import library_dir
from nerve.platform.activity import LEASE_MEMORIZE, keep_awake
from nerve.session_origin import cron_origin, session_origin
from nerve.skills.library import (
    REASON_NOT_INSTALLED,
    REASON_NOT_PINNED,
    REASON_NOT_TURNED_ON,
    SOURCE_LIBRARY,
    GatewayLibrary,
    LibrarySource,
    LibraryWriteError,
)
from nerve.skills.library_browse import LibraryBrowser
from nerve.skills.library_proposals import (
    DECISION_CHANNEL,
    MAX_NOTED_DECISIONS,
    decision_block,
    decision_content,
    decision_note,
    library_tools_offered,
)
from nerve.skills.library_report import LibraryReporter
from nerve.skills.manager import SessionSkillSet, SkillManager
from nerve.utils.llm import response_text

logger = logging.getLogger(__name__)


_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")

#: How long a Codex session waits at most for the listener at the published
#: MCP port to serve. Only the main listener can be late: uvicorn binds it
#: when the gateway's startup ends. Without the signal of that bind (a test
#: client, another ASGI server), a session starts after this wait.
CODEX_MCP_SERVING_WAIT_SECONDS = 30.0

# Injected as an internal turn when a session is resumed after a
# ``nerve restart --resume`` (see AgentEngine.resume_enrolled_sessions).
_RESUME_AFTER_RESTART_PROMPT = (
    "The Nerve daemon was restarted while you were in the middle of a task. "
    "Continue from where you left off — pick up the work you were doing before "
    "the restart. If you triggered the restart yourself, confirm it succeeded "
    "and carry on."
)

# Sent to the session's clients when run() refuses a turn during a drain.
_NOT_ACCEPTING_TURNS_MESSAGE = (
    "Nerve is shutting down and did not run this message. "
    "Send it again when Nerve is back."
)


class NotAcceptingTurnsError(RuntimeError):
    """``AgentEngine.run`` refused a new turn because the engine is draining."""

    def __init__(self) -> None:
        super().__init__(_NOT_ACCEPTING_TURNS_MESSAGE)


_SESSION_CLOSED_MESSAGES = {
    "archived": "This session is archived. Unarchive it to continue.",
    "deleted": "This session was deleted.",
}


class SessionClosedError(RuntimeError):
    """``AgentEngine.run`` refused a turn because its session is closed.

    ``reason`` is ``archived`` (only unarchive opens the session again) or
    ``deleted`` (no session row, and ``session_deletions`` records the
    delete). The user message is not stored.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(_SESSION_CLOSED_MESSAGES[reason])
        self.reason = reason


# A compact turn that ended with no COMPACT_BOUNDARY: the runtime had no
# messages.
_NOTHING_TO_COMPACT = "Nothing to compact yet."


class SideQuestionError(RuntimeError):
    """``AgentEngine.ask_side_question`` has no answer. ``code``:
    ``unavailable`` (see :meth:`AgentEngine.can_ask_side_question`), ``busy``
    (too many side questions run in the session) or ``failed``."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class CompactError(RuntimeError):
    """``AgentEngine.compact_session`` did not compact. ``code``:
    ``unavailable`` (see :meth:`AgentEngine.can_compact`), ``busy`` (a turn
    runs or waits), ``nothing_to_compact``, ``stopped`` or ``failed``."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class TurnOptions:
    """Options of the runs that one task makes (see :func:`turn_options`).

    ``strict_resume``: a new client of the session must resume the session's
    native conversation. When it cannot, the turn fails with
    :class:`~nerve.agent.backends.base.ContextLostError`, and no new
    conversation starts. ``note``: text added to the model's input of the
    turn, not stored, as the time note is. ``delivery``: the delivery event
    of the message, written into the turn's records.
    """

    strict_resume: bool = False
    note: str | None = None
    delivery: int | None = None
    task: asyncio.Task | None = None


_TURN_OPTIONS: contextvars.ContextVar[TurnOptions | None] = contextvars.ContextVar(
    "nerve_turn_options", default=None,
)


@contextlib.contextmanager
def turn_options(
    *, strict_resume: bool = False, note: str | None = None, delivery: int | None = None,
) -> Iterator[None]:
    """Give the runs that the current task makes in the block these options.
    A task that the run starts (a title, the idle watcher) does not get them."""
    token = _TURN_OPTIONS.set(
        TurnOptions(strict_resume, note, delivery, asyncio.current_task()),
    )
    try:
        yield
    finally:
        _TURN_OPTIONS.reset(token)


def _current_turn_options() -> TurnOptions:
    options = _TURN_OPTIONS.get()
    if options is None or options.task is not asyncio.current_task():
        return TurnOptions()
    return options


def _sanitize_surrogates(s: str) -> str:
    """Remove orphaned UTF-16 surrogates that break JSON serialization.

    The CLI may truncate large tool output mid-emoji, splitting a surrogate
    pair and leaving an unpaired high/low surrogate.  These are invalid in
    JSON and cause 400 errors from the Anthropic API.
    """
    return _SURROGATE_RE.sub("\ufffd", s) if _SURROGATE_RE.search(s) else s


def _normalize_ts(ts: str) -> str:
    """Normalize timestamp to SQLite-compatible ``YYYY-MM-DD HH:MM:SS`` format.

    Handles ISO 8601 (``T`` separator, ``Z`` suffix, ``+00:00`` offset,
    microseconds) and SQLite's ``CURRENT_TIMESTAMP`` output (space separator,
    no timezone).  The canonical form allows consistent comparison between
    ``messages.created_at`` and ``sessions.last_memorized_at``.
    """
    if not ts:
        return ""
    s = ts.replace("T", " ")
    # Strip timezone suffixes
    for suffix in ("+00:00", "Z"):
        if s.endswith(suffix):
            s = s[: -len(suffix)]
    # Strip microseconds
    dot = s.find(".")
    if dot != -1:
        s = s[:dot]
    return s.strip()


def _parse_mcp_tool_name(tool_name: str) -> tuple[str, str] | None:
    """Parse 'mcp__server__tool' into (server_name, tool_name), or None."""
    if not tool_name or not tool_name.startswith("mcp__"):
        return None
    parts = tool_name.split("__", 2)
    if len(parts) == 3:
        return parts[1], parts[2]
    return None


def _mcp_app_result(event: ToolResult) -> dict[str, Any] | None:
    """The MCP ``CallToolResult`` that a view gets for a finished tool call
    (the ``mcp_app_result`` field), or None when it cannot be built: the call
    is then shown as an ordinary one."""
    try:
        return tool_event_result(event.content, event.structured, bool(event.is_error))
    except Exception as e:  # noqa: BLE001 — never break a tool event
        logger.debug("MCP App result of %s could not be built: %s", event.tool_use_id, e)
        return None


def _model_family(model: str) -> str:
    """Normalize a model identifier to a comparable family name.

    The same model family shows up under many identifiers depending on
    provider routing and release: a bare alias, a dated release id, a
    Bedrock inference-profile id, or a context-window-suffixed alias.
    Serving-model change detection compares *families*, so none of these
    synonyms may register as a change:

        example-model-2            -> example-model-2
        example-model-2-20260101   -> example-model-2
        us.provider.example-model-2-20260101-v1:0 -> example-model-2
        example-model-2[1m]        -> example-model-2
        example-model-2-latest     -> example-model-2
    """
    m = model.strip().lower()
    # Provider routing prefix: "us.anthropic.", "global.anthropic.", ...
    if "anthropic." in m:
        m = m.rsplit("anthropic.", 1)[1]
    # Context-window suffix: "...[1m]"
    m = m.split("[", 1)[0]
    # Bedrock version suffix: "-v1:0" / "-v2"
    m = re.sub(r"-v\d+(?::\d+)?$", "", m)
    # "-latest" alias suffix
    m = re.sub(r"-latest$", "", m)
    # Trailing release date: "-20260601"
    m = re.sub(r"-20\d{6}$", "", m)
    return m


def _is_sidechain(event: Any) -> bool:
    """Whether a normalized event belongs to a sub-agent, not the orchestrator.

    The CLI forwards sub-agent frames in the parent's stream tagged with
    ``parent_tool_use_id``; usage of a sub-agent's model call arrives as
    :class:`SubagentUsage`. Such events go to the agent registry and never
    open, extend, frame or persist into an orchestrator turn.
    """
    return (
        getattr(event, "parent_tool_use_id", None) is not None
        or isinstance(event, SubagentUsage)
    )


def _begins_turn(event: Any) -> bool:
    """Whether a main-chain event shows the model working on the turn: the
    model, or any content. An ``init`` does not count: a resumed runtime
    frames its own leftover result with one too."""
    if _is_sidechain(event):
        return False
    return isinstance(
        event, (ModelObserved, TextDelta, ThinkingDelta, ToolUse, ToolResult, ToolOutputDelta),
    )


def _is_stray_result(event: Any) -> bool:
    """A successful result that reports zero tokens: what a resumed runtime
    sends for work of its own (settling the agents the previous process
    left), never the answer to a user's message, which always calls the
    model. Only meaningful before the turn began."""
    if not isinstance(event, TurnCompleted) or event.status != "completed":
        return False
    usage = event.usage
    return usage is not None and not (
        usage.input_tokens or usage.output_tokens
        or usage.cache_read_tokens or usage.cache_creation_tokens
    )


def _is_empty_result(event: TurnCompleted) -> bool:
    """A result of a turn the model never took part in: zero tokens, and it
    either succeeded or was interrupted (a failure has an error to show)."""
    if event.status not in ("completed", "interrupted"):
        return False
    usage = event.usage
    return usage is not None and not (
        usage.input_tokens or usage.output_tokens
        or usage.cache_read_tokens or usage.cache_creation_tokens
    )


# Turn queue (see docs/agents.md, "The turn queue").
_QUEUE_PREVIEW_CHARS = 200
_INTERNAL_QUEUE_LABELS = {"wakeup": "Scheduled wakeup", "cron": "Scheduled run"}
_RECENT_IDS_KEPT = 64
_CLIENT_MSG_TTL_SECONDS = 600.0


def _iso_now() -> str:
    return iso_z(time.time())


@dataclass
class QueuedTurn:
    """A run waiting for the session's run lock (a message sent while a turn
    streams). Listed in ``queue_update`` and the snapshot until it starts or
    is cancelled. The lock goes to the first entry of the session's queue
    (``AgentEngine._pass_run_lock``), so the queue order is the run order."""

    queue_id: str                 # "q_" + 8 hex
    session_id: str
    content: str
    client_msg_id: str | None
    source: str                   # origin label: "web", "api", "telegram", ...
    internal: bool
    actor_id: str | None
    created_at: str
    task: asyncio.Task
    # Gets a result when the run lock is handed to this run.
    granted: asyncio.Future
    cancelled_by_request: bool = False


@dataclass
class _Steer:
    """A message that went into the running turn (``run(mode="steer")``) and
    that the model has not read yet. Listed in ``queue_update`` as
    ``steering`` until ``SteerDelivered`` comes. One that is not delivered
    when its turn ends goes to the queue (:meth:`AgentEngine._requeue_steers`).
    """

    client_msg_id: str
    content: str                  # as sent: run() input of a re-queue
    db_text: str                  # as stored: the user message row
    source: str
    channel: str | None
    origin: str | None
    model: str | None
    images: list[dict[str, Any]] | None
    image_refs: list[dict[str, Any]] | None
    actor: Actor | None
    created_at: str
    # The runtime took it (its steer request returned).
    accepted: bool = False
    # The model read it (SteerDelivered).
    delivered: bool = False
    # Its turn (or the attempt it went to) ended before it was delivered.
    turn_over: bool = False
    # The note of its sender (TurnOptions.note).
    note: str | None = None
    # The client it went to.
    client: Any = None


@dataclass
class _TurnPart:
    """The reply of a turn up to a steered message: stored as its own
    assistant row, then the steered message as a user row. ``ordered_blocks``
    of the turn state hold the blocks of every part; this part has
    ``[block_start, block_end)``."""

    text: str
    thinking: str
    block_start: int
    block_end: int
    steer: _Steer
    # When the model read the message (_db_timestamp): the time of both rows.
    at: str


def _accepts_cancel_queued(client: Any) -> bool:
    """Whether ``client.interrupt`` takes the ``cancel_queued`` keyword (the
    backends do; minimal test doubles may not)."""
    interrupt = getattr(client, "interrupt", None)
    if interrupt is None:
        return False
    try:
        params = inspect.signature(interrupt).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        p.name == "cancel_queued" or p.kind is inspect.Parameter.VAR_KEYWORD
        for p in params
    )


_CALL_INPUT_SIDE = ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens")


def _call_key(event: CallUsage, st: "_TurnState") -> str:
    """The key of the call a :class:`CallUsage` belongs to in ``st.calls``.

    Its message id. Without one (an SDK that sends none), a frame belongs to
    the anonymous call still open: the call's final frame always, an earlier
    one when its input side is the same (every frame of a call carries the
    same input; the next call's is larger). Anything else is a new call.
    """
    if event.message_id:
        return event.message_id
    last = st.last_call
    if last is not None and last.startswith("_call") and last in st.calls:
        _model, usage, final = st.calls[last]
        if not final and (event.final or all(
            int(event.usage.get(k) or 0) == int(usage.get(k) or 0) for k in _CALL_INPUT_SIDE
        )):
            return last
    return f"_call{len(st.calls) + 1}"


@dataclass
class _TurnState:
    """Accumulates one agent turn's worth of streamed content.

    Shared by the user-run path (``_run_inner``) and the autonomous-turn
    drain (``_drain_pending_messages``) so both produce identical UI
    broadcasts and DB records.
    """

    full_response_text: str = ""
    thinking_text: str = ""
    tool_calls_log: list[dict] = field(default_factory=list)
    tool_results_map: dict[str, dict] = field(default_factory=dict)
    ordered_blocks: list[dict] = field(default_factory=list)
    last_usage: dict | None = None
    sdk_session_id: str | None = None
    # True when ``sdk_session_id`` comes from the turn's terminal event, not
    # from the live client after a Stop or an error.
    native_id_from_result: bool = False
    native_turn_id: str | None = None
    result_meta: dict | None = None
    last_model: str | None = None
    # True once any main-chain content was received (gates CLI-crash retry);
    # sub-agent traffic never sets it.
    got_content: bool = False
    status: TurnStatus = "completed"
    error: str | None = None
    # The turn failed because the runtime's process ended on SIGTERM
    # (see TurnOutcome.terminated).
    terminated: bool = False
    # The run's ``drop_leading_thinking``: thinking before the turn's first
    # text or tool call is neither broadcast nor stored.
    drop_leading_thinking: bool = False
    # Live cost: each main-chain model call's latest usage by message id,
    # ``(model, usage, final)`` (see CallUsage), the id of the latest call,
    # and the session's billed total when the turn's first call started.
    calls: dict[str, tuple[str | None, dict, bool]] = field(default_factory=dict)
    last_call: str | None = None
    live_base_cost: float | None = None
    # The reply before each steered message of the turn. Then
    # ``full_response_text`` and ``thinking_text`` are of the last part only,
    # and its blocks start at ``block_floor``.
    parts: list[_TurnPart] = field(default_factory=list)
    block_floor: int = 0
    # The runtime was asked for its context once the turn ended (a compact
    # asks by itself): the turn's end does not ask again.
    context_asked: bool = False


def _log_write_failure(task: asyncio.Future) -> None:
    """Log the failure of a write that its caller may no longer await."""
    if not task.cancelled() and task.exception() is not None:
        logger.error("The rows of a turn with steered messages were not stored: %s", task.exception())


def _db_timestamp() -> str:
    """Now, in the format of the database's ``CURRENT_TIMESTAMP`` (UTC):
    messages sort by this text, so another format would sort out of order."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _positive_int(value: Any) -> int | None:
    """``value`` when it is a whole number above zero, else None."""
    return value if type(value) is int and value > 0 else None


def _user_db_text(user_message: str, images: list[dict[str, Any]] | None) -> str:
    """A user message as stored: with a note of its attached images (text
    files are not counted)."""
    if not images:
        return user_message
    img_count = sum(1 for img in images if img.get("type") != "text_file")
    if not img_count:
        return user_message
    suffix = f"\n[{img_count} image(s) attached]"
    return (user_message + suffix) if user_message else suffix.strip()


def _ended_by_sigterm(error: BaseException) -> bool:
    """Whether a runtime error says that the runtime's process ended on
    SIGTERM: somebody on the machine told it to stop, it did not crash.

    The error carries the exit code of the process (``exit_code``). A process
    whose own handler ends it on the signal exits with 128 + the signal's
    number, as a shell reports it; a process that the signal killed has the
    negative number.
    """
    code = getattr(error, "exit_code", None)
    return isinstance(code, int) and code in (128 + signal.SIGTERM, -signal.SIGTERM)


def _last_block_of_part(st: _TurnState, kind: str) -> bool:
    """Whether the last block is of ``kind`` and of the current part (a
    delta after a steered message starts a new block)."""
    return (
        len(st.ordered_blocks) > st.block_floor
        and st.ordered_blocks[-1].get("type") == kind
    )


@dataclass(frozen=True)
class TurnOutcome:
    """How one agent turn ended. Independent of session health (``sessions.status``)."""

    status: TurnStatus = "completed"
    error: str | None = None
    # The turn failed because the runtime's process ended on SIGTERM: somebody
    # on the machine told the process to stop.
    terminated: bool = False

    @property
    def ok(self) -> bool:
        return self.status == "completed"

    @property
    def stopped(self) -> bool:
        """Whether the turn was stopped: somebody interrupted it, or told the
        runtime's process to end. A turn that failed by itself was not."""
        return self.status == "interrupted" or self.terminated

    def describe(self) -> str:
        return f"turn {self.status}" + (f": {self.error}" if self.error else "")


@dataclass(frozen=True)
class TurnResult:
    """What one ``run`` invocation produced and how its own turn ended."""

    text: str
    outcome: TurnOutcome


@dataclass(eq=False)
class TurnWatch:
    """Latest outcome of a watched session's turns (see ``AgentEngine.watch_turns``)."""

    outcome: TurnOutcome | None = None


def _merge_call_usage(started: dict | None, update: dict) -> dict:
    """A call's usage after one more frame: *update* over *started*.

    A ``message_delta`` may carry only the output count, or input and cache
    fields that are missing, ``null`` or 0. Like the CLI's own accumulator,
    such fields keep the ``message_start`` values, so the call keeps its
    input cost and a ``null`` never reaches the estimate.
    """
    merged = dict(started or {})
    for name, value in (update or {}).items():
        if value is None:
            continue
        if isinstance(value, dict):
            if value:
                merged[name] = _merge_call_usage(merged.get(name) if isinstance(merged.get(name), dict) else None, value)
            continue
        if value == 0 and name != "output_tokens" and merged.get(name):
            continue
        merged[name] = value
    return {k: v for k, v in merged.items() if v is not None}


class AgentEngine:
    """Core agent engine wrapping claude-agent-sdk.

    Delegates all session state management to SessionManager.
    Focuses on SDK client creation, message streaming, and orchestration.
    """

    # Set at the top of shutdown(): a drain cancelled by the shutdown records
    # its partial turn as interrupted by the gateway, not stopped by a user.
    # Class-level so engines built with ``__new__`` (test doubles) read False.
    _shutting_down: bool = False
    # The highest session event ID after the startup check of the turns that
    # the last process left running (see nerve.agent.turn_records), or None
    # when this engine made no check.
    _turns_checked_through: int | None = None
    # Runtime client generation counter (see _get_or_create_client).
    _client_gen: int = 0
    # How long a stop waits for an interrupted turn to end before it cancels
    # the turn or reports it not stopped.
    _STOP_WAIT_SECONDS: float = 5.0
    # How long the end of a turn waits for the runtime's context report (see
    # _context_at_turn_end): the turn's ``done`` event comes after it.
    _TURN_END_CONTEXT_SECONDS: float = 3.0
    # After Stop all, how long to wait for the stopped agents to settle before
    # the runtime's queued notifications about them are dropped (see stop_all).
    _STOP_ALL_SETTLE_SECONDS: float = 5.0

    def __init__(self, config: NerveConfig, db: Database):
        # Prevent "cannot launch inside another Claude Code session" errors
        # when Nerve is invoked from within a Claude Code session (e.g. CLI).
        os.environ.pop("CLAUDECODE", None)

        self._config = config
        self.db = db
        # ``default_cwd`` is seeded once and never re-seeded: it comes from
        # ``workspace``, which the skill manager, the tool context and the memory
        # bridges also captured at construction, so following a reload here alone
        # would put the session manager in a different workspace from everything
        # else. Everything the setter below *does* re-seed follows a reload.
        self.sessions = SessionManager(db, default_cwd=str(config.workspace))
        self.config = config
        self._semaphore = asyncio.Semaphore(config.agent.max_concurrent)
        # The sessions that the agent starts with its session tools.
        self.spawned_sessions = SpawnedSessions(self)
        # Cleared by stop_accepting_turns(). Never set again: a drain ends
        # with the process exit.
        self._accepting_turns = True
        self._memory_bridge = None
        self._xmemory_bridge = None
        self._skill_manager: SkillManager | None = None
        self._memorize_lock = asyncio.Lock()
        # Background memorization tasks (see schedule_memorize) — strong
        # refs so the tasks aren't GC'd mid-flight; pruned by their
        # done-callbacks and flushed in shutdown().
        self._memorize_bg_tasks: set[asyncio.Task] = set()
        # Plan summaries being written (see _schedule_plan_summary) — strong
        # refs too; cancelled in shutdown().
        self._plan_summary_tasks: set[asyncio.Task] = set()
        self._title_tasks: set[asyncio.Task] = set()
        # Sessions whose answer to the first message gets an outcome title when it ends.
        self._titles_due: set[str] = set()
        self._session_locks: dict[str, asyncio.Lock] = {}
        # The tasks of the side questions that run now, by session.
        self._side_questions: dict[str, set[asyncio.Task]] = {}
        # Idle stream watchers — one per live SDK client. Between run()
        # calls nothing reads the SDK message stream, but the CLI keeps
        # producing: background tasks (Bash/Agent run_in_background,
        # Monitor) settle with task_notification events that trigger FULL
        # autonomous agent turns inside the subprocess. The watcher drains
        # those through the normal processing pipeline so they stream to
        # the UI live instead of buffering invisibly (and then desyncing
        # the next receive_response()). See _idle_stream_watcher.
        self._idle_watchers: dict[str, asyncio.Task] = {}
        # Sub-agents and background tasks (docs/agents.md): a durable roster
        # fed by spawning tool calls, the CLI's task_* / background_tasks_changed
        # frames and every sidechain event (anything carrying
        # parent_tool_use_id), which never enters the orchestrator's turn.
        # Sidechain tool results still get the shared side effects
        # (file_changed, plan_update, MCP usage). "Live agents" is its fact;
        # "the turn is running" is SessionManager's — never derived from
        # each other.
        self.agents = AgentRegistry(
            db,
            config_fn=lambda: self.config,
            side_effects=self._tool_result_side_effects,
            stop_task_fn=self._stop_agent_task,
            capabilities_fn=self._agent_capabilities,
        )
        # Agents die with their runtime: every client teardown (crash, model
        # switch, force stop, archive, idle reap, ...) goes through
        # SessionManager.remove_client, which reports it here. The archive
        # guard asks whether agents still run.
        self.sessions.on_client_removed = self._on_client_removed
        self.sessions.has_live_agents = self.agents.has_live
        # An archive expires the session's pending questions, and is refused
        # while anything holds the session's run lock.
        self.sessions.on_archived = self.expire_session_questions
        self.sessions.run_lock_held = self._run_lock_held
        # Generation of the live runtime client per build (any session): a
        # finished agent is resumable only on the client that ran it.
        self._client_gen = 0
        # Per-session dynamic-workflow registry: session_id -> tool_use_id ->
        # {name, snapshot}. The tool_use_id is captured when a ``Workflow``
        # tool call streams; later task_* system messages carrying a
        # ``workflow_progress`` tree are matched back to it so the UI can
        # render a live phase/agent panel. The last snapshot is cached so the
        # terminal task_notification (which omits the tree) can still settle
        # the panel and persist the final state.
        self._workflows: dict[str, dict[str, dict[str, Any]]] = {}
        # Callbacks awaited at the start of stop_session (see
        # add_stop_listener) — lets workflow-run lifecycle owners record
        # "this was a stop" before engine.run swallows the interrupt.
        self._stop_listeners: list[Any] = []
        self._turn_watches: dict[str, list[TurnWatch]] = {}
        # Live cost: the latest ``usage_update`` of each session's running
        # turn (for ``session_status``), and the agents' cost the session's
        # billed total already covers (the registry's summary at the last
        # turn end), so an estimate counts only the agents' spend since.
        self._live_usage: dict[str, dict[str, Any]] = {}
        self._agents_cost_base: dict[str, float] = {}
        # Per-session active channel: set when the run's own turn starts
        # (after its pre-query drain), cleared when the runtime ends it. Read by
        # session-scoped tools (send_file, react, send_sticker) to avoid
        # dispatching via stale router context from a prior inbound channel.
        self._active_channel: dict[str, str] = {}
        # The listener of the run that holds each session's run lock, when
        # that run has one (see run()).
        self._turn_listeners: dict[str, TurnListener] = {}
        # The channel of the run that holds each session's run lock. A
        # client that the run starts gives it to its idle watcher.
        self._run_channels: dict[str, str] = {}
        # The clock of each session's current turn, for the notes after a
        # tool call (see _start_turn_clock). Kept until the next turn
        # starts, so that background agents of a turn that ended still get
        # notes; dropped with the session's client.
        self._turn_clocks: dict[str, TurnClock] = {}
        # Resolved model bound to each session's live SDK client. Used to
        # detect mid-session model switches (the CLI fixes its model at
        # connect time, so a change requires recreating the client).
        self._session_models: dict[str, str] = {}
        # One lock per session for a read-modify-write of its metadata (see
        # _metadata_lock). Weak values: a lock lives while a writer has it.
        self._metadata_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )
        # The session's effort pick (``metadata["effort"]``; None = Default)
        # each live client was built with. The CLI fixes ``--effort`` at
        # connect time like the model, so a changed pick recreates the
        # client (see _get_or_create_client).
        self._session_efforts: dict[str, str | None] = {}
        # The context window each live client was built with, in tokens;
        # None = the runtime's own choice (nerve.agent.context_window). The
        # runtime takes the size at start, so a changed size recreates the
        # client (see _get_or_create_client).
        self._session_windows: dict[str, int | None] = {}
        # Last model *observed* serving each session (from
        # AssistantMessage.model). The API may silently serve a different
        # model than requested — e.g. a capacity fallback from a frontier
        # model to the previous tier — and switch back later. Transitions
        # are surfaced as model_change blocks/events (_track_serving_model).
        # Seeded from session metadata on client creation so detection
        # survives restarts without re-firing on every resume.
        self._observed_models: dict[str, str] = {}
        self._router = None  # ChannelRouter — lazy-initialized via .router property
        self._channel_runtimes: dict[str, Any] = {}
        # The port on 127.0.0.1 where co-located Codex processes reach the MCP
        # endpoint: the main listener's, or the port of the loopback listener
        # (see nerve.mcp_server.loopback). The gateway fills this after the
        # endpoint starts; the callable passed to CodexBackend reads it lazily.
        self._codex_mcp_port: int | None = None
        # Set while the listener at that port serves, or when nothing must
        # wait for it. Clear only between the publication of the main
        # listener's port and the start of that listener.
        self._codex_mcp_serving = asyncio.Event()
        self._codex_mcp_serving.set()
        # External mode: the MCP gateway's catalog is the only source of MCP
        # servers besides Nerve's own, and Nerve loads no Claude Code plugin.
        # The mode and the gateway URL change only with a restart.
        from nerve.gateway.auth import is_external_mode

        self._managed_mcp = is_external_mode()
        self._mcp_gateway: McpGatewayCatalog | None = None
        if self._managed_mcp and config.mcp_gateway_url:
            self._mcp_gateway = McpGatewayCatalog(config.mcp_gateway_url)
        # External mode: skills from the gateway's library (read-only source
        # ``library``). Read with the catalog, before each client's
        # skill set is taken.
        self._library: GatewayLibrary | None = None
        self._library_browser: LibraryBrowser | None = None
        if self._managed_mcp and config.mcp_gateway_url:
            self._library = GatewayLibrary(
                config.mcp_gateway_url, library_dir(),
                on_change=self._library_changed, held=self._held_library_digests,
                scanned=self._library_scanned,
            )
            self._library_browser = LibraryBrowser(self._library)
        # The report of the applied library skills; only the gateway process
        # sends it (initialize).
        self._library_reporter: LibraryReporter | None = None
        # Whether this process puts the decisions on proposals into their
        # sessions: the gateway process only (initialize).
        self._deliver_decisions = False
        # The revision of the catalog in _mcp_servers_cache (external mode).
        self._mcp_catalog_revision: str | None = None
        # The periodic catalog read, started by initialize().
        self._mcp_catalog_task: asyncio.Task | None = None
        # The library skills of the last scan, as _library_signature gives
        # them. A scan can make a missing archive available while the
        # document revision stays the same.
        self._library_served: tuple = ()
        self._library_generation = 0
        self._client_catalogs: dict[str, tuple[str | None, int]] = {}
        # The read-only skills of each session with a client, taken when its
        # system prompt is built (see session_skill_set).
        self._session_skill_sets: dict[str, SessionSkillSet] = {}
        # The fork source of each session whose last client build found one
        # on the row (a fork before its first completed turn).
        self._fork_sources: dict[str, str] = {}
        self._mcp_servers_cache = (  # hot-reloadable
            [] if self._managed_mcp else list(config.mcp_servers)
        )
        self._claude_code_plugins: list[dict[str, str]] = []  # plugin dirs

        # Tool registry — built once at construction. Per-session MCP
        # servers are built in ``_build_mcp_servers`` by binding a fresh
        # ``ToolContext`` (with the session_id) into closures.
        self.registry: ToolRegistry = build_default_registry()

        # NotificationService is wired in by ``gateway/server.py`` after
        # ``initialize()`` returns (it depends on the engine being live
        # so the channels are routable). Use ``set_notification_service``
        # to install it; ``ToolContext`` constructed per session picks
        # up the reference from here.
        self.notification_service: Any = None

        # Agent backends (claude / codex). Constructed once; resolved per
        # session by the STICKY rule (stored sessions.backend first, then
        # config) — see _backend_for. ``_session_backends`` mirrors the
        # live client's backend for hot paths (finalize, idle watcher).
        # Config is handed over as a callable reading this engine's attribute,
        # so a reload that re-points the engine moves the backends with it and
        # a single key can never be live here and frozen there.
        self._backends: dict[str, AgentBackend] = build_backends(
            BackendDeps(
                config=lambda: self.config,
                db=self.db,
                registry=self.registry,
                tool_ctx_factory=self._build_tool_context,
                external_mcp_servers=lambda: self._mcp_servers_cache,
                claude_plugins=lambda: self._claude_code_plugins,
                gateway_port=self._gateway_port,
                mint_session_token=self._mint_mcp_session_token,
                mcp_serving=self._wait_codex_mcp_serving,
                managed_mcp=self._managed_mcp,
                library=lambda: self._library,
            )
        )
        self._session_backends: dict[str, str] = {}
        # Per-session context awaiting delivery (static-prompt mode). The
        # system prompt is byte-identical across sessions, so the session
        # id and the frozen recall are rendered separately at client build
        # (_get_or_create_client) and prepended to the FIRST user message
        # of the native conversation by _run_inner, which pops the entry.
        # Keyed by session id; an entry survives a client rebuild that
        # happens before any turn was sent (the rebuild re-renders it).
        self._pending_preambles: dict[str, str] = {}

    @property
    def memory_bridge(self) -> Any | None:
        """The memU bridge once :meth:`initialize` built it, else ``None``.

        The setup page's Mode step applies the chosen memory categories to
        the running service through it (``apply_categories``), so a browser
        setup does not end in a restart for that alone.
        """
        return self._memory_bridge

    @property
    def config(self) -> NerveConfig:
        return self._config

    @config.setter
    def config(self, config: NerveConfig) -> None:
        """Adopt a freshly loaded config, moving the seeded collaborators with it.

        A setter rather than a method because assignment is how a config reload
        hands the new object over, and because the values the session manager was
        seeded with at construction have to move in the same step. Backend
        resolution reads ``agent.backend`` live off this object but the session
        manager holds its own copy for the rows it creates; leaving one behind
        would route new sessions by the old default while every other read used
        the new one — live on one side of the engine, frozen on the other, and
        nothing to say which answer you were looking at.

        The backends need nothing here: they resolve config through a callable
        onto this attribute, so they follow automatically.

        NOT re-seeded, and so still restart-only: ``agent.max_concurrent`` (its
        semaphore cannot be resized under in-flight turns) and everything derived
        from ``workspace``.
        """
        self._config = config
        sessions = getattr(self, "sessions", None)
        if sessions is not None:
            sessions.sticky_period_minutes = config.sessions.sticky_period_minutes
            sessions.default_backend = config.agent.backend
            sessions.cron_backend = (
                config.agent.resolved_cron_backend or config.agent.backend
            )
            sessions.backend_models = {
                "claude": config.agent.model,
                "codex": config.codex.model,
                "antigravity": config.antigravity.model,
            }

    def set_notification_service(self, service: Any) -> None:
        """Install the notification service used by per-session ``ToolContext``.

        Called once during gateway startup. We accept ``Any`` to avoid
        a circular import with :mod:`nerve.notifications.service`.
        """
        self.notification_service = service

    def get_active_channel(self, session_id: str) -> str | None:
        """Return the channel name currently driving ``session_id`` (or None)."""
        return self._active_channel.get(session_id)

    async def mark_no_reply(self, session_id: str) -> bool:
        """Mark the session's running turn as one that posts no reply in its
        channel conversation (the ``no_reply`` tool).

        Returns whether a reply was held back. That needs the turn of a run
        whose listener posts the reply, which is a turn of a channel message
        that posts its answer. A turn of the web chat, of the API or of a
        cron job has no such listener, and neither has an autonomous turn:
        nothing changes for them.

        The listener gets the mark directly, not through the session's
        channel: the mark is for the conversation of this turn only.
        """
        if session_id not in self._active_channel:
            # Not the run's own turn: an autonomous turn before it, or the
            # runtime already ended the turn.
            return False
        listener = self._turn_listeners.get(session_id)
        if listener is None:
            return False
        try:
            await listener.callback(
                session_id, {"type": "no_reply", "session_id": session_id},
            )
        except Exception as e:  # noqa: BLE001 (as in broadcast: the turn goes on)
            logger.warning("No-reply mark to %s failed: %s", listener.listener_id, e)
        return True

    def session_cause(self, session_id: str) -> str | None:
        """The session's stored cause: who all agent work in it runs for.

        That is the person who started the session, the system actor for a
        session the instance started for itself, or ``None`` when unknown
        (channel input with no known person, an imported or MCP satellite
        session). The value is set once when the session is created and never
        changes. See :meth:`nerve.db.sessions.SessionStore.session_cause`.
        """
        return self.db.session_cause(session_id)

    def _agent_attribution(self, session_id: str) -> Attribution:
        """The attribution of a change that the agent or Nerve makes in a
        session: the system actor, for the session's cause."""
        return attribution_for(self.db.system_actor, self.session_cause(session_id))

    # ------------------------------------------------------------------ #
    #  Backend resolution (sticky per session)                            #
    # ------------------------------------------------------------------ #

    def _build_tool_context(self, session_id: str) -> ToolContext:
        """Fresh per-session ToolContext for backend MCP servers.

        The agent's tool calls are the system actor's changes, made for the
        session's stored cause. The value never changes, so the context
        keeps the one read here (the client build has just read the row).
        """
        return ToolContext(
            session_id=session_id,
            workspace=self.config.workspace,
            db=self.db,
            memory_bridge=self._memory_bridge,
            xmemory_bridge=self._xmemory_bridge,
            config=self.config,
            skill_manager=self._skill_manager,
            skill_set=self.session_skill_set(session_id),
            engine=self,
            notification_service=self.notification_service,
            actor=self.db.system_actor,
            cause=self.session_cause(session_id),
        )

    def _on_client_removed(self, session_id: str, reason: str) -> None:
        self._session_skill_sets.pop(session_id, None)
        self._client_catalogs.pop(session_id, None)
        self.agents.on_client_gone(session_id, reason)

    def session_skill_set(self, session_id: str) -> SessionSkillSet | None:
        """The read-only skills of a session: the ones that the skill index
        of its system prompt was built from. ``None`` when no prompt was
        built for the session in this process. Kept in memory only: after a
        restart, a resumed session gets a new set when its prompt is built
        again."""
        return self._session_skill_sets.get(session_id)

    async def skill_command_note(self, session_id: str, skill_id: Any) -> str:
        """The note for a message that starts a skill, for
        :func:`turn_options`. Raises ``SkillCommandError`` when the skill
        cannot be used in the session."""
        skill_set = self.session_skill_set(session_id)
        client = self.sessions.get_client(session_id)
        if client is not None and not self.sessions.is_running(session_id):
            session = await self.db.get_session(session_id) or {}
            if self._catalog_rebuild_due(
                session_id, client, self._backend_for(session, "web"),
                session.get("sdk_session_id"), self._session_cwd(session),
            ):
                # The turn of this message starts with the current skills.
                skill_set = None
        return await skill_command_note(self._skill_manager, skill_id, skill_set, session_id)

    def _gateway_port(self) -> int | None:
        """The port on 127.0.0.1 where Codex sessions reach the MCP endpoint
        (Codex tool access), or ``None`` when this process does not serve it."""
        if not self.config.mcp_endpoint.enabled:
            return None
        return self._codex_mcp_port

    def set_codex_mcp_port(self, port: int | None, *, serving: bool = True) -> None:
        """Publish to the backends the port where Codex reaches the MCP endpoint.

        ``serving=False``: the listener does not serve yet (the main listener
        during the gateway's startup). Codex sessions then wait for
        :meth:`mark_codex_mcp_serving` before their process starts.
        """
        self._codex_mcp_port = port
        if serving:
            self._codex_mcp_serving.set()
        else:
            self._codex_mcp_serving.clear()

    def mark_codex_mcp_serving(self) -> None:
        """The listener at the published port serves: waiting sessions start."""
        self._codex_mcp_serving.set()

    async def _wait_codex_mcp_serving(self) -> None:
        """Return when the listener at the published port serves, at most
        after :data:`CODEX_MCP_SERVING_WAIT_SECONDS`. After that wait, log a
        warning and wait no more: the session starts, and its connection to
        Nerve's MCP server can fail."""
        serving = self._codex_mcp_serving
        if serving.is_set():
            return
        try:
            await asyncio.wait_for(serving.wait(), CODEX_MCP_SERVING_WAIT_SECONDS)
        except TimeoutError:
            if not serving.is_set():
                serving.set()
                logger.warning(
                    "The listener at 127.0.0.1:%s did not report that it serves "
                    "within %ss; Codex sessions start without that wait",
                    self._codex_mcp_port, CODEX_MCP_SERVING_WAIT_SECONDS,
                )

    @property
    def managed_mcp(self) -> bool:
        """Whether the MCP gateway's catalog gives the MCP servers (external mode)."""
        return self._managed_mcp

    def current_mcp_servers(self) -> list[McpServerConfig]:
        """The MCP servers, besides Nerve's own, that new sessions get: the
        ``mcp_servers`` config, or in external mode the gateway's catalog."""
        return list(self._mcp_servers_cache)

    def _loom_tools_offered(self) -> bool:
        """Whether sessions get Loom's tools: the MCP gateway's catalog,
        read in external mode only, lists the ``loom`` server."""
        return self._managed_mcp and any(
            getattr(server, "name", "") == "loom" for server in self._mcp_servers_cache
        )

    async def _refresh_mcp_catalog(self) -> None:
        """External mode: read the catalog and give its servers to new clients.

        Running sessions get a new client at their next turn
        (:meth:`_catalog_rebuild_due`). A failed read keeps the servers of
        the last catalog read. A catalog server with the name of Nerve's own
        server is not used.
        """
        if self._mcp_gateway is None:
            return
        catalog = await self._mcp_gateway.refresh()
        if catalog is None or catalog.revision == self._mcp_catalog_revision:
            return
        servers = [server for server in catalog.servers if server.id != "nerve"]
        if len(servers) != len(catalog.servers):
            logger.warning(
                "MCP gateway catalog names a server 'nerve'; Nerve's own server "
                "has that name, so the catalog server is not used",
            )
        self._mcp_servers_cache = [
            McpServerConfig(name=server.id, type="http", url=server.url)
            for server in servers
        ]
        self._mcp_catalog_revision = catalog.revision
        logger.info(
            "MCP gateway catalog %s: %d server(s) (%s). New sessions get these "
            "servers, running sessions at their next turn.", catalog.revision,
            len(servers), ", ".join(server.id for server in servers) or "none",
        )
        await self._sync_mcp_servers_to_db()

    @property
    def library(self) -> GatewayLibrary | None:
        """The library of the MCP gateway; ``None`` outside external mode or
        without ``mcp_gateway_url``."""
        return self._library

    @property
    def library_browser(self) -> LibraryBrowser | None:
        """The browser of the library; ``None`` when there is no library."""
        return self._library_browser

    async def _refresh_library(self) -> None:
        """External mode: read the gateway's library and fetch the content
        that the cache does not have. A change of the items runs a skill
        scan (:meth:`_library_changed`). A failed read keeps the last good
        catalog."""
        if self._library is not None:
            await self._library.refresh()
            self._library_report_due()

    async def install_library_item(self, item_id: str, principal: str) -> None:
        """Install a library item on this agent through the MCP gateway, in
        the name of the person ``principal``, and turn it on. Nerve takes
        the answer, the new document, as a read: the archives and the scan
        follow. Raises :class:`LibraryWriteError`; with the reason
        :data:`REASON_NOT_TURNED_ON` when the install is done and the skill
        could not be turned on (an install again does it)."""
        library = self._require_library()
        await library.install(item_id, principal)
        self._library_report_due()
        if self._skill_manager is None:
            return
        try:
            await self._skill_manager.turn_on(item_id)
        except Exception:  # noqa: BLE001 - the page says what is left to do
            logger.exception("Library skill %s is installed, but not turned on", item_id)
            raise LibraryWriteError(REASON_NOT_TURNED_ON) from None

    async def remove_library_item(self, item_id: str, principal: str) -> None:
        """Remove the install of a library item from this agent through the
        MCP gateway, in the name of the person ``principal``. The on or off
        choice of the item stays. When the agent has no install of the item
        (another person or the console removed it), the remove is done:
        Nerve reads the document again. Raises :class:`LibraryWriteError`."""
        library = self._require_library()
        try:
            await library.remove(item_id, principal)
        except LibraryWriteError as e:
            if e.reason != REASON_NOT_INSTALLED:
                raise
            await self._refresh_library()
            return
        self._library_report_due()

    async def pin_library_item(
        self, item_id: str, version: int, digest: str, principal: str,
    ) -> None:
        """Pin a library item to its current release, which the version
        number ``version`` and ``digest`` name as the person saw it, through
        the MCP gateway, in the name of the person ``principal``. Nerve
        takes the answer as a read. Raises :class:`LibraryWriteError`."""
        await self._require_library().pin(item_id, version, digest, principal)
        self._library_report_due()

    async def follow_library_item(self, item_id: str, principal: str) -> None:
        """Remove the pin of a library item through the MCP gateway, in the
        name of the person ``principal``: the item follows updates. When
        the item has no pin (another person removed it), the change is
        done: Nerve reads the document again. Raises
        :class:`LibraryWriteError`."""
        library = self._require_library()
        try:
            await library.follow(item_id, principal)
        except LibraryWriteError as e:
            if e.reason != REASON_NOT_PINNED:
                raise
            await self._refresh_library()
            return
        self._library_report_due()

    def _require_library(self) -> GatewayLibrary:
        if self._library is None:
            raise RuntimeError("this agent has no library of an MCP gateway")
        return self._library

    def _library_scanned(self) -> dict[str, str | None]:
        """The library skills of the last skill scan: id to digest. No
        skill when the last scan could not write the index row of a library
        item, whatever started it (the start, Skills Sync, a read): then
        each read scans again until a scan writes every row
        (GatewayLibrary.scan_lacks_cached)."""
        if self._skill_manager is None or not self._skill_manager.read_only_index_complete:
            return {}
        return {
            skill.id: skill.digest
            for skill in self._skill_manager.session_skill_set().skills.values()
            if skill.source == SOURCE_LIBRARY
        }

    async def library_content_arrived(self, digest: str) -> None:
        """The library browser has the archive ``digest`` in the cache. When
        a served release is in the cache and the last skill scan does not
        hold it (:meth:`GatewayLibrary.scan_lacks_cached`, the check that
        each read makes too), scan again through the retryable scan of the
        library (:meth:`GatewayLibrary.rescan`), under the lock of the
        reads: a scan that fails stays due for the next read."""
        library = self._library
        if library is None or self._skill_manager is None:
            return
        if not await library.scan_lacks_cached():
            return
        await library.rescan()
        self._library_report_due()

    def _library_signature(self) -> tuple:
        """What live clients take from the library: whether the tools of
        the library exist (Nerve has a library document), and the id,
        version, digest, name and description of each library skill of the
        last scan, and whether the skill is on, which decides whether the
        prompt lists it."""
        if self._skill_manager is None:
            return ()
        skills = self._skill_manager.session_skill_set().skills.values()
        index = self._skill_manager._cache
        return (library_tools_offered(self.config, self._library), tuple(sorted(
            (
                skill.id, skill.version, skill.digest, skill.name, skill.description,
                bool(index[skill.id].enabled) if skill.id in index else False,
            )
            for skill in skills if skill.source == SOURCE_LIBRARY
        )))

    async def _library_changed(self) -> bool:
        """Scan the skills after a change of the document or of the cache.
        Live clients build again only when the library skills that Nerve
        serves, or the tools of the library, changed
        (:meth:`_library_signature`): a change of tags, of
        the generation or of the revision alone builds nothing again."""
        if self._skill_manager is None:
            return True
        await self._skill_manager.discover()
        # False keeps the scan due: the index of a library item was not
        # written.
        return self._skill_manager.read_only_index_complete

    def _library_prompt_check(self) -> None:
        """The one place that compares what live clients take from the
        library (:meth:`_library_signature`) with what they took, stores it,
        and makes live clients build again at their next safe turn when it
        changed. It runs at the end of every skill scan, whoever starts it
        (`SkillManager(on_scan=...)`: a read, a write of the library, Skills
        Sync, a configuration reload), and after a person's on or off
        choice of a library skill."""
        signature = self._library_signature()
        if signature != self._library_served:
            self._library_served = signature
            self._library_generation += 1

    def _skill_toggled(self, skill_id: str) -> None:
        """A person turned a skill on or off: wake the report, and check
        the library skills of the prompt."""
        self._library_report_due()
        self._library_prompt_check()

    def _library_report_due(self, *_: object) -> None:
        """Wake the library report after a read or a person's on or off
        choice. It sends a report when the applied set changed."""
        if self._library_reporter is not None:
            self._library_reporter.poke()

    def _library_in_use(self) -> set[tuple[str, str, str]]:
        """The releases loaded by clients that are still connected."""
        return {
            (skill.id, skill.digest, skill.version)
            for sid, skill_set in self._session_skill_sets.items()
            if self.sessions.get_client(sid) is not None
            for skill in skill_set.skills.values()
            if skill.source == SOURCE_LIBRARY and skill.digest
        }

    def _held_library_digests(self) -> set[str]:
        """The library digests that the session skill sets and the last
        skill scan use. Their cache folders stay."""
        sets = list(self._session_skill_sets.values())
        if self._skill_manager is not None:
            sets.append(self._skill_manager.session_skill_set())
        return {
            skill.digest
            for skill_set in sets
            for skill in skill_set.skills.values()
            if skill.source == SOURCE_LIBRARY and skill.digest
        }

    # The interval of the periodic catalog read in external mode (seconds).
    _MCP_CATALOG_REFRESH_SECONDS = 30.0

    async def _refresh_mcp_catalog_periodically(self) -> None:
        """Read the catalog and the library at a fixed interval, until
        shutdown cancels it.

        This also reads them again after a failed read at startup.
        """
        while True:
            await asyncio.sleep(self._MCP_CATALOG_REFRESH_SECONDS)
            try:
                await self._refresh_mcp_catalog()
            except Exception:  # noqa: BLE001 - the next read tries again
                logger.exception("Periodic MCP gateway catalog read failed")
            await self._refresh_library()
            try:
                await self._deliver_library_decisions()
            except Exception:  # noqa: BLE001 - the next read tries again
                logger.exception("Library decisions not delivered")

    async def _deliver_library_decisions(self) -> None:
        """Put each decision of the library document on a proposal that
        Nerve keeps (``library_proposals``) and did not deliver into the
        transcript of the session that made the proposal, as one message of
        Nerve (:func:`~nerve.skills.library_proposals.decision_block`). The
        gateway process only. A decision for a proposal that Nerve does not
        keep is ignored.

        No turn starts and no client is built: the message also goes into an
        archived session and into a session of an MCP client. A later turn
        of the session that something else starts gives the decision to the
        model as context (:meth:`_library_decision_note`). One message for
        each proposal, also across a restart: the message is keyed on the
        proposal id, and the same transaction marks the row delivered.
        """
        library = self._library
        catalog = library.catalog if library is not None else None
        if not self._deliver_decisions or catalog is None or not catalog.proposals:
            return
        decisions = {decision.id: decision for decision in catalog.proposals}
        for row in await self.db.undelivered_library_proposals(list(decisions)):
            decision = decisions[row["id"]]
            session_id = row["session_id"]
            content = decision_content(decision.id, row["item"], decision.state, decision.version)
            blocks = [decision_block(decision, row["item"])]
            delivered = await self.db.deliver_library_decision(
                decision.id, session_id=session_id, decision=decision.state,
                version=decision.version, comment=decision.comment,
                decided_at=decision.decided_at, content=content, blocks=blocks,
                channel=DECISION_CHANNEL,
            )
            if delivered is None:
                continue
            message_id, created_at, _ = delivered
            logger.info(
                "Library proposal %s: decision %s is in the transcript of session %s",
                decision.id, decision.state, session_id,
            )
            # The people who watch the session see the message at once, with
            # the id of its row, so that the live view and the history agree.
            await broadcaster.broadcast(session_id, {
                "type": "library_decision",
                "session_id": session_id,
                "message": {
                    "id": message_id,
                    "session_id": session_id,
                    "role": "assistant",
                    "content": content,
                    "blocks": blocks,
                    "channel": DECISION_CHANNEL,
                    "created_at": created_at,
                },
            # Not part of a turn: a client that connects later reads the row
            # from the history.
            }, buffer=False)

    async def _library_decision_note(self, session_id: str) -> tuple[str | None, list[str]]:
        """The context of a turn for the decisions on the proposals of
        ``session_id`` that the model did not get yet (at most
        :data:`~nerve.skills.library_proposals.MAX_NOTED_DECISIONS`, the
        oldest first), and their proposal ids. Writes nothing: the turn marks
        them seen when the backend took it (:meth:`_library_decisions_seen`),
        so a turn that fails before that gives them again. While Nerve has
        no library document, no decision goes to the model and the rows
        stay pending."""
        if not library_tools_offered(self.config, self._library):
            return None, []
        try:
            rows, waiting = await self.db.pending_library_decisions(session_id, MAX_NOTED_DECISIONS)
        except Exception:  # noqa: BLE001 - a note never breaks a turn
            logger.debug("library decision note failed for %s", session_id, exc_info=True)
            return None, []
        return decision_note(rows, waiting), [row["id"] for row in rows]

    async def _library_decisions_seen(self, session_id: str, proposal_ids: list[str]) -> None:
        """Mark the decisions of a note seen, after the backend took the turn
        that has the note."""
        try:
            await self.db.mark_library_decisions_seen(session_id, proposal_ids)
        except Exception:  # noqa: BLE001 - the next turn gives them again
            logger.warning("Library decisions not marked seen for %s", session_id, exc_info=True)

    def _catalog_rebuild_due(
        self, session_id: str, client: AgentClient, backend: AgentBackend,
        native_id: str | None, cwd: str,
    ) -> bool:
        """External mode: build the client again when the MCP catalog or library
        changed after its build, except while the session runs a
        background task, the client has buffered output, or the backend does
        not find the stored conversation. See docs/config.md, "Catalog
        changes in running sessions".
        """
        built = self._client_catalogs.get(session_id, (None, 0))
        if built == (self._mcp_catalog_revision, self._library_generation):
            return False
        if self._has_live_background_tasks(session_id):
            wait = "a background task runs"
        elif client.buffer_used() > 0:
            wait = "the client has buffered output"
        elif native_id and not backend.validate_resume_target(native_id, cwd):
            wait = "the conversation to resume is missing on this host"
        else:
            logger.info("Session %s: gateway catalog or skills changed; rebuilding the client", session_id)
            return True
        logger.info("Session %s defers the gateway or skill update: %s", session_id, wait)
        return False

    def _mint_mcp_session_token(self, session_id: str) -> str:
        """Session-bound bearer token for a backend-managed agent process."""
        from nerve.gateway.auth import create_mcp_session_token, effective_jwt_secret

        secret = effective_jwt_secret(self.config)
        if not secret:
            # No secret is pinned before startup completes. The endpoint
            # refuses every request then, so an empty token is enough.
            return ""
        return create_mcp_session_token(secret, session_id)

    def _backend_for(self, session: dict | None, source: str) -> AgentBackend:
        """Resolve the backend for a session — STICKY on the stored column.

        1. ``sessions.backend`` set → that backend, always. Wakeup /
           internal / cron-fired turns on an existing session can never
           cross backends, no matter what the config says now (a stored
           native session id is meaningless on another runtime).
        2. New sessions: metadata ``backend_override`` (per-session A/B
           hook) → config (``agent.cron_backend`` for cron/hook sources,
           ``agent.backend`` otherwise).
        """
        stored = (session or {}).get("backend")
        # A NULL backend can only come from a database that has not applied
        # v039 yet.  Legacy sessions are Claude by definition; never let the
        # mutable global default reinterpret them as Codex.
        name = str(stored) if stored else (
            "claude" if (session or {}).get("id") else ""
        )
        if not name:
            try:
                meta = json.loads((session or {}).get("metadata") or "{}")
            except (TypeError, ValueError):
                meta = {}
            override = meta.get("backend_override")
            if override:
                name = str(override).strip().lower()
        if not name:
            if source in self._CRON_EFFORT_SOURCES:
                name = self.config.agent.resolved_cron_backend
            else:
                name = self.config.agent.backend
        backend = self._backends.get(name)
        if backend is None:
            raise RuntimeError(
                f"Session requires backend {name!r} which is not available "
                f"(known: {sorted(self._backends)}). Restore the backend "
                "config or start a new session."
            )
        return backend

    def _backend_for_live_session(self, session_id: str) -> AgentBackend:
        """Backend of the session's live client (defaults to claude)."""
        name = self._session_backends.get(session_id, "claude")
        return self._backends.get(name) or self._backends["claude"]

    def _skips_stray_results(self, session_id: str) -> bool:
        """Whether the session's runtime can finish results between turns
        (one with an idle stream), so a user turn skips a leftover one."""
        try:
            backend = self._backend_for_live_session(session_id)
            return bool(backend.capabilities.supports_idle_stream)
        except Exception:  # noqa: BLE001 — no backend known: read as before
            return False

    def _collect_skill_summaries(self) -> list[dict] | None:
        """Skill summaries for the system prompt (moved from _build_options).

        Sorted for deterministic system-prompt bytes — scan order varies
        across restarts, and a reordered skill list would silently
        invalidate every session's prompt cache after a restart.
        """
        if not self._skill_manager:
            return None
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                summaries = []
                for sid, meta in sorted(self._skill_manager._cache.items()):
                    if meta.enabled and meta.model_invocable:
                        summaries.append({
                            "id": meta.id,
                            "name": meta.name,
                            "description": meta.description,
                        })
                return summaries
            return loop.run_until_complete(
                self._skill_manager.get_enabled_summaries()
            )
        except Exception as e:
            logger.warning("Failed to get skill summaries: %s", e)
            return None

    async def initialize(
        self, *, reconcile_agents: bool = True, report_library: bool = True,
    ) -> None:
        """Initialize the agent engine — set up tools and main session.

        ``reconcile_agents=False`` leaves agent records a previous process
        left live alone: a one-shot CLI engine (``nerve sync``, ``nerve
        cron``) started while the gateway runs must not mark the gateway's
        live agents interrupted.

        ``report_library=False`` sends no library report: a one-shot CLI
        engine passes it, also while the gateway does not run, because its
        sessions are not the agent's sessions.
        """
        self._memory_bridge = create_memory_bridge(self.config, audit_db=self.db)
        await self._memory_bridge.initialize()
        if self.config.memory.backend == "loom" and not self._managed_mcp:
            # Loom's own tools reach agents as a server of the MCP gateway's
            # catalog, which only external mode reads.
            logger.warning(
                "memory.backend is loom, but this instance is not in external "
                "mode, so agents get no MCP gateway catalog and no Loom tools: "
                "only the startup recall and transcript extraction use Loom",
            )

        # Optional xmemory.ai structured-memory layer — inert unless both a
        # token and instance_id are configured. Runs alongside memU; never
        # replaces it. ``initialize`` never raises.
        from nerve.memory.xmemory_bridge import XmemoryBridge
        self._xmemory_bridge = XmemoryBridge(self.config.xmemory)
        await self._xmemory_bridge.initialize()

        # Initialize skill manager and discover skills from filesystem
        library_sources: list[LibrarySource] = []
        if self._library is not None:
            # The last good catalog, so that the library skills are there
            # while the gateway does not answer.
            await asyncio.to_thread(self._library.load)
            library_sources.append(LibrarySource(self._library))
        self._skill_manager = SkillManager(
            self.config.workspace, self.db, config_dir=self.config.config_dir,
            sources=library_sources, on_toggle=self._skill_toggled,
            on_scan=self._library_prompt_check,
        )
        try:
            skills = await self._skill_manager.discover()
            logger.info("Skills system initialized: %d skills discovered", len(skills))
        except Exception as e:
            logger.error("Skills discovery failed: %s", e)
        # No client exists yet: the first scan sets what clients take.
        self._library_served = self._library_signature()
        await self._refresh_library()
        self._deliver_decisions = self._library is not None and report_library
        if self._library is not None and report_library:
            self._library_reporter = LibraryReporter(
                self._library, self.db,
                in_use=self._library_in_use, nerve_version=nerve_version,
            )
            self._library_reporter.start()

        # Make skill manager available to prompts and tools
        set_skill_manager(self._skill_manager)
        # init_tools seeds ``nerve.agent.tools``'s back-compat module
        # globals so legacy callers (tests that patch ``tools._workspace``,
        # ``plan_service`` via ``_legacy_ctx``) keep working. The new
        # runtime path builds a fresh ``ToolContext`` per session inside
        # ``_build_mcp_servers`` and doesn't read these.
        init_tools(
            self.config.workspace, self.db,
            memory_bridge=self._memory_bridge,
            xmemory_bridge=self._xmemory_bridge,
            config=self.config,
            skill_manager=self._skill_manager,
            engine=self,
        )

        if self._managed_mcp:
            # The first catalog. Without one, sessions start with Nerve's
            # own MCP server only, and each new session reads it again.
            if self._mcp_gateway is None:
                logger.warning(
                    "External mode without mcp_gateway_url: sessions start "
                    "without MCP servers other than Nerve's own",
                )
            await self._refresh_mcp_catalog()
            if self._mcp_gateway is not None:
                self._mcp_catalog_task = asyncio.create_task(
                    self._refresh_mcp_catalog_periodically(),
                    name="mcp-gateway-catalog",
                )
        else:
            # Load Claude Code plugin directories for SDK plugins field
            from nerve.config import load_claude_code_plugins
            self._claude_code_plugins = load_claude_code_plugins()

        # Sync MCP servers to DB for frontend visibility
        await self._sync_mcp_servers_to_db()

        # Wire up memorize callback so SessionManager can trigger memU indexing
        self.sessions._on_memorize = self._memorize_session

        # The agent registry: settle records a crash left live (their runtime
        # died with the last process), then start its writer, emitter and
        # sweeper. Before orphan recovery, like every other startup reconcile.
        await self.agents.start(reconcile=reconcile_agents)
        if reconcile_agents:
            # The turns that the last process left running ended with it.
            self._turns_checked_through = await end_unfinished_turns(self.db)

        # Recover orphaned sessions from previous crash
        try:
            await self.sessions.recover_orphaned_sessions()
        except Exception as e:
            logger.error("Orphaned session recovery failed: %s", e)


        logger.info("Agent engine initialized")

    async def _sync_mcp_servers_to_db(self) -> None:
        """Register all known MCP servers (built-in + external) in the DB."""
        # Built-in nerve server. HoA tools are only exposed when enabled,
        # so the count reflects the runtime visible set rather than the
        # full registry. The frontend uses this number as a hint and is
        # not load-bearing.
        include_hoa = bool(self.config.houseofagents.enabled)
        tool_count = len(self.registry.list(include_hoa=include_hoa))
        await self.db.upsert_mcp_server(
            name="nerve", server_type="sdk", enabled=True,
            tool_count=tool_count,
        )
        # External servers from cache
        for srv in self._mcp_servers_cache:
            await self.db.upsert_mcp_server(
                name=srv.name, server_type=srv.type, enabled=srv.enabled,
            )

    def has_mcp_server(self, name: str) -> bool:
        """Whether ``name`` is an enabled external MCP server of the current
        configuration: one of the servers a new session gets."""
        return any(
            server.name == name and server.enabled for server in self._mcp_servers_cache
        )

    async def reload_mcp_config(self) -> list:
        """Re-read MCP server config from YAML files and update cache + DB.

        New sessions will automatically use the updated config.
        Returns the list of McpServerConfig.

        External mode reads no file: it reads the MCP gateway's catalog again
        and returns its servers.
        """
        if self._managed_mcp:
            await self._refresh_mcp_catalog()
            return self._mcp_servers_cache
        from nerve.config import load_claude_code_plugins, load_mcp_servers
        # Read from the daemon's actual config dir (not the process cwd) so a
        # reload sees the same config.yaml + workspace/config/settings.yaml that
        # startup loaded.
        self._mcp_servers_cache = load_mcp_servers(self.config.config_dir)
        self._claude_code_plugins = load_claude_code_plugins()
        await self._sync_mcp_servers_to_db()
        logger.info(
            "MCP config reloaded: %d server(s), %d Claude Code plugin(s)",
            len(self._mcp_servers_cache),
            len(self._claude_code_plugins),
        )
        return self._mcp_servers_cache

    @staticmethod
    async def _safe_disconnect(client: Any, timeout: float = 5.0) -> None:
        """Tear a client down without letting teardown errors propagate.

        The hardened teardown logic (subprocess kill, anyio task-group
        disarm for the Claude SDK) lives in each backend's
        ``AgentClient.disconnect`` — this wrapper only guarantees the
        call can't take forever or raise into engine control flow.
        """
        try:
            await asyncio.wait_for(client.disconnect(), timeout=timeout + 5.0)
        except Exception as e:
            logger.warning("Client disconnect failed: %s", e)

    async def shutdown(self) -> None:
        """Disconnect all persistent clients and mark sessions as idle.

        No memorization here — the periodic sweep handles that.
        Sessions are marked idle so they can be resumed on next startup.
        """
        # First: drains cancelled from here on record "gateway shutdown",
        # not "stopped by user".
        self._shutting_down = True
        for sid in list(self._idle_watchers):
            self._stop_idle_watcher(sid)

        if self._mcp_catalog_task is not None:
            self._mcp_catalog_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._mcp_catalog_task
            self._mcp_catalog_task = None
        if self._mcp_gateway is not None:
            await self._mcp_gateway.close()
        if self._library_reporter is not None:
            await self._library_reporter.stop()
            self._library_reporter = None
        if self._library is not None:
            await self._library.close()

        # The disconnects below bypass remove_client: settle every live agent
        # first, so it reads "interrupted by a gateway restart" (the CLI dies
        # with the gateway and will not report them).
        for sid in list(self.sessions._clients):
            self.agents.on_client_gone(sid, "gateway_restart")

        for sid, client in list(self.sessions._clients.items()):
            try:
                await self._safe_disconnect(client)
                logger.info("Disconnected client for session %s", sid)
            except Exception as e:
                logger.warning("Error disconnecting client %s: %s", sid, e)

            try:
                await self.sessions.mark_idle(sid, preserve_sdk_id=True)
            except Exception:
                pass

        self.sessions._clients.clear()
        self.sessions._client_locks.clear()

        # Final flush of agent records and transcripts before the database
        # closes (the gateway closes it right after this returns).
        try:
            await self.agents.close()
        except Exception as e:  # noqa: BLE001 — shutdown must finish
            logger.warning("Agent registry close failed: %s", e)

        # Cancel queued background memorizations — the periodic sweep
        # re-indexes anything they would have covered (the watermark is
        # only advanced after a successful pass).
        for task in list(self._memorize_bg_tasks):
            task.cancel()
        if self._memorize_bg_tasks:
            await asyncio.gather(
                *self._memorize_bg_tasks, return_exceptions=True,
            )
        self._memorize_bg_tasks.clear()

        # Plan summaries still being written have nobody left to show them to.
        for task in list(self._plan_summary_tasks):
            task.cancel()
        if self._plan_summary_tasks:
            await asyncio.gather(
                *self._plan_summary_tasks, return_exceptions=True,
            )
        self._plan_summary_tasks.clear()

        for task in list(self._title_tasks):
            task.cancel()
        if self._title_tasks:
            await asyncio.gather(*self._title_tasks, return_exceptions=True)
        self._title_tasks.clear()

        # Close the optional xmemory HTTP client (no-op when disabled).
        if self._xmemory_bridge is not None:
            try:
                await self._xmemory_bridge.aclose()
            except Exception as e:  # pragma: no cover - defensive
                logger.debug("Error closing xmemory bridge: %s", e)

        # Stop the memU bridge's dedicated event-loop thread.
        if self._memory_bridge is not None:
            try:
                await self._memory_bridge.shutdown()
            except Exception as e:  # pragma: no cover - defensive
                logger.debug("Error shutting down memU bridge: %s", e)

    # ------------------------------------------------------------------ #
    #  Channel router                                                      #
    # ------------------------------------------------------------------ #

    @property
    def router(self):
        """Get the channel router (lazy-initialized)."""
        if self._router is None:
            from nerve.channels.router import ChannelRouter
            from nerve.channels.web import WebChannel

            self._router = ChannelRouter(self)
            # The web chat, the channel of every web turn: a tool that such a
            # turn calls finds it, and send_file succeeds there, because the
            # chat draws the stored tool call as the file's card. It sends
            # nothing unasked (authorize_outbound stays refused).
            self._router.register(WebChannel())
        return self._router

    def register_channel(self, channel: Any) -> None:
        """Register a channel with the router."""
        self.router.register(channel)

    def channel(self, name: str) -> Any | None:
        """The registered channel called ``name`` (``"telegram"``), or ``None``."""
        if self._router is None:
            return None
        return self._router.get_channel(name)

    def register_channel_runtime(self, name: str, runtime: Any) -> None:
        """Publish the lifecycle owner for a dynamically managed channel."""
        self._channel_runtimes[name] = runtime

    def get_channel_runtime(self, name: str) -> Any | None:
        """Return a channel lifecycle owner, if one was installed."""
        return self._channel_runtimes.get(name)

    # ------------------------------------------------------------------ #
    #  File snapshot for diff tracking                                     #
    # ------------------------------------------------------------------ #

    async def _save_file_snapshot(
        self, session_id: str, file_path: str, content: str | None,
    ) -> None:
        """Persist original file content before agent modification."""
        await self.db.save_file_snapshot(session_id, file_path, content)

    # ------------------------------------------------------------------ #
    #  Memory bridge                                                       #
    # ------------------------------------------------------------------ #

    @contextlib.asynccontextmanager
    async def _memorizing(self):
        """Hold the memorize lock, keeping the machine awake (the
        ``nerve-memorize`` lease) while waiting for it and while holding it."""
        with keep_awake(LEASE_MEMORIZE):
            async with self._memorize_lock:
                yield

    async def reopen_archived(
        self, session_id: str, *, attribution: Attribution,
    ) -> bool:
        """Unarchive ``session_id`` before a person's own message runs in it.

        A message that a person sends into an archived session (the web
        chat, ``POST /api/chat``, a plan revision request) opens it again,
        recorded as ``unarchived`` with ``attribution``. Every other run in
        an archived session is refused (:class:`SessionClosedError`).
        Returns ``True`` when this call unarchived the session.
        """
        session = await self.db.get_session(session_id)
        if not session or session.get("status") != SessionStatus.ARCHIVED.value:
            return False
        return await self.sessions.unarchive_session(
            session_id, attribution=attribution,
        )

    def _run_lock_held(self, session_id: str) -> bool:
        """Something holds the session's run lock: a turn, a run that waits
        in the queue (the lock stays held across the handover), an
        autonomous turn, an idle drain or a client reap."""
        lock = self._session_locks.get(session_id)
        return lock is not None and lock.locked()

    async def expire_session_questions(self, session_id: str) -> None:
        """Expire the pending questions of a session that was archived or
        deleted, with the same reports as an expiry (web, Telegram, Slack).
        Without a notification service (CLI, tests), only the rows change."""
        service = self.notification_service
        if service is not None:
            await service.expire_session_questions(session_id)
        else:
            await self.db.expire_pending_questions_for_session(session_id)

    async def _memorize_session(
        self, session_id: str, connected_at_override: str | None = None,
    ) -> None:
        """Index un-memorized messages from a session into memU.

        Uses the more recent of ``connected_at`` and ``last_memorized_at`` as
        the lower bound so already-indexed messages are never re-sent to memU.

        ``connected_at_override`` replaces the live ``connected_at`` column as
        the fallback lower bound.  Background memorizations (scheduled via
        ``schedule_memorize``) pass the value frozen at scheduling time: by
        the time the task acquires the global lock, the live column may have
        been cleared (``mark_error``, context rotation) or reset by a newer
        client — either of which would silently skip or shrink the window of
        messages this memorization is meant to cover.
        """
        if not self._memory_bridge or not self._memory_bridge.available:
            return

        async with self._memorizing():
            # Session state (notably the last_memorized_at watermark) is
            # read inside the lock: queued memorizations for the same
            # session must each see the watermark advanced by the previous
            # one, or they would re-index the same window and regress it.
            session = await self.db.get_session(session_id)
            connected_at = connected_at_override or (
                session.get("connected_at") if session else None
            )
            if not connected_at:
                return

            watermark = _normalize_ts(
                (session or {}).get("last_memorized_at") or "",
            )
            connected = _normalize_ts(connected_at)

            # Pick effective lower bound: watermark wins when more recent
            if watermark and watermark >= connected:
                lower_bound = watermark
                inclusive = False  # strict >: watermark msg already indexed
            else:
                lower_bound = connected
                inclusive = True   # >=: include messages from connect time

            try:
                messages = await self.db.get_messages(session_id, limit=10000)

                context_msgs = []
                latest_ts: str | None = None
                for msg in messages:
                    created = msg.get("created_at", "")
                    if created:
                        ts = _normalize_ts(created)
                        if (inclusive and ts >= lower_bound) or (
                            not inclusive and ts > lower_bound
                        ):
                            context_msgs.append(msg)
                            if latest_ts is None or ts > latest_ts:
                                latest_ts = ts

                if not context_msgs:
                    return

                await self._memory_bridge.memorize_conversation(
                    session_id, context_msgs,
                )
                self.schedule_xmemory_transcript(session_id, context_msgs)
                logger.info(
                    "Indexed %d messages from session %s into memU",
                    len(context_msgs), session_id,
                )

                # Update watermark so sweep doesn't re-index
                if latest_ts:
                    await self.db.update_session_fields(
                        session_id, {"last_memorized_at": latest_ts},
                    )

            except Exception as e:
                logger.error("Failed to memorize session %s: %s", session_id, e)

    async def schedule_memorize(self, session_id: str) -> None:
        """Schedule memorization of ``session_id`` as a background task.

        Memorization serialises on a single global lock and one pass can
        take minutes (LLM-based indexing inside memU), so under load the
        queue wait reaches tens of minutes.  Latency-sensitive callers —
        cron-run teardown, error recovery, idle sweeps — must not block on
        it: the messages are already persisted in the DB, so indexing can
        happen whenever the queue drains.  If the process exits first, the
        periodic memorization sweep re-indexes anything still uncovered
        (the watermark is only advanced after a successful pass).

        The session's current ``connected_at`` is frozen here and handed to
        the task so the covered message window stays stable however the
        session mutates while the task is queued (see
        ``_memorize_session``).
        """
        if not self._memory_bridge or not self._memory_bridge.available:
            return

        session = await self.db.get_session(session_id)
        connected_at = session.get("connected_at") if session else None
        if not connected_at:
            return

        task = asyncio.create_task(
            self._memorize_session(
                session_id, connected_at_override=connected_at,
            ),
        )
        self._memorize_bg_tasks.add(task)

        def _done(t: asyncio.Task) -> None:
            self._memorize_bg_tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                logger.error(
                    "Background memorization failed for session %s: %s",
                    session_id, t.exception(),
                )

        task.add_done_callback(_done)

    def schedule_xmemory_transcript(
        self, session_id: str, messages: list[dict],
    ) -> None:
        """Mirror a just-memorized message window to xmemory (fire-and-forget).

        Inert unless ``xmemory.index_conversations`` is opted in. Runs as a
        background task so a slow or failing xmemory never extends the global
        memorize lock; the bridge isolates its own errors and sends text only
        (role + content — never thinking or tool blocks/results). Best-effort
        by design: the sweep watermark is memU's, so a window lost here (task
        failure or shutdown cancellation) is not retried for xmemory.
        """
        bridge = self._xmemory_bridge
        if bridge is None or not bridge.indexes_conversations or not messages:
            return

        async def _write() -> None:
            with keep_awake(LEASE_MEMORIZE):
                await bridge.memorize_conversation(session_id, messages)

        task = asyncio.create_task(_write())
        self._memorize_bg_tasks.add(task)

        def _done(t: asyncio.Task) -> None:
            self._memorize_bg_tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                logger.warning(
                    "xmemory transcript write failed for session %s: %s",
                    session_id, t.exception(),
                )

        task.add_done_callback(_done)

    async def _memorize_incremental(self, session_id: str) -> int:
        """Index only messages newer than last_memorized_at into memU.

        Used by the periodic sweep. Returns count of messages indexed.
        Timestamps are normalised to ``YYYY-MM-DD HH:MM:SS`` so the stored
        watermark is directly comparable with SQLite's ``CURRENT_TIMESTAMP``.
        """
        if not self._memory_bridge or not self._memory_bridge.available:
            return 0

        session = await self.db.get_session(session_id)
        if not session:
            return 0

        watermark = _normalize_ts(session.get("last_memorized_at") or "")

        try:
            messages = await self.db.get_messages(session_id, limit=10000)

            new_msgs = []
            latest_ts: str | None = None
            for msg in messages:
                created = msg.get("created_at", "")
                if created:
                    ts = _normalize_ts(created)
                    if ts > watermark:
                        new_msgs.append(msg)
                        if latest_ts is None or ts > latest_ts:
                            latest_ts = ts

            if not new_msgs:
                return 0

            await self._memory_bridge.memorize_conversation(
                session_id, new_msgs,
            )
            self.schedule_xmemory_transcript(session_id, new_msgs)

            if latest_ts:
                await self.db.update_session_fields(
                    session_id, {"last_memorized_at": latest_ts},
                )

            return len(new_msgs)

        except Exception as e:
            logger.error(
                "Incremental memorize failed for session %s: %s",
                session_id, e,
            )
            return 0

    async def run_memorization_sweep(self) -> dict:
        """Scan all sessions for un-memorized messages and index them.

        Called periodically by the background task. Returns stats.
        Skips if another memorize operation is already in progress.
        """
        if not self._memory_bridge or not self._memory_bridge.available:
            return {"skipped": "memU not available"}

        if self._memorize_lock.locked():
            logger.info("Memorization sweep skipped: another memorize is in progress")
            return {"skipped": "memorize already in progress"}

        async with self._memorizing():
            sessions = await self.db.get_sessions_needing_memorization()
            total_messages = 0
            sessions_indexed = 0

            for session in sessions:
                sid = session["id"]
                count = await self._memorize_incremental(sid)
                if count > 0:
                    total_messages += count
                    sessions_indexed += 1

            # Release memory after the sweep — prevents RSS ratcheting
            # from intermediate list[float]→numpy conversions and JSON
            # parsing.  gc.collect can take 100ms+ — keep it off the loop.
            if self._memory_bridge:
                await asyncio.to_thread(self._memory_bridge._release_memory)

            stats = {
                "sessions_scanned": len(sessions),
                "sessions_indexed": sessions_indexed,
                "messages_indexed": total_messages,
            }
            if sessions_indexed > 0:
                logger.info("Memorization sweep: %s", stats)
            return stats

    # Min/max delay of a wakeup (clamped to [60, 3600]).
    _WAKEUP_MIN_DELAY = 60
    _WAKEUP_MAX_DELAY = 3600

    @classmethod
    def _wakeup_delay(cls, delay_seconds: Any) -> int:
        """The delay of a wakeup in whole seconds, from its ``delaySeconds``.

        Non-finite or out-of-range values are coerced into ``[60, 3600]``.
        """
        try:
            delay = float(delay_seconds)
        except (TypeError, ValueError):
            delay = float(cls._WAKEUP_MIN_DELAY)
        if delay != delay:  # NaN
            delay = float(cls._WAKEUP_MIN_DELAY)
        elif delay == float("inf"):
            delay = float(cls._WAKEUP_MAX_DELAY)
        elif delay == float("-inf"):
            delay = float(cls._WAKEUP_MIN_DELAY)
        return int(max(cls._WAKEUP_MIN_DELAY, min(cls._WAKEUP_MAX_DELAY, round(delay))))

    @classmethod
    def _wakeup_fire_at(cls, delay_seconds: Any) -> str:
        """Compute a UTC ISO fire time from a wakeup's ``delaySeconds``
        (:meth:`_wakeup_delay` from now)."""
        fire_at = datetime.now(timezone.utc) + timedelta(
            seconds=cls._wakeup_delay(delay_seconds),
        )
        return fire_at.isoformat()

    @classmethod
    async def _record_wakeup(
        cls, db: Any, session_id: str, tool_input: dict,
        *, attribution: Attribution = UNATTRIBUTED,
    ) -> int | None:
        """Persist a ``schedule_wakeup`` request from its tool input.

        ``attribution`` is that of the tool call: the system actor and the
        session's cause.

        Returns the new wakeup id, or ``None`` when there's no prompt to
        re-inject (in which case nothing is scheduled).
        """
        prompt = str(tool_input.get("prompt", "")).strip()
        if not prompt:
            return None
        reason = str(tool_input.get("reason", "") or "")
        fire_at = cls._wakeup_fire_at(tool_input.get("delaySeconds"))
        wakeup_id = await db.add_wakeup(
            session_id, prompt=prompt, fire_at=fire_at, reason=reason,
            attribution=attribution,
        )
        logger.info(
            "Recorded wakeup %s for session %s at %s",
            wakeup_id, session_id[:8], fire_at,
        )
        return wakeup_id

    # Sources whose turns are sensing / triage work and use ``cron_effort``
    # instead of the interactive ``effort``. Everything else (web, telegram,
    # wakeup, ...) is treated as interactive.
    _CRON_EFFORT_SOURCES: frozenset[str] = frozenset({"cron", "hook"})

    @staticmethod
    def _base_effort_for_source(source: str, effort: str, cron_effort: str) -> str:
        """Pick the raw effort string for a turn based on its source.

        Cron and hook turns use ``cron_effort``; interactive sources keep the
        full ``effort``. The result is still passed through
        :meth:`_effective_effort` for model-cap clamping.
        """
        if source in AgentEngine._CRON_EFFORT_SOURCES:
            return cron_effort
        return effort

    # ------------------------------------------------------------------ #
    #  SDK client lifecycle                                                #
    # ------------------------------------------------------------------ #

    async def _get_or_create_client(
        self, session_id: str, source: str, model: str | None,
        effort_override: str | None = None,
    ) -> AgentClient:
        """Get an existing persistent client or create a new one.

        Backend-agnostic orchestration: resolves the session's (sticky)
        backend, validates/clears stale resume targets, freezes the
        recall priors, renders the system prompt, and hands a
        :class:`SessionSpec` to the backend. The backend owns everything
        runtime-specific (options, hooks, subprocess).

        A live client is built again when its process is dead, its model
        changed, or the MCP gateway catalog or skills library changed after its build
        (:meth:`_catalog_rebuild_due`).

        A new client resumes the session's own native conversation. A fork
        that has none yet branches from the fork source on its row
        (``fork_source_native_id`` at ``fork_source_turn_id``, written by
        ``SessionManager.fork_session``). Every build of the session reads
        the same row, so a crash-retry forks again, whatever the status.
        When the runtime cannot branch at that turn, the backend writes the
        fork's conversation (:meth:`_write_fork_conversation`), and the fork
        resumes it as its own from that build on.
        """
        lock = self.sessions.get_lock(session_id)
        async with lock:
            client = self.sessions.get_client(session_id)

            # Session row first — backend resolution is sticky on it.
            session = await self.db.get_session(session_id)
            backend = self._backend_for(session, source)
            requested_model = (
                model or (session or {}).get("model")
                or backend.default_model(source)
            )
            validate_model = getattr(backend, "validate_model", None)
            if validate_model is not None:
                await validate_model(requested_model)

            # Check for stored native session ID for resume
            sdk_resume_id = session.get("sdk_session_id") if session else None
            try:
                session_meta = json.loads(
                    (session.get("metadata") if session else None) or "{}",
                )
            except (TypeError, ValueError):
                session_meta = {}
            session_cwd = self._session_cwd(session)

            # The session's own effort pick (None = Default). Read from the
            # row each time, like the model, so a change made between turns
            # (PATCH /api/sessions) reaches the next client build.
            requested_effort = session_effort(session)
            # The context window of the session's runtime: the size the
            # session asks for (its cron job's, else its own pick), else the
            # configured one, else the runtime's own choice (None). Read each
            # time like the effort. Only a backend that takes a size has one.
            context_window: int | None = None
            if backend.capabilities.supports_context_window:
                context_window = (
                    requested_context_window(session_meta)
                    or self.config.agent.context_window_tokens()
                )

            if client is not None:
                # The row is the truth for the chat's Daybreak switch: a live
                # client that missed a change takes it before its next turn.
                await self._apply_daybreak(client, session_meta)
                bound_model = self._session_models.get(session_id)
                model_switch = (
                    bound_model is not None and bound_model != requested_model
                )
                effort_switch = (
                    session_id in self._session_efforts
                    and self._session_efforts[session_id] != requested_effort
                )
                window_switch = (
                    session_id in self._session_windows
                    and self._session_windows[session_id] != context_window
                )
                # Health check: verify the underlying subprocess is alive
                if not client.is_alive():
                    logger.warning(
                        "Client process for session %s is dead, recreating",
                        session_id,
                    )
                    reason = "process_exit"
                elif (
                    (model_switch or effort_switch or window_switch)
                    and self.agents.has_live(session_id)
                ):
                    # A model, effort or context window switch recreates the
                    # runtime, and every background agent dies with it: keep
                    # the bound client (and its model, effort and window)
                    # while agents run. The API refuses the switch too (409
                    # live_background_agents).
                    logger.warning(
                        "Session %s: %s deferred: %d background agent(s) "
                        "still running on this runtime",
                        session_id,
                        (
                            f"model change {bound_model} → {requested_model}"
                            if model_switch else
                            f"effort change {self._session_efforts.get(session_id)}"
                            f" → {requested_effort}"
                            if effort_switch else
                            "context window change "
                            f"{format_context_window(self._session_windows.get(session_id))}"
                            f" → {format_context_window(context_window)}"
                        ),
                        self.agents.live_count(session_id),
                    )
                    return client
                elif model_switch:
                    # Model switched mid-session (e.g. the composer's picker
                    # moved to a different model). Clients bind their model
                    # at connect time, so tear down and recreate below.
                    logger.info(
                        "Session %s model changed (%s → %s), recreating client",
                        session_id, bound_model, requested_model,
                    )
                    reason = "model_switch"
                    # Deliberate switch — drop the observed-model baseline so
                    # the first message on the new model doesn't fire a
                    # model_change event for a change the user asked for.
                    self._observed_models.pop(session_id, None)
                elif effort_switch:
                    # The session's effort pick changed between turns. The
                    # runtime takes its effort at connect time (Claude:
                    # --effort; the SDK can't change it on a live CLI), so
                    # tear down and recreate below; resume keeps the
                    # conversation.
                    logger.info(
                        "Session %s effort changed (%s → %s), recreating client",
                        session_id, self._session_efforts.get(session_id) or "default",
                        requested_effort or "default",
                    )
                    reason = "effort_switch"
                elif window_switch:
                    # The session's context window changed between turns (the
                    # chat's pick, the size its cron job names, or the
                    # configured one). The runtime takes the size at
                    # start (Claude: an environment variable of the CLI), so
                    # tear down and recreate below; resume keeps the
                    # conversation.
                    logger.info(
                        "Session %s context window changed (%s → %s), "
                        "recreating client",
                        session_id,
                        format_context_window(self._session_windows.get(session_id)),
                        format_context_window(context_window),
                    )
                    reason = "context_window_switch"
                elif self._catalog_rebuild_due(
                    session_id, client, backend, sdk_resume_id, session_cwd,
                ):
                    reason = "process_ended"
                else:
                    return client
                self._stop_idle_watcher(session_id)
                self.sessions.remove_client(session_id, reason=reason)
                self._session_backends.pop(session_id, None)
                self._session_models.pop(session_id, None)
                self._session_efforts.pop(session_id, None)
                self._session_windows.pop(session_id, None)
                unregister_handler(session_id)
                await self._safe_disconnect(client)
                client = None

            # Seed the serving-model baseline from the last persisted
            # observation so downgrade detection survives restarts without
            # re-firing an event on every resumed session.
            if session:
                self._restore_observed_model(session_id, session_meta, requested_model)

            # A fork keeps its source until its first completed turn
            # (_persist_turn clears it). The source is never the fork's own
            # conversation: resuming it without a fork would write into the
            # parent's transcript.
            fork_from = (session or {}).get("fork_source_native_id") or None
            if fork_from:
                self._fork_sources[session_id] = fork_from
                if sdk_resume_id == fork_from:
                    sdk_resume_id = None
            else:
                self._fork_sources.pop(session_id, None)

            # Defensive: let the backend verify the resume target is still
            # materialized (claude: the conversation .jsonl under
            # ~/.claude/projects; codex: no cheap check — create_client
            # falls back and reports resume_dropped instead).
            strict_resume = _current_turn_options().strict_resume
            if sdk_resume_id:
                if not backend.validate_resume_target(
                    sdk_resume_id, session_cwd,
                ):
                    if strict_resume:
                        raise ContextLostError()
                    logger.warning(
                        "Session %s resume target %s is missing on the %s "
                        "backend; starting a fresh conversation.",
                        session_id, sdk_resume_id[:12], backend.name,
                    )
                    await self.db.update_session_fields(
                        session_id, {"sdk_session_id": None},
                    )
                    sdk_resume_id = None
            if strict_resume and not sdk_resume_id and not fork_from:
                raise ContextLostError()

            is_fork = bool(fork_from) and not sdk_resume_id
            fork_last_turn_id: str | None = None
            # True when this build wrote the fork's conversation: the client
            # resumes it, and it is new all the same.
            fork_written = False
            if is_fork:
                if not backend.validate_resume_target(fork_from, session_cwd):
                    raise await self._fork_source_missing(session_id, fork_from)
                sdk_resume_id = fork_from
                fork_last_turn_id = (session or {}).get("fork_source_turn_id") or None
                logger.info(
                    "Forking session %s from native session %s%s",
                    session_id, fork_from[:12],
                    f" at turn {fork_last_turn_id[:12]}" if fork_last_turn_id else "",
                )
                own_id = await self._write_fork_conversation(
                    backend, fork_from, fork_last_turn_id, session_cwd,
                )
                if own_id:
                    # The runtime cannot branch at this turn (claude: a
                    # compaction of the source dropped it), so the backend
                    # wrote the fork's conversation. The row gets its id at
                    # once: a later build resumes it and writes no other.
                    await self.db.update_session_fields(
                        session_id, {"sdk_session_id": own_id},
                    )
                    logger.info(
                        "Session %s: the runtime cannot branch at that turn; "
                        "the fork resumes the conversation %s written for it",
                        session_id, own_id[:12],
                    )
                    sdk_resume_id, is_fork, fork_last_turn_id = own_id, False, None
                    fork_written = True
            elif sdk_resume_id:
                logger.info(
                    "Resuming session %s with native session %s",
                    session_id, sdk_resume_id[:12],
                )

            # Pre-recall memories for new session context. The first
            # successful recall is frozen in session metadata and reused on
            # every rebuild of the same session: byte-identical system
            # prompts across rebuilds are what let a resumed conversation
            # hit the prompt cache (see nerve/agent/cache_policy.py), and a
            # session keeping its original priors is more consistent anyway
            # — live recall stays available via the memory tools.
            recalled_memories: list[str] = []
            meta_updates: dict[str, Any] = {}
            frozen_recall = session_meta.get("recalled_memories")
            # Said in place of the memories when the Loom backend could not
            # recall any (memU stays silent): an outage is not an empty memory.
            memory_note: str | None = None
            if isinstance(frozen_recall, list):
                recalled_memories = [str(m) for m in frozen_recall]
            elif (
                self.config.memory.backend == "loom"
                and self._memory_bridge is not None
                and not self._memory_bridge.available
            ):
                # The Loom backend did not start (no gateway URL): said as
                # for an outage.
                memory_note = memory_unavailable_note(
                    getattr(self._memory_bridge, "error", "") or "the Loom backend is not running",
                )
            elif self._memory_bridge and self._memory_bridge.available:
                try:
                    raw = await recall_for_startup(
                        self._memory_bridge, f"context for {source} session", 8,
                    )
                    recalled_memories = [m["summary"] for m in raw]
                    meta_updates["recalled_memories"] = recalled_memories
                except Exception as e:
                    logger.warning("Pre-recall failed: %s", e)
                    if (
                        self.config.memory.backend == "loom"
                        and isinstance(e, MemoryBackendUnavailable)
                    ):
                        memory_note = memory_unavailable_note(str(e))

            # The code indexes Loom lists for the agent, named to a session
            # that gets Loom's tools: asked once and frozen like the recall.
            # A Loom that cannot answer leaves the session without them.
            code_indexes: list[str] = []
            if (
                self.config.memory.backend == "loom"
                and self.config.memory.loom.code_index_notice
                and self._loom_tools_offered()
            ):
                frozen_indexes = session_meta.get("code_indexes")
                if isinstance(frozen_indexes, list):
                    code_indexes = [str(line) for line in frozen_indexes]
                elif self._memory_bridge and self._memory_bridge.available:
                    try:
                        code_indexes = [
                            str(line) for line in await self._memory_bridge.code_indexes()
                        ]
                        meta_updates["code_indexes"] = code_indexes
                    except Exception as e:
                        logger.info("Code indexes not listed: %s", e)

            # Resolve the prompt-cache TTL for this client build (cadence-
            # aware; see nerve/agent/cache_policy.py). Claude-only — other
            # backends manage caching natively (capability-gated).
            cache_ttl = "5m"
            if backend.capabilities.supports_cache_ttl:
                is_claude = not (
                    self.config.ollama.enabled
                    and "claude" not in requested_model.lower()
                )
                cache_ttl = await resolve_cache_ttl(
                    self.config.agent, self.db, session_id, source,
                    requested_model,
                    session_meta=session_meta, is_claude_model=is_claude,
                )
                logger.info(
                    "Session %s: prompt-cache TTL %s (source=%s, mode=%s)",
                    session_id, cache_ttl, source,
                    session_meta.get("cache_ttl_override")
                    or self.config.agent.cache_ttl,
                )
                if session_meta.get("cache_ttl") != cache_ttl:
                    meta_updates["cache_ttl"] = cache_ttl

            if context_window:
                logger.info(
                    "Session %s: context window %s (%s)",
                    session_id, format_context_window(context_window),
                    "the job's" if job_context_window(session_meta)
                    else "the session's pick"
                    if requested_context_window(session_meta)
                    else "the config",
                )

            # Static-prompt mode (agent.static_system_prompt): the session
            # id and the frozen recall stay OUT of the system prompt so its
            # bytes are shared across sessions (exact-prefix cache), and
            # are prepended to the first user message of the native
            # conversation instead. Deliver when the transcript is fresh
            # (no resume target), on a fork (new id; the parent's history
            # carries the parent's), and once for a resumed session that
            # never received one (created before this mode existed). The
            # ``preamble_sent`` marker records the delivery so a resume
            # doesn't repeat it; the transcript replays it on later turns.
            static_prompt = bool(self.config.agent.static_system_prompt)
            deliver_preamble = static_prompt and (
                not sdk_resume_id
                or is_fork
                or fork_written
                or not session_meta.get("preamble_sent")
            )
            if deliver_preamble and session and not session_meta.get("preamble_sent"):
                meta_updates["preamble_sent"] = True

            if meta_updates and session:
                # Into the row as it is now. A rebuild lets go of the
                # session's lock (remove_client), so another request can have
                # changed the metadata since this build read it: the chat's
                # Daybreak switch.
                session_meta = {
                    **self._row_metadata(await self.db.get_session(session_id)),
                    **meta_updates,
                }
                await self.db.update_session_metadata(session_id, session_meta)

            # Create interactive hub for this session.
            # Non-web sessions (telegram, cron, hook) cannot handle
            # interactive pauses — auto-deny them to prevent deadlocks.
            # Neither can a session that another session started, also when
            # a person's message builds its client.
            is_interactive = (
                source in ("web",)
                and (session or {}).get("source") != SPAWNED_SOURCE
            )
            handler = InteractiveToolHandler(
                session_id=session_id,
                broadcast_fn=broadcaster.broadcast,
                snapshot_fn=self._save_file_snapshot,
                interactive_capable=is_interactive,
            )
            self._wire_interaction_hooks(session_id, handler)
            register_handler(session_id, handler)

            # Capture the applied generation together with the prompt and tool
            # view. A sync during the rest of this build is for a later turn.
            await self._refresh_library()
            library_generation = self._library_generation
            skill_set = self._skill_manager.session_skill_set() if self._skill_manager else None

            # Render the system prompt (engine-owned: identity files,
            # skills; text that names a tool follows the backend's
            # exclusions, so the prompt never names a tool this session's
            # MCP server does not serve). In static mode the id and the
            # frozen recall are ignored here and go into the preamble below.
            system_prompt = build_system_prompt(
                workspace=self.config.workspace,
                session_id=session_id,
                source=source,
                timezone_name=self.config.timezone,
                recalled_memories=recalled_memories or None,
                skill_summaries=self._collect_skill_summaries(),
                excluded_tools=backend.excluded_tools(),
                static=static_prompt,
                memory_note=memory_note,
                memory_backend=self.config.memory.backend,
                memory_tools=self._loom_tools_offered(),
                config_dir=self.config.config_dir,
                # The session's own surface decides what renders: a wakeup
                # turn of a web session is still read in the web chat.
                rendering_source=(session or {}).get("source"),
                # The web chat draws ```widget blocks in the MCP Apps
                # sandbox, which runs in local mode only.
                widgets=bool(self.config.mcp_apps_active) and not self._managed_mcp,
                # The web chat shows a sent .html, .md or .csv file as a page
                # under its card while artifacts.preview is on.
                previews=bool(self.config.artifacts_preview_active),
                code_indexes=code_indexes or None,
                memory_budget_bytes=self.config.memory.hot_budget_bytes,
                # Hosted Slack posts <@ID> as a mention; self-hosted does not.
                slack_mentions=bool(self.config.slack_hosted),
            )

            # Observer sessions of a review loop get a context block so the
            # session's assistant knows its loop from turn one — the
            # controller's milestone rows are UI-only (outside the native
            # transcript), so without this the assistant is loop-blind.
            # Status is as-of client build; the tools provide live state.
            review_loop_id = session_meta.get("review_loop_id")
            if review_loop_id:
                try:
                    rl = await self.db.get_review_loop(str(review_loop_id))
                except Exception:  # noqa: BLE001 — context enrichment only
                    rl = None
                if rl:
                    system_prompt += (
                        "\n\n# Review Loop (observer session)\n"
                        f"This chat is the observer of review loop {rl['id']} — "
                        f"\"{rl.get('title') or ''}\" (status {rl['status']} as of "
                        f"session start, iteration {rl.get('iteration')}/"
                        f"{rl.get('max_iterations')}, workspace {rl.get('cwd')}).\n"
                        "- The loop milestone cards in this chat are controller-"
                        "written status updates, not your messages.\n"
                        "- For LIVE state, criteria, and the attempt ledger call "
                        "review_loop_status — it defaults to this session's loop.\n"
                        "- Artifacts: the implementer's handoff file is "
                        f"{rl.get('cwd')}/.nerve-review/{rl['id']}/STATE.md; leg "
                        "transcripts are the sessions named workflow:<run-id>.\n"
                        "- While the loop is implementing/verifying, do NOT edit "
                        "files in its workspace — you would race the running leg."
                    )

            # A session that another session started (session_create): its
            # budget and time limit. Fixed for the session, so the prompt
            # stays the same over rebuilds; the spend so far goes with each
            # turn (spawned_sessions.turn_note).
            spawned = (session or {}).get("source") == SPAWNED_SOURCE
            if spawned:
                system_prompt += spawned_prompt_section(session_meta)

            # External mode: read the catalog again, so that the new client
            # gets the current servers. A failure keeps the last catalog.
            await self._refresh_mcp_catalog()
            # The cache only moves forward, so the client gets this catalog
            # or a newer one (see _catalog_rebuild_due).
            catalogs = (self._mcp_catalog_revision, library_generation)

            async def _observe_effort_cb(sid: str, details: dict) -> None:
                # What the runtime reports a turn or a sub-agent runs at:
                # recorded once per agent (and once for the main loop) per
                # client, so the session's events show whether sub-agents
                # inherited the session's effort. State of the runtime, so
                # unattributed.
                await self.db.log_session_event(sid, "effort_observed", details)

            # Persistent mode is the session's own pick and a mode of the
            # runtime, not a level: it goes to the backend beside the effort
            # (extra["persistent"]), and the effort is then the default, the
            # level of a runtime or a model that has no such mode. A per-run
            # override wins over it, as over any pick.
            persistent = requested_effort == PERSISTENT and not effort_override
            picked_level = None if requested_effort == PERSISTENT else requested_effort
            spec = SessionSpec(
                session_id=session_id,
                source=source,
                model=requested_model,
                # A per-run override (workflow runs, a cron job's own effort)
                # first, then the session's pick, then the source default.
                effort=(
                    effort_override or picked_level
                    or self._base_effort_for_source(
                        source, self.config.agent.effort,
                        self.config.agent.cron_effort,
                    )
                ),
                system_prompt=system_prompt,
                cwd=session_cwd,
                resume_native_id=sdk_resume_id,
                fork=is_fork,
                fork_last_turn_id=fork_last_turn_id,
                interactive=handler,
                snapshot=self._save_file_snapshot,
                observe_effort=_observe_effort_cb,
                elapsed_note=lambda agent: self._elapsed_note(session_id, agent),
                cache_ttl=cache_ttl,
                context_window=context_window,
                max_turns=self.config.agent.max_turns,
                idle_timeout=float(self.config.agent.cli_idle_timeout_seconds),
                # The session's cause, fixed for the session, so every client
                # of the session (also after a model change or a crash)
                # names the same principal. Read from the row, which a fresh
                # engine has just loaded.
                inference_principal=inference_principal(
                    (session or {}).get("caused_by_actor_id"),
                ),
                # The session's trigger, also fixed for the session.
                inference_trigger=inference_trigger(
                    session_origin(session or {}).trigger,
                ),
                # Where the session comes from (its cron job, channel, ...),
                # also fixed for the session.
                inference_origin=inference_origin(session_origin(session or {})),
                # The tools of no use on the surface the session is read on.
                excluded_tools=frozenset(surface_excluded_tools(
                    (session or {}).get("source") or source,
                ) | (spawned_excluded_tools(session_meta, self.config) if spawned else set())),
                extra={
                    # Per-session codex sandbox override (review-loop verifier
                    # legs run workspace-write instead of the global default).
                    **(
                        {"sandbox": str(session_meta.get("codex_sandbox"))}
                        if session_meta.get("codex_sandbox") else {}
                    ),
                    # The chat's Daybreak switch. A client that is live
                    # already gets a change through set_session_daybreak.
                    **(
                        {"daybreak": True}
                        if session_meta.get("codex_daybreak") is True else {}
                    ),
                    # The chat's Persistent mode (see above). An effort change
                    # builds a new client, so a live client never misses one.
                    **({"persistent": True} if persistent else {}),
                },
            )

            async def _create(spec: SessionSpec) -> AgentClient:
                try:
                    return await backend.create_client(spec)
                except ForkSourceMissingError:
                    if not spec.fork:
                        raise
                    raise await self._fork_source_missing(session_id, fork_from) from None

            # Backends can ask for the tool context during create_client.
            if skill_set is not None:
                self._session_skill_sets[session_id] = skill_set
            try:
                client = await _create(spec)
                if getattr(client, "resume_dropped", False) and strict_resume:
                    # The turn must continue the conversation that the
                    # runtime dropped: no new one starts.
                    unregister_handler(session_id)
                    await self._safe_disconnect(client)
                    raise ContextLostError()
                if getattr(client, "resume_dropped", False):
                    # The backend had to discard the stale native id (codex
                    # resume-miss recovery) — clear the persisted column AND
                    # the local variable (mark_active below would otherwise
                    # re-persist the stale id); the fresh id lands at turn end.
                    await self.db.update_session_fields(
                        session_id, {"sdk_session_id": None},
                    )
                    sdk_resume_id = None
                    # The transcript is fresh after all — it needs the preamble.
                    deliver_preamble = static_prompt
                    if fork_from:
                        # A fork whose own conversation is gone branches from
                        # its source again, not from nothing.
                        await self._safe_disconnect(client)
                        is_fork = True
                        fork_last_turn_id = (session or {}).get("fork_source_turn_id") or None
                        spec = dc_replace(
                            spec, resume_native_id=fork_from, fork=True,
                            fork_last_turn_id=fork_last_turn_id,
                        )
                        client = await _create(spec)
                if deliver_preamble:
                    self._pending_preambles[session_id] = build_session_preamble(
                        session_id, source, recalled_memories or None,
                        memory_note=memory_note,
                        code_indexes=code_indexes or None,
                    )
                self.sessions.set_client(session_id, client)
            finally:
                if self.sessions.get_client(session_id) is None:
                    self._session_skill_sets.pop(session_id, None)
            self._client_catalogs[session_id] = catalogs
            self._session_backends[session_id] = backend.name
            # A new runtime: agents it starts take its backend, and only
            # agents it ran can be resumed (SendMessage) on it.
            self._client_gen += 1
            self.agents.on_client_connected(
                session_id, self._client_gen, backend=backend.name,
            )
            if hasattr(client, "set_daybreak"):
                # A rebuild lets go of the session's lock, so the chat's
                # Daybreak switch can have changed since this build read the
                # row. The client is registered now: a change from here on
                # finds it, and an earlier one is in the row.
                await self._apply_daybreak(
                    client, self._row_metadata(await self.db.get_session(session_id)),
                )

            # Stamp the sticky backend on first client build.
            if not (session or {}).get("backend"):
                await self.db.update_session_fields(
                    session_id, {"backend": backend.name},
                )

            # Watch the stream between runs so autonomous runtime turns
            # (background task completions, Monitor events) stream to the
            # UI instead of buffering invisibly. Claude-only capability.
            if backend.capabilities.supports_idle_stream:
                self._start_idle_watcher(session_id, client, source)

            # Record connected_at and the resolved model
            resolved_model = getattr(client, "model", "") or requested_model
            self._session_models[session_id] = resolved_model
            self._session_efforts[session_id] = requested_effort
            self._session_windows[session_id] = context_window
            now = datetime.now(timezone.utc).isoformat()
            connected_at = session.get("connected_at") if session and sdk_resume_id else now
            await self.sessions.mark_active(
                session_id,
                # The resume target of a fork is its source, not its own id:
                # the fork's own id comes from the runtime.
                sdk_session_id=None if is_fork else sdk_resume_id,
                connected_at=connected_at,
            )
            await self.db.update_session_fields(session_id, {"model": resolved_model})

            # The cost counter of a new runtime process starts at zero for a
            # new conversation. For a conversation that the process resumes
            # or forks from, it starts at the cost that the runtime saved
            # for that conversation. Store the baseline for that start, so
            # that the first turn's delta does not hold the cost of earlier
            # turns again (claude-only; codex reports per-turn cost).
            if backend.capabilities.cost_is_cumulative:
                await self._set_cost_baseline(
                    session_id,
                    await self._cost_counter_start(
                        backend, fork_from if is_fork else sdk_resume_id,
                        session_cwd,
                    ),
                    same_conversation=(
                        bool(sdk_resume_id) and not is_fork and not fork_written
                    ),
                )

            logger.info(
                "Created persistent %s client for session %s%s",
                backend.name, session_id,
                " (forked)" if is_fork or fork_written else
                " (resumed)" if sdk_resume_id else "",
            )
            return client

    async def _write_fork_conversation(
        self, backend: AgentBackend, native_id: str, turn_id: str | None,
        cwd: str,
    ) -> str | None:
        """Return the id of the conversation that the backend wrote for a
        fork of *native_id* at the turn *turn_id*, or None when the runtime
        branches at that turn itself
        (``AgentBackend.write_fork_conversation``).

        A failure is logged and taken as None: the runtime then gets the
        fork, and reports what it cannot do.
        """
        write = getattr(backend, "write_fork_conversation", None)
        if not turn_id or write is None:
            return None
        try:
            own_id = await asyncio.to_thread(write, native_id, turn_id, cwd)
        except Exception as e:
            logger.warning(
                "Failed to write the conversation of a fork of %s at turn "
                "%s: %s", native_id[:12], turn_id[:12], e,
            )
            return None
        return own_id if isinstance(own_id, str) and own_id else None

    async def _fork_source_missing(
        self, session_id: str, fork_from: str,
    ) -> ForkSourceMissingError:
        """The error for a fork whose source conversation is gone. Removes
        the fork source first, so that the next message starts a new
        conversation instead of failing again."""
        logger.warning(
            "Session %s: fork source %s is missing; the fork source is removed",
            session_id, fork_from[:12],
        )
        await self._clear_fork_source(session_id)
        return ForkSourceMissingError(
            "The conversation that this fork branches from no longer exists, "
            "so the agent does not have the copied messages. Your next "
            "message starts a new conversation without them."
        )

    async def _clear_fork_source(self, session_id: str) -> None:
        await self.db.update_session_fields(session_id, {
            "fork_source_native_id": None, "fork_source_turn_id": None,
        })
        self._fork_sources.pop(session_id, None)

    def _wire_interaction_hooks(
        self, session_id: str, handler: InteractiveToolHandler,
    ) -> None:
        """Let a session's interaction hub name the sub-agent that asks a
        question and mark it waiting for an answer (attention
        ``needs_input``) until the pause ends, and summarize each plan that
        waits for a decision."""
        handler.describe_agent = (
            lambda task_id: self.agents.describe_task(session_id, task_id)
        )
        handler.on_agent_interaction = (
            lambda task_id, pending: self.agents.on_interaction(session_id, task_id, pending)
        )
        handler.on_plan_pending = (
            lambda interaction_id, tool_input: self._schedule_plan_summary(
                session_id, interaction_id, tool_input,
            )
        )

    def _schedule_plan_summary(
        self, session_id: str, interaction_id: str, tool_input: dict,
    ) -> None:
        """Summarize the plan an ``ExitPlanMode`` pause waits on, in the
        background (the pause never waits for it), then broadcast the
        ``plan_summary`` event."""
        plan = tool_input.get("plan") if isinstance(tool_input, dict) else None
        task = asyncio.create_task(self._broadcast_plan_summary(
            session_id, interaction_id, plan if isinstance(plan, str) else "",
        ))
        self._plan_summary_tasks.add(task)

        def _done(t: asyncio.Task) -> None:
            self._plan_summary_tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                logger.warning(
                    "Plan summary for session %s was not sent: %s",
                    session_id, t.exception(),
                )

        task.add_done_callback(_done)

    async def _broadcast_plan_summary(
        self, session_id: str, interaction_id: str, plan_text: str,
    ) -> None:
        """``plan_summary`` on the session channel, as the ``interaction``
        event is: the same broadcaster, so a running turn's buffer replays it
        to a client that reconnects. ``unavailable`` with no bullets when no
        summary could be made (an empty plan never reaches the model)."""
        try:
            bullets = await summarize_plan(
                self.config, plan_text,
                label=f"session {session_id} (interaction {interaction_id[:8]})",
            )
        except Exception:  # noqa: BLE001 — the card falls back to the plan's first lines
            logger.warning("Plan summary failed for session %s", session_id, exc_info=True)
            bullets = None
        await broadcaster.broadcast(session_id, {
            "type": "plan_summary",
            "session_id": session_id,
            "interaction_id": interaction_id,
            "bullets": bullets or [],
            "status": "ok" if bullets else "unavailable",
        })

    async def _cost_counter_start(
        self, backend: AgentBackend, native_id: str | None, cwd: str,
    ) -> float:
        """Return the value at which the cost counter of a new client
        starts: zero for a new conversation, and what the backend reports
        for the conversation *native_id* that the client resumes or forks
        from (``AgentBackend.cost_counter_start``).

        Accounting must never break a turn, so a failure is logged and the
        counter is taken to start at zero.
        """
        read = getattr(backend, "cost_counter_start", None)
        if not native_id or read is None:
            return 0.0
        try:
            start = await asyncio.to_thread(read, native_id, cwd)
        except Exception as e:
            logger.warning(
                "Failed to read the cost counter start of %s: %s",
                native_id[:12], e,
            )
            return 0.0
        if isinstance(start, bool) or not isinstance(start, (int, float)):
            return 0.0
        return float(start) if start > 0 and start != float("inf") else 0.0

    async def _set_cost_baseline(
        self, session_id: str, start: float, *, same_conversation: bool = False,
    ) -> None:
        """Store the SDK cumulative-cost baseline for a session.

        Called right after a new CLI client is created, with the value
        *start* at which the new process starts ``total_cost_usd``. The
        first turn's cost is the difference to the baseline (see
        compute_turn_cost in nerve.db.usage).

        The baseline is *start*. A client that resumes the session's own
        conversation (*same_conversation*) keeps a stored value that is
        lower: the previous process then spent after the last result that
        the engine recorded (a turn that was stopped, for example), and
        that spend goes to the next turn, as it does within one process.
        A stored value that is higher is not kept: the previous process
        was killed and did not save its total.

        Re-reads the session row so concurrent metadata writers are not
        clobbered; accounting must never break a turn, so failures are
        logged and swallowed.
        """
        try:
            session = await self.db.get_session(session_id)
            if not session:
                return
            meta = json.loads(session.get("metadata") or "{}")
            stored = meta.get("_sdk_cumulative_cost") or 0
            baseline = (
                min(stored, start) if same_conversation and stored > 0
                else start
            )
            if stored != baseline:
                meta["_sdk_cumulative_cost"] = baseline
                await self.db.update_session_metadata(session_id, meta)
        except Exception as e:
            logger.warning(
                "Failed to set cost baseline for %s: %s", session_id, e,
            )

    async def _discard_client(
        self, session_id: str, clear_resume: bool = False,
        background_memorize: bool = False,
        *, reason: str = "process_ended",
    ) -> None:
        """Disconnect and remove a client.

        Args:
            clear_resume: If True, clear sdk_session_id (e.g., on error).
                         If False, keep it for future resume (e.g., on stop).
            background_memorize: If True, schedule memorization as a
                background task instead of awaiting it inline.
                Memorization queues on a global lock, so awaiting it here
                blocks the caller for the whole queue wait — for cron runs
                that kept the run log "running" (and APScheduler skipping
                subsequent fires) long after the agent turn had finished.
            reason: Why the runtime goes away (``remove_client`` reason):
                agents still running on it end as interrupted with it.
        """
        self._stop_idle_watcher(session_id)
        if background_memorize:
            await self.schedule_memorize(session_id)
        else:
            await self._memorize_session(session_id)
        client = self.sessions.remove_client(session_id, reason=reason)
        self._session_backends.pop(session_id, None)
        self._session_models.pop(session_id, None)
        self._session_efforts.pop(session_id, None)
        self._session_windows.pop(session_id, None)
        self._turn_clocks.pop(session_id, None)
        unregister_handler(session_id)

        if clear_resume:
            await self.sessions.mark_error(session_id, "client_discarded")
        else:
            await self.sessions.mark_idle(session_id, preserve_sdk_id=True)

        if client:
            await self._safe_disconnect(client)
            logger.info(
                "Discarded client for session %s (clear_resume=%s)",
                session_id, clear_resume,
            )

    # ------------------------------------------------------------------ #
    #  Drain                                                               #
    # ------------------------------------------------------------------ #

    # How often drain() checks for running turns (seconds).
    _DRAIN_POLL_SECONDS = 0.5

    @property
    def accepting_turns(self) -> bool:
        """False after stop_accepting_turns(). Schedulers read this to skip work."""
        return self._accepting_turns

    def stop_accepting_turns(self) -> None:
        """Make run() refuse every new turn, and end the side questions that
        run. Running turns continue."""
        if self._accepting_turns:
            self._accepting_turns = False
            for task in [t for tasks in self._side_questions.values() for t in tasks]:
                task.cancel()
            logger.info("Engine no longer accepts new turns")

    async def drain(self, timeout: float) -> bool:
        """Stop accepting new turns, then wait for the running turns to end.

        Returns True when no turn is running, or False if ``timeout``
        seconds pass first. This does not stop the turns that are still
        running.
        """
        self.stop_accepting_turns()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        running = self.sessions.get_running_ids()
        if not running:
            return True
        logger.info(
            "Drain: waiting up to %ss for %d running turn(s): %s",
            timeout, len(running), ", ".join(sorted(running)),
        )
        while running:
            remaining = deadline - loop.time()
            if remaining <= 0:
                logger.warning(
                    "Drain: %d turn(s) still running after %ss: %s",
                    len(running), timeout, ", ".join(sorted(running)),
                )
                return False
            await asyncio.sleep(min(self._DRAIN_POLL_SECONDS, remaining))
            running = self.sessions.get_running_ids()
        logger.info("Drain: all running turns ended")
        return True

    async def _refuse_turn(
        self,
        session_id: str,
        *,
        entry: QueuedTurn | None = None,
        client_msg_id: str | None = None,
        error: RuntimeError | None = None,
        listener: TurnListener | None = None,
    ) -> None:
        """Tell the session's clients that run() refused the turn, then raise
        ``error`` (default :class:`NotAcceptingTurnsError`). The error event
        says why.

        A run that has a queue entry or a ``client_msg_id`` is reported in
        ``queue_update`` with the reason ``refused``. The caller removes the
        entry from the queue first.

        ``listener``: the listener of a run that does not hold the run lock,
        so that it is not on the session's channel. It gets the error event
        directly.
        """
        if entry is not None or client_msg_id:
            await self._emit_queue_update(session_id, removed=[{
                "queue_id": entry.queue_id if entry is not None else None,
                "client_msg_id": client_msg_id, "reason": "refused",
            }])
        error = error or NotAcceptingTurnsError()
        await broadcaster.broadcast_error(session_id, str(error))
        if listener is not None:
            try:
                await listener.callback(session_id, {
                    "type": "error", "session_id": session_id, "error": str(error),
                })
            except Exception as e:  # noqa: BLE001 (as in broadcast: the refusal goes on)
                logger.warning("Refusal to %s failed: %s", listener.listener_id, e)
        raise error

    # ------------------------------------------------------------------ #
    #  Public API: run, stop, fork, resume                                 #
    # ------------------------------------------------------------------ #

    def register_task(self, session_id: str, task: asyncio.Task) -> None:
        """Register a running asyncio.Task for a session (enables stop)."""
        self.sessions.register_task(session_id, task)

    def add_stop_listener(self, callback: Any) -> None:
        """Register an async callback invoked (with the session_id) at the
        START of every :meth:`stop_session`, before the engine interrupts
        anything. Lets run-lifecycle owners (workflow runs) CAS their state
        terminal *before* the stop lands — ``engine.run`` swallows both the
        graceful interrupt and the hard cancel, so callers cannot otherwise
        distinguish "stopped" from "completed". The callback also receives
        the stop's ``attribution``: who asked for the stop, and for whom."""
        self._stop_listeners.append(callback)

    @contextlib.contextmanager
    def watch_turns(self, session_id: str) -> Iterator[TurnWatch]:
        """Record how each persisted turn of ``session_id`` ends while the block runs.

        For a caller that owns the whole session: autonomous (background-
        continuation) turns end outside any ``run()``. The latest one wins.
        """
        watch = TurnWatch()
        self._turn_watches.setdefault(session_id, []).append(watch)
        try:
            yield watch
        finally:
            watches = self._turn_watches.get(session_id, [])
            watches.remove(watch)
            if not watches:
                self._turn_watches.pop(session_id, None)

    def _end_turn(self, session_id: str, outcome: TurnOutcome) -> TurnOutcome:
        for watch in self._turn_watches.get(session_id, ()):
            watch.outcome = outcome
        # A turn that ended before its usage was recorded (stopped, failed)
        # leaves no estimate behind.
        live = getattr(self, "_live_usage", None)
        if live is not None:
            live.pop(session_id, None)
        return outcome

    def _drop_live_usage(self, session_id: str) -> None:
        """A turn that ended has no running estimate any more."""
        live = getattr(self, "_live_usage", None)
        if live is not None:
            live.pop(session_id, None)

    async def _run_stop_listeners(
        self, session_id: str, attribution: Attribution,
    ) -> None:
        for cb in self._stop_listeners:
            try:
                await cb(session_id, attribution)
            except Exception:  # noqa: BLE001 — listeners never block a stop
                logger.exception("stop listener failed for %s", session_id)

    async def _log_stop_event(
        self, session_id: str, event_type: str, details: dict,
        attribution: Attribution,
    ) -> None:
        try:
            await self.db.log_session_event(
                session_id, event_type, details, attribution=attribution,
            )
        except Exception:  # noqa: BLE001 (the record never fails a stop)
            logger.exception("%s event failed for %s", event_type, session_id)

    @staticmethod
    def _shell_count(records: list) -> int:
        return sum(1 for r in records if r.kind in ("shell", "monitor"))

    async def stop_turn(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
        force: bool = False, confirm_kill_background: bool = False,
    ) -> dict:
        """Stop the orchestrator's current turn; background agents keep running.

        The red button, Esc, the WebSocket ``stop`` and channel ``/stop``.
        Returns the ``StopTurnResult``: ``turn`` is ``stopped`` (the turn
        ended), ``not_running`` (no turn: no interrupt is sent, an interrupt
        would end background agents on a runtime without the per-task stop
        affordance), ``killed`` (cancelled; only when no agent is live, or
        ``force``), ``not_stopped`` (the turn did not end in 5 s and live
        agents would die with a hard cancel: ``would_end`` lists them) or
        ``needs_confirmation`` (the runtime cannot spare background agents:
        nothing was sent, ``would_end`` lists what the stop would end).

        A stop that reached work records ``stop_requested`` with
        ``attribution`` (who asked, for whom) and details ``{"scope",
        "outcome", "live_agents"}``; two people who ask at the same time are
        two events.
        """
        await self.agents.ensure_loaded(session_id)

        def _state() -> tuple[list, bool, bool, list]:
            live = self.agents.live(session_id)
            has_turn = self.sessions.turn_task(session_id) is not None
            client = self.sessions.get_client(session_id)
            spares = bool(
                client is not None
                and getattr(client, "interrupt_spares_background", False),
            )
            killable = (
                [r for r in live if r.kind in ("agent", "workflow") and r.background]
                if has_turn else []
            )
            return live, has_turn, spares, killable

        live, has_turn, spares, killable = _state()
        if killable and not spares and not (confirm_kill_background or force):
            # Degraded runtime: an interrupt would end these agents. Ask, and
            # send nothing (stop listeners included: a workflow's listener
            # kills its run).
            return {
                "scope": "turn", "turn": "needs_confirmation",
                "would_end": [agent_brief(r) for r in killable],
                "shell_count": self._shell_count(live),
            }
        # A message sent from now on waits for the stopped turn.
        self._close_steering(session_id, stop=True)
        await self._run_stop_listeners(session_id, attribution)
        live, has_turn, spares, killable = _state()
        had_work = self.sessions.has_running_work(session_id)
        if has_turn:
            # Unblock pending interactive prompts so the turn can end.
            handler = get_handler(session_id)
            if handler:
                handler.cancel_all()
            self.agents.note_turn_stop(
                session_id, kills_background=bool(killable) and not spares,
            )
        lock = self._session_locks.get(session_id)
        # The lock stays held while runs are queued (_pass_run_lock hands it
        # over), so a queued run always counts as behind the lock.
        outcome = await self.sessions.interrupt_turn(
            session_id,
            allow_hard_cancel=force or not live,
            lock_held=bool(lock is not None and lock.locked()),
            wait_s=self._STOP_WAIT_SECONDS,
        )
        if had_work:
            await self._log_stop_event(
                session_id, "stop_requested",
                {"scope": "turn", "outcome": outcome, "live_agents": len(live)},
                attribution,
            )
        if outcome == "not_stopped":
            return {
                "scope": "turn", "turn": "not_stopped",
                "would_end": [agent_brief(r) for r in live],
                "shell_count": self._shell_count(live),
            }
        return {"scope": "turn", "turn": outcome, "would_end": [], "shell_count": 0}

    async def stop_session(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Stop the session's turn (legacy callers: the WebSocket ``stop``
        message, a channel's ``/new`` stopping the previous session, workflow
        kills). Background agents keep running:
        this is :meth:`stop_turn` without confirmation. Returns whether a
        turn was stopped or cancelled."""
        result = await self.stop_turn(session_id, attribution=attribution)
        return result["turn"] in ("stopped", "killed")

    async def stop_agent(
        self, session_id: str, agent_id: str, *,
        attribution: Attribution = UNATTRIBUTED, cascade: bool = True,
    ) -> tuple[dict, list[str]]:
        """Stop one agent (and, with ``cascade``, the agents it started,
        deepest first) through the runtime's per-task stop.

        Takes no run lock, runs no stop listener and sends no interrupt: the
        turn and every other agent keep going. Returns ``(view, stopping)``:
        the record's ``AgentView`` and the ids now stopping (empty when it had
        ended already). The records settle as ``stopped(user)`` when the
        runtime confirms; without a confirmation in ``stop_confirm_seconds``
        the record is flagged ``stop_unconfirmed``. A record whose task id is
        not known yet is stopped as soon as the id binds.

        Raises :class:`AgentNotFound`, :class:`NoRuntime` (the session has no
        live runtime: its records are reconciled to ``interrupted``) or
        :class:`Unsupported` (the runtime cannot stop one task).
        """
        await self.agents.ensure_loaded(session_id)
        rec = self.agents.get(session_id, agent_id)
        if rec is None:
            owner = await self.agents.owner_session(agent_id)
            raise AgentNotFound(
                agent_id,
                owner_session_id=owner if owner and owner != session_id else None,
            )
        if rec.terminal:
            return self.agents.to_view(rec), []
        client = self.sessions.get_client(session_id)
        if client is None:
            # Nothing runs the agent any more: settle it.
            self.agents.on_client_gone(session_id, "process_ended")
            raise NoRuntime("The session's runtime is not running")
        if not getattr(client, "supports_task_stop", False):
            raise Unsupported("This runtime cannot stop one agent")
        targets = self.agents.plan_stop(session_id, agent_id, cascade=cascade)
        self.agents.mark_stopping(
            session_id, targets, scope="user", attribution=attribution,
        )
        for target in targets:
            if not target.task_id:
                continue  # stopped when task_started binds the id
            try:
                await client.stop_task(target.task_id)
            except TransportDiedError:
                self.agents.on_client_gone(session_id, "process_ended")
                raise NoRuntime("The session's runtime went away")
            except Exception as e:  # noqa: BLE001 — the sweeper flags it unconfirmed
                logger.warning(
                    "stop_task %s failed for %s: %s", target.task_id, session_id, e,
                )
        await self._log_stop_event(
            session_id, "agent_stop_requested",
            {
                "agent_ids": [t.id for t in targets],
                "task_ids": [t.task_id for t in targets if t.task_id],
                "cascade": bool(cascade),
            },
            attribution,
        )
        return self.agents.to_view(rec), [t.id for t in targets]

    async def background_tasks(
        self, session_id: str, *, tool_use_id: str | None = None,
        attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Move running foreground work to the background: the call
        ``tool_use_id`` names (a Bash call or a sub-agent of the turn), or
        all of it when ``tool_use_id`` is ``None``, as Ctrl+B does in Claude
        Code. The call's tool use returns at once and the turn goes on; the
        work keeps running as a background task and gets its agent record
        from the runtime's task frames.

        Returns ``False`` when no running call has that id (it ended, or it
        never was foreground work). Raises :class:`NoRuntime` (no live
        runtime) or :class:`Unsupported` (the runtime cannot do it, or it
        refused).
        """
        client = self.sessions.get_client(session_id)
        if client is None:
            raise NoRuntime("The session's runtime is not running")
        if not getattr(client, "supports_task_background", False):
            raise Unsupported("This runtime cannot move a running call to the background")
        try:
            moved = await client.background_tasks(tool_use_id)
        except TransportDiedError:
            self.agents.on_client_gone(session_id, "process_ended")
            raise NoRuntime("The session's runtime went away") from None
        except asyncio.TimeoutError:
            raise Unsupported("The runtime did not answer in time") from None
        except BackendError as e:
            raise Unsupported(str(e)) from None
        await self._log_stop_event(
            session_id, "task_background_requested",
            {"tool_use_id": tool_use_id, "backgrounded": bool(moved)},
            attribution,
        )
        return bool(moved)

    async def stop_all(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
        include_shells: bool = True,
    ) -> dict:
        """Stop every live agent (shells and monitors too unless
        ``include_shells`` is False) and the turn.

        Each agent gets the runtime's per-task stop (deepest first, all at
        once), then the runtime is interrupted with ``cancel_queued`` so task
        notifications it already queued cannot wake the orchestrator into
        relaunching them; a running turn gets 5 s to end and is then
        cancelled. Messages queued in Nerve are not touched. Returns the
        ``StopAllResult``.
        """
        # A message sent from now on waits for the stopped turn.
        self._close_steering(session_id, stop=True)
        await self._run_stop_listeners(session_id, attribution)
        await self.agents.ensure_loaded(session_id)
        live = self.agents.live(session_id)
        targets = [
            r for r in live
            if include_shells or r.kind not in ("shell", "monitor")
        ]
        targets.sort(key=lambda r: (-int(r.depth), r.created_at))
        client = self.sessions.get_client(session_id)
        stopping: list[str] = []
        unsupported: list[str] = []
        if client is None:
            # Nothing runs these records any more: settle them.
            if targets:
                self.agents.on_client_gone(session_id, "process_ended")
        elif getattr(client, "supports_task_stop", False):
            self.agents.mark_stopping(
                session_id, targets, scope="stop_all", attribution=attribution,
            )
            stopping = [t.id for t in targets]
            await asyncio.gather(
                *(self._stop_one_task(session_id, client, t.task_id)
                  for t in targets if t.task_id),
            )
        else:
            unsupported = [t.id for t in targets]

        turn = self.sessions.turn_task(session_id)
        if client is not None:
            try:
                if _accepts_cancel_queued(client):
                    await client.interrupt(cancel_queued=True)
                elif turn is not None:
                    await client.interrupt()
            except Exception as e:  # noqa: BLE001
                logger.warning("stop-all interrupt failed for %s: %s", session_id, e)
        if turn is not None:
            done, _ = await asyncio.wait({turn}, timeout=self._STOP_WAIT_SECONDS)
            if done:
                outcome = "stopped"
            else:
                # Everything is being stopped anyway.
                turn.cancel()
                outcome = "killed"
        else:
            outcome = "not_running"
        await self._log_stop_event(
            session_id, "agents_stop_all_requested",
            {"agent_ids": [t.id for t in targets], "include_shells": bool(include_shells)},
            attribution,
        )
        if client is not None and stopping and _accepts_cancel_queued(client):
            followups: set = self.__dict__.setdefault("_stop_followups", set())
            task = asyncio.create_task(
                self._drop_stop_notifications(session_id, client, stopping),
                name=f"stop-all-followup:{session_id}",
            )
            followups.add(task)
            task.add_done_callback(followups.discard)
        return {
            "scope": "all", "turn": outcome,
            "stopping": stopping, "unsupported": unsupported,
        }

    async def _drop_stop_notifications(
        self, session_id: str, client: Any, agent_ids: list[str],
    ) -> None:
        """Stop all, continued. The runtime queues a stopped agent's
        notification once the agent has really ended, which is often after
        the interrupt above went out; it would wake the orchestrator for a
        turn about the agents just stopped. When they settled (at most
        ``_STOP_ALL_SETTLE_SECONDS``), drop what the runtime queued meanwhile
        and end an autonomous turn it already started for them; a turn of a
        message someone sent since is left alone."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._STOP_ALL_SETTLE_SECONDS
        while loop.time() < deadline:
            records = [self.agents.get(session_id, a) for a in agent_ids]
            if all(r is None or not r.live for r in records):
                break
            await asyncio.sleep(0.1)
        if self.sessions.get_client(session_id) is not client:
            return
        turn = self.sessions.turn_task(session_id)
        if turn is not None and not turn.get_name().startswith("auto-drain:"):
            return
        try:
            await asyncio.wait_for(client.interrupt(cancel_queued=True), timeout=10.0)
        except Exception as e:  # noqa: BLE001
            logger.warning("stop-all follow-up interrupt failed for %s: %s", session_id, e)

    async def _stop_one_task(self, session_id: str, client: Any, task_id: str) -> None:
        try:
            await client.stop_task(task_id)
        except Exception as e:  # noqa: BLE001 — the sweeper flags it unconfirmed
            logger.warning("stop_task %s failed for %s: %s", task_id, session_id, e)

    async def force_stop(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> dict:
        """End the turn by force: cancel it at once (its cancel path discards
        the client), or discard the client when no turn runs. Everything
        still running in the runtime ends with it; its agents end as
        ``interrupted(force_stop)``. Offered only after a stop came back
        ``not_stopped`` or ``needs_confirmation``. Returns the
        ``ForceStopResult``."""
        # A message sent from now on waits for the stopped turn.
        self._close_steering(session_id, stop=True)
        await self._run_stop_listeners(session_id, attribution)
        await self.agents.ensure_loaded(session_id)
        ended = [r.id for r in self.agents.live(session_id)]
        turn = self.sessions.turn_task(session_id)
        if turn is not None:
            turn.cancel()
            outcome = "killed"
        else:
            outcome = "not_running"
            if self.sessions.get_client(session_id) is not None:
                await self._discard_client(
                    session_id, background_memorize=True, reason="force_stop",
                )
        # The runtime is going away (the cancelled turn discards it): its
        # agents end now, not when the cancel path gets to it.
        self.agents.on_client_gone(session_id, "force_stop")
        await self._log_stop_event(
            session_id, "force_stop_requested", {"ended_agent_ids": ended},
            attribution,
        )
        return {"scope": "force", "turn": outcome, "ended": ended}

    def free_turn_slots(self) -> int:
        """How many turns can start now before one waits for a slot
        (``agent.max_concurrent`` minus the turns that hold one)."""
        return self._semaphore._value

    def is_session_running(self, session_id: str) -> bool:
        return self.sessions.is_running(session_id)

    def has_live_background_tasks(self, session_id: str) -> bool:
        """Public passthrough: does the session's CLI still run background
        tasks (run_in_background Bash/Agent/Workflow)? Used by workflow
        runs to defer the terminal 'done' until spend-relevant work ends."""
        return self._has_live_background_tasks(session_id)

    def background_agent_count(self, session_id: str) -> int:
        """How many of the session's agents are live (housekeeping tasks
        excluded) — the sidebar's background count."""
        return self.agents.live_count(session_id)

    async def agent_snapshot(self, session_id: str, *, limit: int = 200) -> dict:
        """The session's ``AgentSnapshot`` (roster, summary, capabilities,
        turn queue), as REST and ``session_status`` send it."""
        snap = await self.agents.snapshot(session_id, limit=limit)
        capabilities = {**snap["capabilities"], "steer": await self._can_steer(session_id)}
        return {
            "session_id": snap["session_id"],
            "agents": snap["agents"],
            "summary": snap["summary"],
            "capabilities": capabilities,
            "foreground": snap["foreground"],
            "queue": self.queue_view(session_id),
            "steering": self.steering_view(session_id),
            "generated_at": snap["generated_at"],
        }

    # ------------------------------------------------------------------ #
    #  Turn queue: runs waiting for the run lock, visible to every client #
    # ------------------------------------------------------------------ #

    def _queue_state(self) -> tuple[dict, dict, dict]:
        """``(queues, started, client_msgs)`` — created on first use, so
        engines built with ``__new__`` (test doubles) work too."""
        d = self.__dict__
        return (
            d.setdefault("_turn_queues", {}),
            d.setdefault("_started_queue_ids", {}),
            d.setdefault("_recent_client_msgs", {}),
        )

    def queue_view(self, session_id: str) -> list[dict]:
        """The session's server-visible turn queue (``QueueEntryView`` list,
        in run order: the first entry runs next). Internal entries never show
        their prompt: they carry a fixed label by source."""
        queues, _started, _msgs = self._queue_state()
        out = []
        for entry in queues.get(session_id, ()):
            if entry.internal:
                preview = _INTERNAL_QUEUE_LABELS.get(entry.source, "Background trigger")
            else:
                preview = entry.content[:_QUEUE_PREVIEW_CHARS]
            out.append({
                "queue_id": entry.queue_id,
                "client_msg_id": entry.client_msg_id,
                "preview": preview,
                "source": entry.source,
                "internal": entry.internal,
                "actor_id": entry.actor_id,
                "created_at": entry.created_at,
            })
        return out

    def _enqueue_turn(
        self, session_id: str, *, content: str, client_msg_id: str | None,
        source: str, internal: bool, actor: Actor | None,
    ) -> QueuedTurn:
        """List a run that waits for the run lock (captures the current task:
        a cancel request cancels it)."""
        queues, _started, _msgs = self._queue_state()
        task = asyncio.current_task()
        assert task is not None
        entry = QueuedTurn(
            queue_id="q_" + secrets.token_hex(4),
            session_id=session_id,
            content=content,
            client_msg_id=client_msg_id,
            source=source,
            internal=internal,
            actor_id=actor.actor_id if actor is not None else None,
            created_at=_iso_now(),
            task=task,
            granted=asyncio.get_running_loop().create_future(),
        )
        queues.setdefault(session_id, []).append(entry)
        return entry

    def _pass_run_lock(self, session_id: str, lock: asyncio.Lock) -> None:
        """Give the held run lock to the first run in the session's queue, or
        release it when no run waits. The lock stays held across the
        handover, so no new run and no idle drain can take it in between.
        Every holder of the run lock releases it here."""
        queues, _started, _msgs = self._queue_state()
        for entry in list(queues.get(session_id, ())):
            if entry.granted.done():
                continue  # cancelled while it waited; its run dequeues it
            self._dequeue_turn(session_id, entry, started=True)
            entry.granted.set_result(None)
            return
        lock.release()

    @contextlib.asynccontextmanager
    async def _holding_run_lock(self, session_id: str, lock: asyncio.Lock):
        """Hold the session's run lock for work that is not a run (an idle
        drain, a client reap), then pass it to the queue."""
        await lock.acquire()
        try:
            yield
        finally:
            self._pass_run_lock(session_id, lock)

    def _add_turn_listener(self, session_id: str, listener: TurnListener) -> None:
        """Put the listener of the run that holds the run lock on the session's channel."""
        self._turn_listeners[session_id] = listener
        broadcaster.add_listener(session_id, listener)

    def _remove_turn_listener(self, session_id: str, listener: TurnListener) -> None:
        """Take the run's listener off the session's channel. No await: the
        run calls it in its ``finally``, just before the run lock goes to the
        next run."""
        if self._turn_listeners.get(session_id) is listener:
            del self._turn_listeners[session_id]
        broadcaster.remove_listener(session_id, listener)

    @contextlib.contextmanager
    def _turn_listener_off(self, session_id: str) -> Iterator[None]:
        """Keep the listener of the run that holds the run lock off the
        session's channel for the block. A drain of autonomous turns runs in
        the block: those turns are not the run's turn, and their reply goes
        where the reply of the idle watcher's autonomous turns goes."""
        listener = self._turn_listeners.get(session_id)
        if listener is None:
            yield
            return
        broadcaster.remove_listener(session_id, listener)
        try:
            yield
        finally:
            if self._turn_listeners.get(session_id) is listener:
                broadcaster.add_listener(session_id, listener)

    async def reorder_queue(self, session_id: str, queue_ids: list[str]) -> list[dict]:
        """Put the session's queued runs in the order of ``queue_ids``; the
        first one runs next. Ids that are not queued any more (the run started
        or was cancelled meanwhile) are skipped. Queued runs that the list does
        not name keep their order, after the named ones. Returns the queue view
        that went to every client in ``queue_update``."""
        queues, _started, _msgs = self._queue_state()
        queue = queues.get(session_id)
        if queue:
            rank: dict[str, int] = {}
            for position, queue_id in enumerate(queue_ids):
                rank.setdefault(queue_id, position)
            # A stable sort: entries with the same rank keep their order.
            queue.sort(key=lambda entry: rank.get(entry.queue_id, len(queue_ids)))
        return await self._emit_queue_update(session_id)

    def _dequeue_turn(
        self, session_id: str, entry: QueuedTurn, *, started: bool = False,
    ) -> None:
        queues, started_ids, _msgs = self._queue_state()
        queue = queues.get(session_id)
        if queue is not None:
            with contextlib.suppress(ValueError):
                queue.remove(entry)
            if not queue:
                queues.pop(session_id, None)
        if started:
            # Remembered so a late cancel request answers "already started"
            # rather than "not found".
            recent = started_ids.setdefault(session_id, OrderedDict())
            recent[entry.queue_id] = True
            while len(recent) > _RECENT_IDS_KEPT:
                recent.popitem(last=False)

    def _is_duplicate_client_msg(self, session_id: str, client_msg_id: str) -> bool:
        """Whether this ``client_msg_id`` was already seen for the session
        (the last 64 ids within 10 minutes); records it otherwise. A client
        that retries a send after a dropped socket must not run it twice."""
        return self.client_msg_seen(session_id, client_msg_id, record=True)

    def client_msg_seen(
        self, session_id: str, client_msg_id: str, *, record: bool = False,
    ) -> bool:
        """Whether a run of the session took this ``client_msg_id`` (the last
        64 ids within 10 minutes). A run with an ID that was taken runs
        nothing. With ``record``, an ID that was not taken is taken now."""
        _queues, _started, msgs = self._queue_state()
        seen: OrderedDict = msgs.setdefault(session_id, OrderedDict())
        now = time.monotonic()
        while seen:
            oldest_id, at = next(iter(seen.items()))
            if now - at <= _CLIENT_MSG_TTL_SECONDS:
                break
            seen.pop(oldest_id)
        if client_msg_id in seen:
            return True
        if not record:
            return False
        seen[client_msg_id] = now
        while len(seen) > _RECENT_IDS_KEPT:
            seen.popitem(last=False)
        return False

    async def _emit_queue_update(
        self, session_id: str, *, removed: list[dict] | None = None,
    ) -> list[dict]:
        """Broadcast ``queue_update``: the full queue, plus what just left it
        (``started`` / ``cancelled`` / ``duplicate``). Never buffered for turn
        replay: a reconnecting client gets the queue from its snapshot.

        The updates of one session go out one at a time, and each one reads
        the queue only when it goes out. So a slow listener cannot make a
        client get an older queue after a newer one. Returns the queue that
        was sent."""
        locks = self.__dict__.setdefault("_queue_emit_locks", {})
        async with locks.setdefault(session_id, asyncio.Lock()):
            queue = self.queue_view(session_id)
            message: dict[str, Any] = {
                "type": "queue_update",
                "session_id": session_id,
                "queue": queue,
                "steering": self.steering_view(session_id),
            }
            if removed:
                message["removed"] = removed
            try:
                await broadcaster.broadcast(session_id, message, buffer=False)
            except Exception:  # noqa: BLE001 (the queue never breaks a run)
                logger.debug("queue_update broadcast failed for %s", session_id, exc_info=True)
        return queue

    def cancel_queued_turn(
        self, session_id: str, queue_id: str, *, actor: Actor | None,
    ) -> QueuedTurn:
        """Cancel a queued message before it runs. Only its own sender may:
        relays and internal turns can never be cancelled from a client.

        Raises :class:`QueueEntryNotFound`, :class:`AlreadyStarted` (it holds
        the run lock now: it is the turn) or :class:`NotOwner`. The cancelled
        run returns ``""`` and persists nothing.
        """
        queues, started_ids, _msgs = self._queue_state()
        entry = next(
            (e for e in queues.get(session_id, ()) if e.queue_id == queue_id), None,
        )
        if entry is None:
            if queue_id in started_ids.get(session_id, ()):
                raise AlreadyStarted("The message is already running")
            raise QueueEntryNotFound("No such queued message")
        if entry.actor_id is None or entry.actor_id != getattr(actor, "actor_id", None):
            raise NotOwner("Only its sender can cancel a queued message")
        if not entry.cancelled_by_request:
            entry.cancelled_by_request = True
            entry.task.cancel()
        return entry

    # ------------------------------------------------------------------ #
    #  Steering: a message into the running turn                          #
    # ------------------------------------------------------------------ #

    def _steer_state(self) -> tuple[dict, dict]:
        """``(targets, pending)``: the client of each session whose running
        turn takes steered messages (from ``start_turn`` to the end of the
        turn), and each session's :class:`_Steer` list in send order. Created
        on first use, so engines built with ``__new__`` (test doubles) work
        too."""
        d = self.__dict__
        return d.setdefault("_steer_targets", {}), d.setdefault("_pending_steers", {})

    def steering_view(self, session_id: str) -> list[dict]:
        """The session's steered messages that the model has not read yet,
        in send order (``SteeringEntryView`` list)."""
        _targets, pending = self._steer_state()
        return [
            {
                "client_msg_id": s.client_msg_id,
                "preview": s.content[:_QUEUE_PREVIEW_CHARS],
                "source": s.origin or s.source,
                "actor_id": s.actor.actor_id if s.actor is not None else None,
                "created_at": s.created_at,
            }
            for s in pending.get(session_id, ())
        ]

    def _open_steering(self, session_id: str, client: Any) -> None:
        """The running turn of ``client`` takes steered messages from now on
        (its ``start_turn`` returned). Only a client that can steer, and not
        a turn that a stop reached already (it can come during
        ``start_turn``). The caller opens it only for a turn whose reply goes
        to the chat only (``_run_recorded``)."""
        if not getattr(client, "supports_steer", False):
            return
        if self.__dict__.get("_steer_stopped", {}).get(session_id) is asyncio.current_task():
            return
        self._steer_state()[0][session_id] = client
        windows = self.__dict__.setdefault("_steer_windows", {})
        self.__dict__["_steer_window_seq"] = self.__dict__.get("_steer_window_seq", 0) + 1
        windows[session_id] = self.__dict__["_steer_window_seq"]

    async def _is_web_chat(self, session_id: str) -> bool:
        """Whether the session is a chat of the web UI. That is the surface
        of the session, not where one of its turns came from."""
        session = await self.db.get_session(session_id)
        return bool(session) and session.get("source") == "web"

    def steer_window(self, session_id: str) -> int | None:
        """The id of the session's open steering window (one turn attempt
        that takes steered messages), or ``None``. The WebSocket takes it when
        a message arrives: the message goes only into that attempt
        (``run(steer_window=...)``), not into one that starts later."""
        if self._steer_state()[0].get(session_id) is None:
            return None
        return self.__dict__.get("_steer_windows", {}).get(session_id)

    def _close_steering(self, session_id: str, *, stop: bool = False) -> None:
        """No more steered messages into the running turn: a stop started
        (``stop``: also for the rest of the turn), or the turn ends. A message
        sent from now on is queued."""
        self._steer_state()[0].pop(session_id, None)
        if stop:
            turn = self.sessions.turn_task(session_id)
            if turn is not None:
                self.__dict__.setdefault("_steer_stopped", {})[session_id] = turn

    async def _end_steering(self, session_id: str, *, run_ended: bool) -> None:
        """The turn (or, with ``run_ended`` False, one attempt of it: a crash
        retry) ended: close steering, and queue each steered message that the
        runtime took but the model did not read (Codex drops such input when
        a turn is interrupted). Stop does not touch queued messages, so such
        a message runs after the turn, as a queued one. A steer whose request
        has not returned yet is marked: :meth:`_try_steer` queues it when the
        runtime took it. The stop mark of the turn ends with the run only."""
        self._close_steering(session_id)
        if run_ended:
            self.__dict__.get("_steer_stopped", {}).pop(session_id, None)
        _targets, pending = self._steer_state()
        for steer in pending.get(session_id, ()):
            steer.turn_over = True
        # The model has the ones whose delivery reached the client but not
        # the engine (the turn's consumer stopped first): never queued again.
        for steer in self._take_arrived_steers(session_id):
            logger.warning(
                "Session %s: a steered message reached the runtime after its "
                "turn was read; not stored in the transcript", session_id,
            )
        left = [s for s in pending.get(session_id, ()) if s.accepted]
        if left:
            self._requeue_steers(session_id, left)
            await self._emit_queue_update(session_id)

    def _take_arrived_steers(self, session_id: str) -> list[_Steer]:
        """The pending steers of the session that the model has but whose
        ``SteerDelivered`` the engine did not process (``arrived_steers`` of
        the client they went to). They leave the pending list as delivered."""
        _targets, pending = self._steer_state()
        listed = pending.get(session_id, [])
        arrived: list[_Steer] = []
        for steer in list(listed):
            report = getattr(steer.client, "arrived_steers", None)
            try:
                ids = report() if callable(report) else set()
            except Exception:  # noqa: BLE001 (no report: not arrived)
                ids = set()
            if steer.client_msg_id in ids and not steer.delivered:
                steer.delivered = True
                listed.remove(steer)
                arrived.append(steer)
        if not listed:
            pending.pop(session_id, None)
        return arrived

    def _requeue_steers(self, session_id: str, steers: list[_Steer]) -> None:
        """Run each steered message as a queued message, in send order."""
        _targets, pending = self._steer_state()
        listed = pending.get(session_id, [])
        tasks = self.__dict__.setdefault("_requeue_tasks", set())
        for steer in steers:
            with contextlib.suppress(ValueError):
                listed.remove(steer)
            logger.info(
                "Session %s: a steered message was not read in its turn; queued",
                session_id,
            )
            task = asyncio.create_task(self._run_requeued(session_id, steer))
            tasks.add(task)
            task.add_done_callback(self._requeue_done)
        if not listed:
            pending.pop(session_id, None)

    async def _run_requeued(self, session_id: str, steer: _Steer) -> TurnResult:
        with turn_options(note=steer.note):
            return await self._run_turn(
                session_id, steer.content, steer.source, steer.channel,
                steer.model, images=steer.images, image_refs=steer.image_refs,
                actor=steer.actor, client_msg_id=steer.client_msg_id,
                origin=steer.origin, requeued=True,
            )

    def _requeue_done(self, task: asyncio.Task) -> None:
        self.__dict__.get("_requeue_tasks", set()).discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.warning("A queued steered message failed: %s", task.exception())

    async def _try_steer(
        self,
        session_id: str,
        user_message: str,
        *,
        source: str,
        channel: str | None,
        origin: str | None,
        model: str | None,
        images: list[dict[str, Any]] | None,
        image_refs: list[dict[str, Any]] | None,
        actor: Actor | None,
        client_msg_id: str | None,
        steer_window: int | None = None,
    ) -> bool:
        """Send the message into the session's running turn. With
        ``steer_window``, only into that steering window. ``True``: the
        runtime took it, and it is listed as ``steering`` until the model
        reads it. ``False``: no turn that takes it (none, a compact, a stop
        that started, a client that cannot steer) or the runtime refused it;
        the caller queues the message."""
        targets, pending = self._steer_state()
        client = targets.get(session_id)
        if (
            client is None
            or self.sessions.get_client(session_id) is not client
            or not self._accepting_turns
            or self.sessions.closing_reason(session_id)
            or (steer_window is not None and self.steer_window(session_id) != steer_window)
        ):
            return False
        steer = _Steer(
            client_msg_id=client_msg_id or "steer_" + secrets.token_hex(6),
            content=user_message,
            db_text=_user_db_text(user_message, images),
            source=source,
            channel=channel,
            origin=origin,
            model=model,
            images=images,
            image_refs=image_refs,
            actor=actor,
            created_at=_iso_now(),
            client=client,
            note=_current_turn_options().note,
        )
        # Listed before the request: the runtime can deliver it before the
        # request returns.
        pending.setdefault(session_id, []).append(steer)
        text = self._with_time_note(
            user_message, images, sender=web_sender_name(actor, channel),
        )
        turn = TurnInput(
            text="\n\n".join(part for part in (text, steer.note) if part), images=images,
        )
        try:
            taken = await client.steer(turn, steer.client_msg_id)
        except Exception as e:  # noqa: BLE001 (a refused steer queues the message)
            logger.warning("Steer failed for session %s: %s", session_id, e)
            taken = False
        listed = pending.get(session_id, [])
        if not taken and not steer.delivered:
            with contextlib.suppress(ValueError):
                listed.remove(steer)
            if not listed:
                pending.pop(session_id, None)
            return False
        steer.accepted = True
        if steer in listed:
            if steer.turn_over:
                # The turn ended while the request ran: its end did not
                # queue this one.
                self._requeue_steers(session_id, [steer])
            await self._emit_queue_update(session_id)
        return True

    async def _can_steer(self, session_id: str) -> bool:
        """Whether a message can go into a turn of the session: from the
        live client, else from the backend that the session's turns run on
        (also before its first client, which a new chat has not yet)."""
        client = self.sessions.get_client(session_id)
        if client is not None:
            return bool(getattr(client, "supports_steer", False))
        try:
            session = await self.db.get_session(session_id)
            backend = self._backend_for(session, (session or {}).get("source") or "web")
        except Exception:  # noqa: BLE001 (an unknown backend cannot steer)
            return False
        return bool(getattr(backend.capabilities, "supports_steer", False))

    def _with_time_note(
        self,
        text: str,
        images: list[dict[str, Any]] | None,
        clock: TurnClock | None = None,
        *,
        sender: str = "",
    ) -> str:
        """``text`` with the wall-clock reminder of a turn's input: of the
        message that starts a turn (``_run_inner``) and of a steered one.
        ``clock``: the clock of the turn that the message starts; the note
        then gives its start time and the next run of its cron job.
        ``sender``: the name of the person who wrote the message (see
        :func:`~nerve.agent.prompts.web_sender_name`), which the note then
        gives first."""
        if not (text or images):
            return text
        if clock is None:
            now = current_time_str(self.config.timezone)
            next_run = ""
        else:
            now = format_time(clock.started, clock.zone)
            sentence = next_run_sentence(clock.next_run_time(), clock.zone, clock.started)
            next_run = f".{sentence}" if sentence else ""
        who = f"Message from: {sender}. " if sender else ""
        note = f"<system-reminder>{who}Current time: {now}{next_run}</system-reminder>"
        return f"{text}\n\n{note}" if text else note

    async def _deliver_steer(
        self, session_id: str, event: SteerDelivered, st: _TurnState,
    ) -> None:
        """The model read a steered message: the reply so far becomes a part
        of the turn (its own assistant row, then the message as a user row,
        both stored with the turn), and the clients show the message at this
        point. Text that the runtime took back goes from the reply first."""
        _targets, pending = self._steer_state()
        listed = pending.get(session_id, [])
        steer = next((s for s in listed if s.client_msg_id == event.client_msg_id), None)
        if steer is None:
            logger.debug(
                "Session %s: delivery of an unknown steered message %s",
                session_id, event.client_msg_id,
            )
            return
        listed.remove(steer)
        if not listed:
            pending.pop(session_id, None)
        steer.delivered = True
        # The model has the message: a retry would send the turn's input
        # again without it.
        st.got_content = True
        # The text goes from the reply and from its last text block together,
        # or stays in both: the stored content and blocks must agree.
        retracted = event.retracted_text
        if (
            retracted
            and st.full_response_text.endswith(retracted)
            and _last_block_of_part(st, "text")
            and st.ordered_blocks[-1]["content"].endswith(retracted)
        ):
            st.full_response_text = st.full_response_text[: -len(retracted)]
            last = st.ordered_blocks[-1]
            last["content"] = last["content"][: -len(retracted)]
            if not last["content"]:
                st.ordered_blocks.pop()
        else:
            retracted = ""
        st.parts.append(_TurnPart(
            text=st.full_response_text,
            thinking=st.thinking_text,
            block_start=st.block_floor,
            block_end=len(st.ordered_blocks),
            steer=steer,
            at=_db_timestamp(),
        ))
        st.full_response_text = ""
        st.thinking_text = ""
        st.block_floor = len(st.ordered_blocks)
        await broadcaster.broadcast(session_id, {
            "type": "steer_delivered",
            "session_id": session_id,
            "client_msg_id": steer.client_msg_id,
            "content": steer.content,
            "blocks": steer.image_refs or None,
            "actor_id": steer.actor.actor_id if steer.actor is not None else None,
            "retracted_text": retracted,
        })
        await self._emit_queue_update(session_id)

    async def _store_turn_rows(self, session_id: str, rows: list[dict]) -> None:
        """Write the rows of a turn with steered messages: one transaction,
        tried again after a failure (the failed one stored nothing), and
        finished also when a stop cancels the turn meanwhile: the runtime
        has the steered messages, so the transcript must have them too."""
        async def _write() -> None:
            for attempt in range(3):
                try:
                    await self.sessions.add_messages(session_id, rows)
                    return
                except Exception as e:  # noqa: BLE001 (tried again, then raised)
                    if attempt == 2:
                        raise
                    logger.warning(
                        "Session %s: the rows of the turn were not stored (%s); trying again",
                        session_id, e,
                    )
                    await asyncio.sleep(0.5 * (attempt + 1))

        write = asyncio.ensure_future(_write())
        write.add_done_callback(_log_write_failure)
        # The run waits for it before its lock passes (_await_turn_write).
        self.__dict__.setdefault("_turn_writes", {})[session_id] = write
        await asyncio.shield(write)

    async def _await_turn_write(self, session_id: str) -> None:
        """Wait for the rows that a stop left writing: the next turn and its
        rows come after them."""
        write = self.__dict__.get("_turn_writes", {}).pop(session_id, None)
        if write is not None and not write.done():
            with contextlib.suppress(BaseException):
                await asyncio.shield(write)

    @staticmethod
    def _turn_part_rows(
        st: _TurnState, channel: str | None, bump_updated_at: bool = True,
    ) -> list[dict]:
        """The rows of the parts of a turn before its last steered message
        (``add_messages``): each part's reply when it has any, then the
        steered message. The caller adds the last part."""
        rows: list[dict] = []
        for part in st.parts:
            blocks = st.ordered_blocks[part.block_start:part.block_end]
            if part.text or blocks:
                rows.append({
                    "role": "assistant", "content": part.text, "channel": channel,
                    "thinking": part.thinking or None, "blocks": blocks or None,
                    "bump_updated_at": bump_updated_at, "actor": None,
                    "created_at": part.at,
                })
            steer = part.steer
            rows.append({
                "role": "user", "content": steer.db_text, "channel": steer.channel,
                "blocks": steer.image_refs, "actor": steer.actor,
                "created_at": part.at,
            })
        return rows

    def _agent_capabilities(self, session_id: str) -> dict:
        """What the session's runtime can do with agents: from the live client
        when there is one, else from its backend."""
        client = self.sessions.get_client(session_id)
        name = (
            self._session_backends.get(session_id)
            or self.agents.session_backend(session_id)
            or "claude"
        )
        backend = self._backends.get(name) or self._backends.get("claude")
        caps = getattr(backend, "capabilities", None)
        if client is not None:
            stop = bool(getattr(client, "supports_task_stop", False))
            spares = bool(getattr(client, "interrupt_spares_background", False))
            steer = bool(getattr(client, "supports_steer", False))
            background = bool(getattr(client, "supports_task_background", False))
        else:
            stop = bool(getattr(caps, "supports_task_stop", False))
            steer = bool(getattr(caps, "supports_steer", False))
            background = bool(getattr(caps, "supports_task_background", False))
            subagents = getattr(self.config.agent, "subagents", None)
            spares = name == "claude" and bool(
                getattr(subagents, "per_task_stop_affordance", False),
            )
        return {
            "stop_task": stop,
            "transcript": bool(getattr(caps, "supports_agent_transcripts", False)),
            "output": name == "claude",
            "interrupt_spares_background": spares,
            "steer": steer,
            "background_task": background,
        }

    async def _stop_agent_task(self, session_id: str, task_id: str) -> None:
        """Stop one runtime task (the registry's deferred stop, once a stopped
        agent's task id is known). No-op without a client that can."""
        client = self.sessions.get_client(session_id)
        stop_task = getattr(client, "stop_task", None) if client is not None else None
        if stop_task is None or not getattr(client, "supports_task_stop", False):
            return
        await stop_task(task_id)

    async def pending_wakeup(self, session_id: str) -> dict | None:
        """The session's pending wakeup row, or ``None``.

        ``ScheduleWakeup`` keeps at most one pending row per session (a new
        request supersedes the old one), so this is a single row rather
        than a list. Never raises: a listing or indicator caller must not
        fail on an enrichment read.
        """
        try:
            rows = await self.db.list_pending_wakeups(session_id)
        except Exception:  # noqa: BLE001 — enrichment must never break callers
            logger.debug(
                "pending wakeup lookup failed for %s", session_id, exc_info=True,
            )
            return None
        return rows[0] if rows else None

    async def pending_wakeup_at(self, session_id: str) -> str | None:
        """``fire_at`` of the session's pending wakeup, or ``None``."""
        wakeup = await self.pending_wakeup(session_id)
        return wakeup.get("fire_at") if wakeup else None

    async def _broadcast_session_running(
        self, session_id: str, is_running: bool,
    ) -> None:
        """Emit the global ``session_running`` event for a turn boundary.

        Carries the session's *pending work* alongside the flag: a turn can
        end with a wakeup scheduled or a background task still in flight, in
        which case the session is parked rather than idle and the sidebar
        keeps showing it as running (in its own colour). Shipping both bits
        with the transition means the client can redraw the row without a
        follow-up list fetch — which it skips for the active session.
        """
        wakeup = await self.pending_wakeup(session_id) or {}
        await broadcaster.broadcast("__global__", {
            "type": "session_running",
            "session_id": session_id,
            "is_running": is_running,
            "pending_wakeup_at": wakeup.get("fire_at"),
            # Who scheduled the wakeup, and for whom; see GET /api/sessions.
            "pending_wakeup_created_by_actor_id": wakeup.get("created_by_actor_id"),
            "pending_wakeup_caused_by_actor_id": wakeup.get("caused_by_actor_id"),
            "has_background_tasks": self._has_live_background_tasks(session_id),
            "background_count": self.agents.live_count(session_id),
        })

    def get_codex_ultracode_run_ids(self, session_id: str) -> set[str] | None:
        """Ultracode run ids the session's live Codex client attributed to
        its current turn, or None when unavailable (no client / claude
        backend). Enables exact journal attribution for budget metering."""
        client = self.sessions.get_client(session_id)
        ids = getattr(client, "_ultracode_runs", None)
        if not ids:
            return None
        try:
            return {str(i) for i in ids}
        except TypeError:
            return None

    def get_live_turn_cost(self, session_id: str) -> float:
        """USD cost of the token usage so far of the session's open turn, as
        its live client reports it (Antigravity), else 0.0. Telemetry for
        budget metering: never raises."""
        live = getattr(self.sessions.get_client(session_id), "live_turn_cost", None)
        if live is None:
            return 0.0
        try:
            cost = float(live())
        except Exception:  # noqa: BLE001
            return 0.0
        return cost if math.isfinite(cost) and cost > 0 else 0.0

    async def set_session_daybreak(self, session_id: str, enabled: bool) -> None:
        """Store a chat's Daybreak switch and give it to its live client.

        The switch is session metadata (``codex_daybreak``; absent = off). A
        live Codex client takes the change for its next turn, without a new
        runtime; a client built later reads the metadata. Under the
        client-build lock, so that a first build and this change do not
        interleave. A rebuild lets go of that lock: the client that it
        builds takes the row's switch once it is registered
        (:meth:`_get_or_create_client`). The write itself is under the
        session's metadata lock, so that the end of a turn, which stores its
        usage in the same metadata, does not write over it.
        """
        async with self.sessions.get_lock(session_id):
            async with self._metadata_lock(session_id):
                session = await self.db.get_session(session_id)
                if not session:
                    return
                meta = self._row_metadata(session)
                if enabled:
                    meta["codex_daybreak"] = True
                else:
                    meta.pop("codex_daybreak", None)
                await self.db.update_session_metadata(session_id, meta)
            client = self.sessions.get_client(session_id)
            if client is not None:
                await self._apply_daybreak(client, meta)
        logger.info(
            "Session %s: Daybreak %s", session_id, "on" if enabled else "off",
        )

    async def set_langfuse_trace(self, session_id: str, enabled: bool) -> bool:
        """Turn Langfuse tracing on or off for one session.

        The switch is session metadata (``langfuse_trace``; absent = off),
        read with ``langfuse.sessions: opt_in``. Off takes effect at once:
        the span filter drops every span that ends after it, also in a turn
        that is running. On takes effect from the session's next turn: a
        turn that starts with the switch off builds no spans
        (:func:`nerve.observability.langfuse.read_untraced`). So this takes
        only the metadata lock, never the session's lock, which a running
        turn holds. Every client of the web UI gets a ``session_langfuse``
        event.

        Returns ``False`` when there is no such session.
        """
        async with self._metadata_lock(session_id):
            session = await self.db.get_session(session_id)
            if not session:
                return False
            meta = self._row_metadata(session)
            if enabled:
                meta[lf_observability.TRACE_METADATA_KEY] = True
            else:
                meta.pop(lf_observability.TRACE_METADATA_KEY, None)
            await self.db.update_session_metadata(session_id, meta)
            lf_observability.set_session_traced(session_id, enabled)
        await broadcaster.broadcast("__global__", {
            "type": "session_langfuse",
            "session_id": session_id,
            "langfuse_trace": enabled,
        })
        logger.info(
            "Session %s: Langfuse tracing %s", session_id, "on" if enabled else "off",
        )
        return True

    def _metadata_lock(self, session_id: str) -> asyncio.Lock:
        """The lock for a read-modify-write of one session's metadata.

        The metadata is one JSON value, and a writer stores it whole. Two
        writers that both read before either writes lose one of the changes.
        The writers that can meet in a live chat take this lock around their
        read and their write: the end of a turn (its usage) and the chat's
        Daybreak switch.
        """
        lock = self._metadata_locks.get(session_id)
        if lock is None:
            lock = self._metadata_locks[session_id] = asyncio.Lock()
        return lock

    @staticmethod
    def _row_metadata(session: dict | None) -> dict[str, Any]:
        """The metadata of a session row ({} for no row and for no metadata)."""
        try:
            meta = json.loads((session or {}).get("metadata") or "{}")
        except (TypeError, ValueError):
            return {}
        return meta if isinstance(meta, dict) else {}

    def _session_cwd(self, session: dict | None) -> str:
        return str(
            (session or {}).get("cwd")
            or self._row_metadata(session).get("codex_cwd")
            or self.config.workspace
        )

    def native_history_missing(self, session: dict) -> bool:
        """True when the backend no longer has the native conversation of a
        chat that had one: Claude Code deletes old transcripts."""
        native_id = session.get("sdk_session_id")
        backend = self._backends.get(str(session.get("backend") or "claude"))
        if not native_id or backend is None:
            return False
        return not backend.validate_resume_target(native_id, self._session_cwd(session))

    @staticmethod
    async def _turn_refusal(client: AgentClient) -> str | None:
        """Why the client's runtime will not start the next turn, if it says
        so. An optional seam: only a Codex client has ``turn_refusal``."""
        turn_refusal = getattr(client, "turn_refusal", None)
        if not inspect.iscoroutinefunction(turn_refusal):
            return None
        reason = await turn_refusal()
        return reason if isinstance(reason, str) and reason else None

    @staticmethod
    async def _apply_daybreak(client: AgentClient, session_meta: dict) -> None:
        """Give a live client the Daybreak switch of its session's metadata.
        Only a Codex client has the switch, and one that has this value
        already does nothing."""
        set_daybreak = getattr(client, "set_daybreak", None)
        if inspect.iscoroutinefunction(set_daybreak):
            await set_daybreak(session_meta.get("codex_daybreak") is True)

    async def get_client_connected_at_async(self, session_id: str) -> str | None:
        """Async version: get connected_at from DB."""
        session = await self.db.get_session(session_id)
        return session.get("connected_at") if session else None

    async def fork_session(
        self,
        source_session_id: str,
        at_message_id: str | None = None,
        title: str | None = None,
        source: str | None = None,
        *,
        actor: Actor | None,
    ) -> dict:
        """Fork a session. Returns the new session dict.

        Args:
            source: Override the source field on the fork (default: inherit
                    from parent).
            actor: Who asked for the fork. Stamped on the new session; the
                   copied messages keep their original senders.
        """
        parent = await self.db.get_session(source_session_id)
        if not parent:
            raise ValueError(f"Source session not found: {source_session_id}")
        backend = self._backends.get(str(parent.get("backend") or "claude"))
        if backend is not None and not backend.capabilities.supports_fork:
            raise ValueError(
                f"A chat on the {backend.name} backend cannot be forked: its "
                "runtime cannot branch a conversation",
            )
        if self.native_history_missing(parent):
            raise ValueError(
                "This chat cannot be forked: its agent history has expired, so "
                "a fork would start without it. Start a new chat instead.",
            )

        fork = await self.sessions.fork_session(
            source_session_id, at_message_id, title, source=source,
            actor=actor,
        )
        return fork

    async def resume_session(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> dict:
        """Resume a stopped/idle session.

        A ``stopped``, ``idle`` or ``error`` session goes to ``created``, with
        a ``created`` status event with reason ``resume`` and
        ``attribution``. Any other status stays as it is and records
        nothing: a session that runs keeps ``active``, and of two resumes at
        the same time only one is recorded. The next message resumes the
        stored native conversation.
        """
        info = await self.sessions.get_resume_info(session_id)
        if not info or not info.get("sdk_session_id"):
            raise ValueError(
                f"Session {session_id} cannot be resumed (no SDK session)",
            )
        await self.sessions.transition(
            session_id, SessionStatus.CREATED, {"reason": "resume"},
            attribution=attribution,
            only_from=(
                SessionStatus.STOPPED.value, SessionStatus.IDLE.value,
                SessionStatus.ERROR.value,
            ),
        )
        session = await self.db.get_session(session_id)
        return session

    async def can_compact(self, session_id: str) -> bool:
        """Compact can run on the session (see :meth:`_conversation_can`)."""
        return await self._conversation_can(session_id, "supports_compact")

    async def can_ask_side_question(self, session_id: str) -> bool:
        """A side question can be asked on the session (see
        :meth:`_conversation_can`)."""
        return await self._conversation_can(session_id, "supports_side_question")

    async def _conversation_can(self, session_id: str, capability: str) -> bool:
        """The session has a live client whose backend has ``capability``, or
        no live client and a stored native conversation on such a backend,
        which a client resumes as for a message. Never an archived or
        satellite session."""
        if self.sessions.get_client(session_id) is not None:
            return bool(getattr(
                self._backend_for_live_session(session_id).capabilities, capability,
            ))
        session = await self.db.get_session(session_id)
        if (
            not session
            or not session.get("sdk_session_id")
            or session.get("status") == SessionStatus.ARCHIVED.value
            or session.get("source") == "external"
        ):
            return False
        try:
            backend = self._backend_for(session, "web")
        except RuntimeError:  # the session's backend is not configured
            return False
        return bool(getattr(backend.capabilities, capability))

    async def context_usage(self, session_id: str) -> dict | None:
        """The live client's context use by category (the
        ``AgentClient.context_usage`` shape), or None: no live client, a
        backend that cannot tell it, or a runtime that did not answer."""
        client = self.sessions.get_client(session_id)
        if (
            client is None
            or not self._backend_for_live_session(session_id).capabilities.supports_context_usage
        ):
            return None
        try:
            return await client.context_usage()
        except Exception as e:  # noqa: BLE001 (the breakdown is optional)
            logger.info("No context usage for session %s: %s", session_id, e)
            return None

    async def _context_at_turn_end(self, session_id: str) -> dict | None:
        """What the runtime says about its context once a turn ended
        (``context_usage``), or None when it says nothing within
        ``_TURN_END_CONTEXT_SECONDS``.

        The runtime knows the window that it compacts at, also where nothing
        names a size and it follows its own default, which can be smaller
        than the model's window. So the context bar counts with these
        numbers, as the context popover does. The runtime decides the window
        anew with each model call, and one that has just started may not have
        its default yet: after a first turn of one model call it can still
        report the model's window, and its default from the next call on.
        """
        try:
            context = await asyncio.wait_for(
                self.context_usage(session_id), timeout=self._TURN_END_CONTEXT_SECONDS,
            )
        except asyncio.TimeoutError:
            logger.info(
                "No context usage at the end of a turn of session %s: no answer in %ss",
                session_id, self._TURN_END_CONTEXT_SECONDS,
            )
            return None
        # A runtime's answer that is no report counts as none.
        return context if isinstance(context, dict) else None

    async def compact_session(self, session_id: str, *, actor: Actor | None) -> None:
        """Compact the conversation of the session's client. With no live
        client, the compact turn starts one that resumes the conversation.

        The compact runs as a turn: it takes the run lock, the session shows
        as running, and Stop reaches it. Its frames are not shown and it adds
        no message to the transcript; its cost and usage are recorded as for
        any turn. Its usage and ``done`` event carry the context use after
        the compact (``usage.context_tokens``). A compact that compacts
        records ``compacted`` with ``actor`` as actor and cause; a compact
        that stops, fails or has nothing to compact records no event.

        Raises:
            CompactError: the session did not compact (see its ``code``).
        """
        if not await self.can_compact(session_id):
            raise CompactError(
                "unavailable", "This chat has no conversation that can be compacted.",
            )
        lock = self._session_locks.get(session_id)
        if (
            self.sessions.is_running(session_id)
            or (lock is not None and lock.locked())
            or self._queue_state()[0].get(session_id)
        ):
            raise CompactError("busy", "The agent is busy. Try again when the turn ends.")
        result = await self._run_turn(
            session_id, "", internal=True, actor=actor, compact=True,
        )
        outcome = result.outcome
        if outcome.ok:
            await self.db.log_session_event(
                session_id, "compacted", attribution=attribution_for(actor),
            )
            return
        if outcome.status == "interrupted":
            raise CompactError("stopped", "Compact stopped.")
        if outcome.error == _NOTHING_TO_COMPACT:
            raise CompactError("nothing_to_compact", _NOTHING_TO_COMPACT)
        raise CompactError("failed", f"Compact failed: {outcome.error or 'no detail'}")

    # Side questions that can run in one session at the same time.
    _MAX_SIDE_QUESTIONS = 3

    async def ask_side_question(
        self, session_id: str, question: str, history: list[tuple[str, str]],
    ) -> str:
        """The answer to a question about the session's conversation, given
        outside of it: no turn, no message, no event to the clients. It can
        run while a turn runs. ``history``: the earlier questions of the same
        exchange with their answers.

        With no live client, it starts one that resumes the conversation.
        What it used is recorded for the session.

        Raises:
            SideQuestionError: there is no answer (see its ``code``).
        """
        if not self._accepting_turns:
            raise NotAcceptingTurnsError()
        tasks = self._side_questions.setdefault(session_id, set())
        if len(tasks) >= self._MAX_SIDE_QUESTIONS:
            raise SideQuestionError(
                "busy", "Other side questions run in this chat. Try again when they end.",
            )
        task = asyncio.current_task()
        tasks.add(task)
        try:
            async with asyncio.timeout(SIDE_QUESTION_SECONDS):
                if not await self.can_ask_side_question(session_id):
                    raise SideQuestionError(
                        "unavailable", "This chat has no conversation to ask about.",
                    )
                client = await self._side_question_client(session_id)
                # The idle sweep must not stop the runtime under the question.
                self.sessions.touch(session_id)
                answer = await client.side_question(question, history)
        except asyncio.CancelledError:
            if self._accepting_turns:
                raise
            task.uncancel()  # stop_accepting_turns() ended the question
            raise NotAcceptingTurnsError() from None
        except SideQuestionError:
            raise
        except ContextLostError as e:
            raise SideQuestionError(
                "unavailable", "The agent no longer has the earlier history of this chat.",
            ) from e
        except TimeoutError as e:
            raise SideQuestionError(
                "failed", f"No answer in {SIDE_QUESTION_SECONDS:.0f} seconds.",
            ) from e
        except Exception as e:  # noqa: BLE001 (the asker gets the reason)
            logger.warning("Side question failed for session %s: %s", session_id, e)
            raise SideQuestionError("failed", f"No answer: {str(e) or 'no detail'}") from e
        finally:
            tasks.discard(task)
            if not tasks:
                self._side_questions.pop(session_id, None)
        if answer.usage is not None and answer.usage.usage is not None:
            await self._record_side_usage(session_id, answer.usage)
        if answer.error or not answer.text:
            raise SideQuestionError(
                "failed", f"No answer: {answer.error or 'the model gave no answer'}",
            )
        return answer.text

    async def _side_question_client(self, session_id: str) -> AgentClient:
        """The session's live client. With none, one is built that resumes
        the conversation, with the run lock held; when a turn holds the lock,
        it builds the client."""
        lock = self._session_locks.setdefault(session_id, asyncio.Lock())
        while True:
            client = self.sessions.get_client(session_id)
            if client is not None and client.is_alive():
                return client
            if not lock.locked():
                async with self._holding_run_lock(session_id, lock):
                    if closed := (
                        self.sessions.closing_reason(session_id)
                        or await self.db.closed_session_reason(session_id)
                    ):
                        raise SideQuestionError("unavailable", str(SessionClosedError(closed)))
                    with turn_options(strict_resume=True):
                        return await self._get_or_create_client(session_id, "web", None)
            await asyncio.sleep(0.1)

    async def _record_side_usage(self, session_id: str, turn: TurnCompleted) -> None:
        """Record what a side question used, as one usage row of the session
        and in its cost."""
        usage = turn.usage.to_anthropic_shape()
        await self.db.record_turn_usage(
            session_id=session_id,
            input_tokens=usage.get("input_tokens", 0),
            output_tokens=usage.get("output_tokens", 0),
            cache_creation=usage.get("cache_creation_input_tokens", 0),
            cache_read=usage.get("cache_read_input_tokens", 0),
            max_context=turn.context_window or 0,
            model=turn.model,
            cost_usd=turn.total_cost_usd,
            cost_basis=turn.cost_basis,
            estimated_cost_usd=turn.estimated_cost_usd,
            duration_ms=turn.duration_ms,
            num_turns=turn.num_turns or 1,
        )
        if turn.total_cost_usd:
            await self.db.add_session_cost(session_id, turn.total_cost_usd)

    async def resume_enrolled_sessions(self) -> int:
        """Re-drive sessions enrolled via ``nerve restart --resume`` on startup.

        The CLI appends session ids to :data:`RESUME_QUEUE_FILE` before a
        restart. Here we read them once, delete the file immediately (so a
        resume that itself restarts re-enrolls cleanly and no id is ever
        re-run), then drive one internal "continue" turn per still-resumable
        session. Ids that no longer exist, are archived, belong to another
        runtime (satellite ``source="external"``), or have no SDK session to
        resume are skipped. ``internal=True`` keeps the synthetic trigger out
        of the transcript while the assistant's continuation is persisted and
        broadcast normally, and the preserved ``sdk_session_id`` restores full
        context via the SDK's resume — exactly like :meth:`resume_session`.

        Runs as a startup background task (never blocks the event loop set-up)
        and returns the number of sessions resumed.
        """
        try:
            raw = RESUME_QUEUE_FILE.read_text()
        except FileNotFoundError:
            return 0
        except OSError as e:
            logger.warning(
                "Resume-after-restart: could not read %s: %s", RESUME_QUEUE_FILE, e,
            )
            return 0

        # Drain the queue up front so a resumed turn that triggers another
        # restart re-enrolls into a clean file and ids are never double-run.
        with contextlib.suppress(FileNotFoundError):
            RESUME_QUEUE_FILE.unlink()

        seen: set[str] = set()
        ids: list[str] = []
        for line in raw.splitlines():
            sid = line.strip()
            if sid and sid not in seen:
                seen.add(sid)
                ids.append(sid)
        if not ids:
            return 0

        resumed = 0
        for sid in ids:
            session = await self.db.get_session(sid)
            if not session:
                logger.info(
                    "Resume-after-restart: session %s no longer exists — skipping", sid,
                )
                continue
            if session.get("status") == SessionStatus.ARCHIVED.value:
                logger.info(
                    "Resume-after-restart: session %s is archived — skipping", sid,
                )
                continue
            if session.get("source") == "external":
                logger.info(
                    "Resume-after-restart: session %s is a satellite — skipping", sid,
                )
                continue
            if not session.get("sdk_session_id"):
                logger.info(
                    "Resume-after-restart: session %s has no resumable SDK session"
                    " — skipping", sid,
                )
                continue
            try:
                logger.info("Resume-after-restart: continuing session %s", sid)
                await self.run(
                    session_id=sid,
                    user_message=_RESUME_AFTER_RESTART_PROMPT,
                    source=session.get("source") or "web",
                    internal=True,
                    # The trigger is the instance's own, and `internal` keeps
                    # it out of the transcript anyway. Whoever was talking to
                    # the session keeps their messages; the continuation is
                    # the assistant's.
                    actor=self.db.system_actor,
                    # Its reply goes to the session's chat only.
                    chat_only=True,
                )
                resumed += 1
            except Exception as e:
                logger.warning(
                    "Resume-after-restart: session %s failed: %s",
                    sid, e, exc_info=True,
                )

        if resumed:
            logger.info("Resume-after-restart: resumed %d session(s)", resumed)
        return resumed

    # ------------------------------------------------------------------ #
    #  Tool-result helpers                                                 #
    # ------------------------------------------------------------------ #

    async def _mcp_app_for(
        self, session_id: str, tool_name: str,
    ) -> dict[str, str] | None:
        """The MCP App that a tool call opens (the ``mcp_app`` field of its
        event and block), or None.

        Only a tool of a third-party MCP server can open one, and only the
        session's live client knows (``AgentClient.mcp_app_for_tool``): a
        runtime that does not host MCP Apps answers None. A lookup that fails
        is logged, and the call goes on as an ordinary one.
        """
        if not is_third_party_tool(tool_name):
            return None
        try:
            lookup = getattr(
                self.sessions.get_client(session_id), "mcp_app_for_tool", None,
            )
            app = await lookup(tool_name) if lookup is not None else None
        except Exception as e:  # noqa: BLE001 — never break a tool event
            logger.debug(
                "MCP App lookup of %s failed for session %s: %s", tool_name, session_id, e,
            )
            return None
        return app if isinstance(app, dict) else None

    async def _process_tool_result(
        self,
        event: ToolResult,
        session_id: str,
        tool_results_map: dict[str, dict],
        ordered_blocks: list[dict],
        tool_calls_log: list[dict],
    ) -> None:
        """Process a main-chain ToolResult event (shared by user runs and
        autonomous-turn drains). Sidechain results never get here; the agent
        registry runs :meth:`_tool_result_side_effects` for them."""
        result_content = (
            event.content
            if isinstance(event.content, str)
            else json.dumps(event.content, default=str)
        )
        # Sanitize orphaned surrogates — runtimes may truncate output mid-emoji
        result_content = _sanitize_surrogates(result_content)
        tool_use_id = event.tool_use_id
        is_error = event.is_error

        tool_results_map[tool_use_id] = {
            "result": result_content,
            "is_error": is_error,
        }

        # Update matching tool_call in ordered_blocks
        mcp_app_result = None
        if tool_use_id:
            for ob in reversed(ordered_blocks):
                if ob.get("type") == "tool_call" and ob.get("tool_use_id") == tool_use_id:
                    ob["result"] = result_content
                    ob["is_error"] = is_error
                    if ob.get("mcp_app") and not event.rejected:
                        # The call opened an MCP App: its view gets the
                        # result as an MCP CallToolResult. A call that the
                        # person stopped or refused has none (what the
                        # runtime says to the model in its place is not the
                        # tool's): the view is told that it was cancelled.
                        mcp_app_result = _mcp_app_result(event)
                        if mcp_app_result is not None:
                            ob["mcp_app_result"] = mcp_app_result
                    break

        await broadcaster.broadcast_tool_result(
            session_id, result_content,
            tool_use_id=tool_use_id,
            is_error=is_error or False,
            parent_tool_use_id=event.parent_tool_use_id,
            mcp_app_result=mcp_app_result,
        )

        await self._tool_result_side_effects(
            session_id, tool_use_id, bool(is_error), result_content,
            tool_calls_log,
        )

    async def _tool_result_side_effects(
        self, session_id: str, tool_use_id: str | None, is_error: bool,
        result_content: str, tool_calls_log: list[dict],
    ) -> None:
        """Side effects of a finished tool call, for the orchestrator's own
        calls and for sub-agents' calls alike: ``plan_update`` and
        ``file_changed`` broadcasts (when the call succeeded) and MCP tool
        usage. ``tool_calls_log`` holds the call (``tool``, ``tool_use_id``,
        ``input``); the registry passes an agent's recent calls."""
        # Auto-broadcast plan/file updates
        if not is_error and tool_use_id:
            _maybe_broadcast_plan_update(session_id, tool_use_id, tool_calls_log)
            _maybe_broadcast_file_changed(session_id, tool_use_id, tool_calls_log)

        # Record MCP tool usage for frontend stats
        if tool_use_id:
            for tc in reversed(tool_calls_log):
                if tc.get("tool_use_id") == tool_use_id:
                    parsed = _parse_mcp_tool_name(tc.get("tool", ""))
                    if parsed:
                        srv_name, mcp_tool = parsed
                        try:
                            duration = None
                            # Auto-register unknown MCP servers on first use
                            # (e.g. Claude Code plugins: "plugin_Notion_notion").
                            # Skip servers already registered at startup to avoid
                            # overwriting their type (nerve=sdk, grafana=stdio).
                            known = {"nerve"} | {
                                s.name for s in self._mcp_servers_cache
                            }
                            if srv_name not in known:
                                await self.db.upsert_mcp_server(
                                    name=srv_name, server_type="plugin",
                                    enabled=True,
                                )
                            await self.db.record_mcp_tool_usage(
                                server_name=srv_name,
                                tool_name=mcp_tool,
                                session_id=session_id,
                                duration_ms=duration,
                                success=not is_error,
                                error=result_content[:500] if is_error else None,
                            )
                        except Exception as e:
                            logger.debug("Failed to record MCP usage: %s", e)
                    break

    @staticmethod
    def _merge_tool_results(
        tool_calls_log: list[dict],
        tool_results_map: dict[str, dict],
    ) -> None:
        """Merge collected tool results back into tool_calls_log entries."""
        for tc in tool_calls_log:
            tid = tc.get("tool_use_id")
            if tid and tid in tool_results_map:
                tc["result"] = tool_results_map[tid]["result"]
                tc["is_error"] = tool_results_map[tid]["is_error"]

    # ------------------------------------------------------------------ #
    #  Shared per-message processing (user runs + autonomous turns)        #
    # ------------------------------------------------------------------ #

    async def _track_serving_model(
        self, session_id: str, model: str, st: _TurnState,
    ) -> None:
        """Detect serving-model transitions and surface them.

        The API can serve a session with a different model than the one
        configured — e.g. a capacity fallback from a frontier model to
        the previous tier — and later switch back, all without any
        explicit signal beyond ``AssistantMessage.model``. Compare each
        main-agent message's model against the last observed one (or the
        configured model for the first observation) and, when the model
        *family* changes:

        - append a ``model_change`` block to the turn (persisted with the
          message, so the transition stays visible in history),
        - broadcast a ``model_changed`` event for the live UI,
        - log it (warning when it moves away from the configured model,
          info when it returns).

        Family comparison (see ``_model_family``) keeps alias/dated/
        Bedrock spellings of the same model from registering as changes.
        """
        prev = self._observed_models.get(session_id)
        self._observed_models[session_id] = model
        configured = self._session_models.get(session_id)
        baseline = prev or configured
        if not baseline or _model_family(model) == _model_family(baseline):
            return
        downgrade = bool(
            configured and _model_family(model) != _model_family(configured),
        )
        log = logger.warning if downgrade else logger.info
        log(
            "Session %s serving model changed: %s → %s%s",
            session_id, baseline, model,
            f" (away from configured {configured})" if downgrade else "",
        )
        st.ordered_blocks.append({
            "type": "model_change",
            "from": baseline,
            "to": model,
            "downgrade": downgrade,
        })
        await broadcaster.broadcast_model_changed(
            session_id, from_model=baseline, to_model=model,
            downgrade=downgrade,
        )

    def serving_model(self, session: dict) -> str | None:
        """The model that answers a session in place of its own model.

        None while the session's model (``sessions.model``) answers, and
        for a session that has no reply yet. A value means that the last
        reply came from another model family: the state that a
        ``model_change`` block with ``downgrade`` announced.

        Read from the observation that change detection keeps: the live
        one, made under the model of the session's client, else the one
        that the last turn stored (``observed_model`` under
        ``observed_under``), so it survives a restart. An observation
        counts only for the model it was made under: after the person
        picks another model it says nothing, also when a turn that was
        running at the pick stores it later.
        """
        session_id = session["id"]
        own = session.get("model")
        observed = self._observed_models.get(session_id)
        under = self._session_models.get(session_id)
        if not (observed and under):
            meta = self._row_metadata(session)
            observed, under = meta.get("observed_model"), meta.get("observed_under")
        if (
            not (own and observed and under)
            or _model_family(under) != _model_family(own)
            or _model_family(observed) == _model_family(own)
        ):
            return None
        return observed

    def _restore_observed_model(
        self, session_id: str, session_meta: dict, model: str,
    ) -> None:
        """Set the baseline of serving-model changes for a client built on
        ``model``.

        The baseline is the session's last observation under this model:
        the live one, else the one stored with the last turn, so that
        change detection does not fire again on every resumed session. An
        observation under another model is dropped (the person picked this
        one since): the first reply is then compared with ``model`` itself,
        so the pick is no serving-model change and a fallback of the new
        model is one.
        """
        observed = session_meta.get("observed_model")
        under = session_meta.get("observed_under")
        if not (observed and under) or _model_family(under) != _model_family(model):
            self._observed_models.pop(session_id, None)
        else:
            self._observed_models.setdefault(session_id, observed)

    async def _process_agent_event(
        self, session_id: str, event: Any, st: _TurnState,
    ) -> bool:
        """Process one normalized agent event: broadcast to the UI and
        accumulate into ``st`` for DB persistence.

        Shared by ``_run_inner`` (user-initiated turns) and
        ``_drain_pending_messages`` (autonomous runtime turns) so both
        paths produce identical events and records. Backends translate
        their native stream into these events (see
        nerve/agent/backends/events.py).

        Sub-agent (sidechain) events go to the agent registry and never
        touch ``st``: no blocks, no response text, no ``got_content`` — so a
        sub-agent's work is never persisted as the orchestrator's message,
        and a turn that saw only sub-agent traffic can still crash-retry.

        Returns True when the event is a TurnCompleted (turn over).
        """
        if _is_sidechain(event):
            await self.agents.ingest_sidechain(session_id, event)
            return False

        if isinstance(event, TextDelta):
            st.got_content = True
            st.full_response_text += event.text
            if _last_block_of_part(st, "text"):
                st.ordered_blocks[-1]["content"] += event.text
            else:
                st.ordered_blocks.append({"type": "text", "content": event.text})
            await broadcaster.broadcast_token(
                session_id, event.text,
                parent_tool_use_id=event.parent_tool_use_id,
            )

        elif isinstance(event, ThinkingDelta) and st.drop_leading_thinking and not (
            st.full_response_text or st.tool_calls_log or st.parts
        ):
            # Thinking before the first text or tool call of a run with
            # ``drop_leading_thinking``: not shown, not kept.
            st.got_content = True

        elif isinstance(event, ThinkingDelta):
            st.got_content = True
            st.thinking_text += event.text
            if _last_block_of_part(st, "thinking"):
                st.ordered_blocks[-1]["content"] += event.text
            else:
                st.ordered_blocks.append({"type": "thinking", "content": event.text})
            await broadcaster.broadcast_thinking(
                session_id, event.text,
                parent_tool_use_id=event.parent_tool_use_id,
            )

        elif isinstance(event, ToolUse):
            st.got_content = True
            mcp_app = await self._mcp_app_for(session_id, event.name)
            await broadcaster.broadcast_tool_use(
                session_id, event.name, event.input,
                tool_use_id=event.tool_use_id,
                parent_tool_use_id=event.parent_tool_use_id,
                mcp_app=mcp_app,
            )
            # Track dynamic workflows.  A ``Workflow`` tool call spawns
            # a background runtime; later task_* system events carry
            # its progress tree keyed by this tool_use_id.  Register it
            # now so _handle_system_event can recognize those events
            # even before the first ``workflow_progress`` payload.
            if event.name == "Workflow" and event.tool_use_id:
                self._workflows.setdefault(session_id, {})[event.tool_use_id] = {
                    "name": self._derive_workflow_name(event.input),
                    "snapshot": None,
                }
            st.tool_calls_log.append({
                "tool": event.name,
                "input": event.input,
                "tool_use_id": event.tool_use_id,
            })
            block: dict[str, Any] = {
                "type": "tool_call",
                "tool": event.name,
                "input": event.input,
                "tool_use_id": event.tool_use_id,
            }
            if mcp_app:
                block["mcp_app"] = mcp_app
            st.ordered_blocks.append(block)
            # A spawning call (Agent/Task/Workflow/Monitor, background Bash)
            # creates the agent's record; TaskStop marks its target.
            await self.agents.note_main_tool_use(session_id, event)

        elif isinstance(event, SubagentStarted):
            # The spawning ToolUse (already processed) carries the agent's
            # brief; the registry tracks it from there.
            await self.agents.on_subagent_started(session_id, event)

        elif isinstance(event, ToolResult):
            await self._process_tool_result(
                event, session_id,
                st.tool_results_map, st.ordered_blocks,
                st.tool_calls_log,
            )
            # A spawn's result launches (async receipt), settles (foreground
            # completion) or fails its agent.
            await self.agents.on_main_tool_result(session_id, event)

        elif isinstance(event, ToolOutputDelta):
            st.got_content = True
            for block in reversed(st.ordered_blocks):
                if (
                    block.get("type") == "tool_call"
                    and block.get("tool_use_id") == event.tool_use_id
                ):
                    block["result"] = str(block.get("result") or "") + event.content
                    break
            await broadcaster.broadcast_tool_output(
                session_id, event.content,
                tool_use_id=event.tool_use_id,
                parent_tool_use_id=event.parent_tool_use_id,
            )

        elif isinstance(event, CallUsage):
            try:
                await self._on_call_usage(session_id, event, st)
            except Exception:  # noqa: BLE001 — an estimate never fails a turn
                logger.debug("live usage update failed for %s", session_id, exc_info=True)
        elif isinstance(event, ContextObserved):
            # The context meter moves during the turn; ``done`` sets it again
            # at the end.
            await broadcaster.broadcast(session_id, {
                "type": "context_usage",
                "session_id": session_id,
                "context_tokens": event.tokens,
                "max_context_tokens": event.max_tokens,
            })

        elif isinstance(event, ModelObserved):
            # Main-agent serving-model observation (backends already gate
            # out sub-agent models). More reliable than config.
            st.last_model = event.model
            await self._track_serving_model(session_id, event.model, st)

        elif isinstance(event, SystemEvent):
            # Task lifecycle events (task_started/task_updated/
            # task_notification) drive the background-task chips in the UI.
            # Other subtypes (init, codex_plan, ...) are informational only.
            await self._handle_system_event(session_id, event)

        elif isinstance(event, SteerDelivered):
            await self._deliver_steer(session_id, event, st)

        elif isinstance(event, TurnCompleted):
            self._record_turn_result(event, st)
            if event.status != "completed":
                # Abnormal ends still complete: surface them inline so the
                # conversation shows what happened (the runtime itself stays healthy).
                logger.warning(
                    "Turn %s for session %s: %s",
                    event.status, session_id, event.error or "no detail",
                )
                note = f"⚠️ Turn {event.status}" + (f": {event.error}" if event.error else "")
                st.full_response_text += ("\n\n" + note) if st.full_response_text else note
                st.ordered_blocks.append({"type": "text", "content": note})
                await broadcaster.broadcast_token(session_id, note)
            return True

        return False

    @staticmethod
    def _record_turn_result(event: TurnCompleted, st: _TurnState) -> None:
        """Keep what ``_persist_turn`` records from the turn's terminal event:
        usage, native ids, cost and outcome."""
        if event.usage is not None:
            st.last_usage = event.usage.to_anthropic_shape()
        if event.native_session_id:
            st.sdk_session_id = event.native_session_id
            st.native_id_from_result = True
        if event.native_turn_id:
            st.native_turn_id = event.native_turn_id
        if event.model and not st.last_model:
            st.last_model = event.model
        st.result_meta = {
            "total_cost_usd": event.total_cost_usd,
            "cost_basis": event.cost_basis,
            "estimated_cost_usd": event.estimated_cost_usd,
            "duration_ms": event.duration_ms,
            "duration_api_ms": event.duration_api_ms,
            "num_turns": event.num_turns,
            "context_window": event.context_window,
            "context_tokens": event.context_tokens,
            "status": event.status,
        }
        st.status, st.error = event.status, event.error
    # ------------------------------------------------------------------ #
    #  Live cost during a turn                                             #
    # ------------------------------------------------------------------ #

    def live_usage(self, session_id: str) -> dict[str, Any] | None:
        """The running turn's latest ``usage_update`` payload, or None."""
        return self._live_usage.get(session_id)

    def agents_cost_base(self, session_id: str) -> float | None:
        """The agents' cost the session's billed total already covers."""
        return self._agents_cost_base.get(session_id)

    def _agents_cost_now(self, session_id: str) -> float:
        try:
            return float(self.agents.summary(session_id).get("cost_usd") or 0.0)
        except Exception:  # noqa: BLE001 — an estimate never breaks a turn
            return 0.0

    async def _on_call_usage(
        self, session_id: str, event: CallUsage, st: _TurnState,
    ) -> None:
        """Fold one main-chain call's usage into the turn's tally and send
        the UI the running estimate (``usage_update``)."""
        key = _call_key(event, st)
        previous = st.calls.get(key)
        if previous is not None and previous[2] and not event.final:
            return  # the call's final usage stands
        usage = _merge_call_usage(previous[1] if previous is not None else None, event.usage)
        if previous is not None and previous[1] == usage and previous[2] == event.final:
            return  # one more frame of the same call: nothing new
        st.calls[key] = (event.model or st.last_model, usage, bool(event.final))
        st.last_call = key
        if st.live_base_cost is None:
            record = await self.db.get_session(session_id)
            st.live_base_cost = float((record or {}).get("total_cost_usd") or 0.0)
        live = self._live_payload(session_id, st)
        self._live_usage[session_id] = live
        await broadcaster.broadcast_usage_update(session_id, live)

    def _live_payload(self, session_id: str, st: _TurnState) -> dict[str, Any]:
        """The estimate: the turn's calls priced with MODEL_PRICING, plus the
        agents' cost since the last turn end, on top of the billed total."""
        from nerve.db.usage import estimate_turn_cost, extract_cache_ttl_split

        keys = (
            "input_tokens", "output_tokens",
            "cache_read_input_tokens", "cache_creation_input_tokens",
        )
        totals: dict[str, Any] = dict.fromkeys(keys, 0)
        split_5m = split_1h = 0
        turn_cost = 0.0
        for model, usage, _final in st.calls.values():
            for k in keys:
                totals[k] += int(usage.get(k) or 0)
            c5, c1 = extract_cache_ttl_split(usage)
            split_5m += c5
            split_1h += c1
            turn_cost += estimate_turn_cost(usage, model)
        if split_5m or split_1h:
            totals["cache_creation"] = {
                "ephemeral_5m_input_tokens": split_5m,
                "ephemeral_1h_input_tokens": split_1h,
            }
        model, latest, _final = st.calls[st.last_call]
        context = sum(
            int(latest.get(k) or 0)
            for k in ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens")
        )
        agents_now = self._agents_cost_now(session_id)
        base = self._agents_cost_base.setdefault(session_id, agents_now)
        agents_cost = max(0.0, agents_now - base)
        window = (
            1_048_576
            if self.config.agent.context_1m_enabled_for(model or st.last_model)
            else 200_000
        )
        # A chat given a size compacts at it: the meter counts up to it, as
        # at the turn's end.
        picked = self._session_windows.get(session_id)
        if picked:
            window = min(window, picked)
        return {
            "usage": totals,
            "context_tokens": context,
            "max_context_tokens": window,
            "calls": len(st.calls),
            "turn_cost_usd": round(turn_cost, 6),
            "agents_cost_usd": round(agents_cost, 6),
            "session_cost_usd": round((st.live_base_cost or 0.0) + turn_cost + agents_cost, 6),
        }

    async def _handle_system_event(
        self, session_id: str, event: SystemEvent,
    ) -> None:
        """Route a runtime system frame.

        The Claude CLI reports its background work (Agent/Workflow tasks,
        Bash ``run_in_background``, Monitor watches) as ``system`` frames:

        - ``task_started``  — task spawned (description, task_type, ...)
        - ``task_progress`` — usage, activity and summary updates
        - ``task_updated``  — status patches
        - ``task_notification`` — task settled (completed/failed/stopped)
        - ``background_tasks_changed`` — the full live background set

        The agent registry turns them into agent records. Workflow tasks also
        drive the workflow-progress panel here, and a change to the legacy
        chip list is re-broadcast for tabs from before the agent roster.

        Backends merge any legacy top-level fields into ``event.data`` so
        this handler reads one dict.
        """
        subtype = event.subtype
        if subtype == "codex_plan":
            data = event.data or {}
            content = data.get("delta") or data.get("text")
            if not content:
                content = json.dumps(data, ensure_ascii=False, default=str)
            await broadcaster.broadcast_plan_update(session_id, str(content))
            return
        if subtype in (
            "codex_rate_limits", "codex_status", "codex_error",
            "antigravity_status", "antigravity_error",
        ):
            await self.db.log_session_event(
                session_id, subtype, event.data or {},
            )
            await broadcaster.broadcast_backend_status(
                session_id, subtype, event.data or {},
            )
            return
        if subtype == "background_tasks_changed":
            # REPLACE semantics: the registry reconciles membership (a member
            # that disappears without a final frame is lost after a grace).
            await self.agents.on_system_event(session_id, event)
            return
        if subtype not in (
            "task_started", "task_progress", "task_updated", "task_notification",
        ):
            return

        data = event.data or {}
        task_id = data.get("task_id")
        if not task_id:
            return

        changed = await self.agents.on_system_event(session_id, event)

        # Dynamic-workflow progress. A workflow task is recognized either by
        # its tool_use_id (captured when the ``Workflow`` tool streamed) or by
        # the presence of a ``workflow_progress`` tree on the event. We emit
        # a dedicated event so the UI can render a live phase/agent panel.
        tool_use_id = data.get("tool_use_id")
        wf_reg = self._workflows.get(session_id) or {}
        wp = data.get("workflow_progress")
        task_type = str(data.get("task_type") or "")
        is_workflow = bool(tool_use_id) and (
            tool_use_id in wf_reg
            or (isinstance(wp, list) and len(wp) > 0)
            or "workflow" in task_type
        )
        if is_workflow:
            # The CLI reports the workflow name on task_started — authoritative
            # (and better than the tool-input guess for inline scripts).
            wf_name = data.get("workflow_name")
            if wf_name:
                self._workflows.setdefault(session_id, {}).setdefault(
                    tool_use_id, {"name": "Workflow", "snapshot": None},
                )["name"] = str(wf_name)
            await self._emit_workflow_progress(
                session_id, tool_use_id, subtype, data, wp,
            )

        if changed:
            # Kept for one release: tabs from before the agent roster render
            # their background-task chip from this list.
            await broadcaster.broadcast(session_id, {
                "type": "background_tasks_update",
                "session_id": session_id,
                "tasks": self.agents.legacy_task_list(session_id),
            })

    async def _emit_workflow_progress(
        self,
        session_id: str,
        tool_use_id: str,
        subtype: str,
        data: dict,
        wp: Any,
    ) -> None:
        """Build, cache, broadcast (and on terminal, persist) a workflow
        progress snapshot for the ``Workflow`` call ``tool_use_id``."""
        reg = self._workflows.setdefault(session_id, {})
        cached = reg.setdefault(tool_use_id, {"name": "Workflow", "snapshot": None})

        # task_progress carries the full tree; task_notification omits it, so
        # fall back to the last cached snapshot to settle the panel.
        if isinstance(wp, list) and wp:
            snapshot = self._build_workflow_snapshot(wp)
        else:
            prev = cached.get("snapshot") or {}
            snapshot = {
                "phases": prev.get("phases", []),
                "agents": prev.get("agents", []),
                "totalTokens": prev.get("totalTokens", 0),
                "totalToolCalls": prev.get("totalToolCalls", 0),
                "agentCount": prev.get("agentCount", 0),
            }

        status = self._workflow_status(subtype, data)
        snapshot["name"] = cached.get("name") or "Workflow"
        snapshot["status"] = status
        summary = data.get("summary") or data.get("description")
        if summary:
            snapshot["summary"] = str(summary)[:2000]

        cached["snapshot"] = snapshot
        # The workflow's agent record carries the same snapshot.
        self.agents.set_workflow_snapshot(session_id, tool_use_id, snapshot)
        await broadcaster.broadcast_workflow_progress(session_id, tool_use_id, snapshot)

        if status in ("completed", "failed", "stopped"):
            try:
                await self.db.merge_workflow_into_call(session_id, tool_use_id, snapshot)
            except Exception as e:  # persistence is best-effort
                logger.debug("merge_workflow_into_call failed for %s: %s", tool_use_id, e)

    @staticmethod
    def _workflow_status(subtype: str, data: dict) -> str:
        """Map a task_* system message to a workflow status string
        (running / completed / failed / stopped)."""
        if subtype in ("task_started", "task_progress"):
            return "running"
        if subtype == "task_updated":
            patch = data.get("patch") or {}
            s = str(patch.get("status") or "")
            if s == "killed":
                return "stopped"
            return s or "running"
        if subtype == "task_notification":
            return str(data.get("status") or "completed")
        return "running"

    def get_live_workflow_tokens(self, session_id: str) -> int:
        """Sum of subagent output tokens across the session's live
        ``Workflow`` snapshots.

        This is the only mid-turn spend signal the Claude backend offers:
        real cost lands in ``session_usage`` at turn end, but a workflow
        run's whole life can be one long turn. The budget monitor prices
        these tokens as output tokens for an in-flight estimate; settled
        workflows are pruned from the registry right around the time
        their real cost is recorded, so recorded + live never double
        counts across turns.
        """
        reg = self._workflows.get(session_id) or {}
        total = 0
        for entry in reg.values():
            snap = entry.get("snapshot") or {}
            try:
                total += int(snap.get("totalTokens") or 0)
            except (TypeError, ValueError):
                continue
        return total

    @staticmethod
    def _derive_workflow_name(tool_input: Any) -> str:
        """Best-effort workflow name: the ``name`` arg for a named workflow,
        else ``meta.name`` parsed from an inline script, else "Workflow"."""
        if not isinstance(tool_input, dict):
            return "Workflow"
        name = tool_input.get("name")
        if isinstance(name, str) and name.strip():
            return name.strip()
        script = tool_input.get("script")
        if isinstance(script, str):
            m = re.search(r"name\s*:\s*['\"]([^'\"]+)['\"]", script)
            if m:
                return m.group(1)
        return "Workflow"

    @staticmethod
    def _fold_workflow_snapshots(
        ordered_blocks: list | None, wf_reg: dict | None,
    ) -> None:
        """Attach cached workflow snapshots onto their ``Workflow`` tool_call
        blocks (in place), so a settled-within-turn workflow persists its tree."""
        if not wf_reg or not ordered_blocks:
            return
        for ob in ordered_blocks:
            if not isinstance(ob, dict) or ob.get("type") != "tool_call":
                continue
            snap = (wf_reg.get(ob.get("tool_use_id")) or {}).get("snapshot")
            if snap:
                ob["workflow"] = snap

    def _stamp_agent_ids(self, session_id: str, ordered_blocks: list | None) -> None:
        """Set ``agent_id`` on every spawning ``tool_call`` block whose agent
        record is known (in place)."""
        if not ordered_blocks:
            return
        for block in ordered_blocks:
            if not isinstance(block, dict) or block.get("type") != "tool_call":
                continue
            tool_use_id = block.get("tool_use_id")
            if not tool_use_id or kind_for_spawn(block.get("tool"), block.get("input")) is None:
                continue
            agent_id = self.agents.agent_id_for_spawn(session_id, tool_use_id)
            if agent_id:
                block["agent_id"] = agent_id

    @staticmethod
    def _build_workflow_snapshot(wp: list) -> dict:
        """Normalize the CLI's flat ``workflow_progress`` list into a
        {phases, agents, totals} snapshot for the UI."""
        phases: list[dict] = []
        agents: list[dict] = []
        for e in wp:
            if not isinstance(e, dict):
                continue
            etype = e.get("type")
            if etype == "workflow_phase":
                phases.append({"index": e.get("index"), "title": e.get("title")})
            elif etype == "workflow_agent":
                summary = e.get("lastToolSummary")
                agents.append({
                    "label": e.get("label"),
                    "phaseIndex": e.get("phaseIndex"),
                    "phaseTitle": e.get("phaseTitle"),
                    "state": e.get("state"),
                    "model": e.get("model"),
                    "tokens": e.get("tokens"),
                    "toolCalls": e.get("toolCalls"),
                    "lastToolName": e.get("lastToolName"),
                    "lastToolSummary": str(summary)[:200] if summary else None,
                    "durationMs": e.get("durationMs"),
                })
        total_tokens = sum(int(a.get("tokens") or 0) for a in agents)
        total_tool_calls = sum(int(a.get("toolCalls") or 0) for a in agents)
        return {
            "phases": phases,
            "agents": agents,
            "totalTokens": total_tokens,
            "totalToolCalls": total_tool_calls,
            "agentCount": len(agents),
        }

    def _prune_turn_state(self, session_id: str) -> None:
        """A new user turn starts: what settled since the last turn no longer
        explains the next autonomous turn (and leaves the legacy chip list).

        Settled workflows are dropped too (terminal snapshot already
        broadcast + persisted); running ones stay so late progress still
        maps back.
        """
        self.agents.clear_turn_triggers(session_id)
        self._prune_settled_workflows(session_id)

    def _prune_settled_workflows(self, session_id: str) -> None:
        """Drop terminal Workflow snapshots from the live registry.

        Called both at next-turn start (via _prune_turn_state) and at the END
        of _finalize_turn: the moment a turn's real cost lands in
        session_usage, settled snapshots must stop counting toward
        get_live_workflow_tokens or budget metering double-counts them.
        """
        wf_reg = self._workflows.get(session_id)
        if wf_reg:
            terminal = {"completed", "failed", "stopped"}
            for tuid in [
                t for t, e in wf_reg.items()
                if (e.get("snapshot") or {}).get("status") in terminal
            ]:
                del wf_reg[tuid]
            if not wf_reg:
                self._workflows.pop(session_id, None)

    async def _finalize_turn(
        self, session_id: str, st: _TurnState, channel: str | None,
        bump_updated_at: bool = True,
        persist_message: bool = True,
    ) -> TurnOutcome:
        """Persist the turn (``_persist_turn``), then publish its outcome."""
        try:
            await self._persist_turn(
                session_id, st, channel, bump_updated_at=bump_updated_at,
                persist_message=persist_message,
            )
        except asyncio.CancelledError:
            self._end_turn(session_id, TurnOutcome("interrupted", "stopped while saving the turn"))
            raise
        except Exception as e:
            self._end_turn(session_id, TurnOutcome("failed", f"turn not persisted: {e}"))
            raise
        outcome = self._end_turn(
            session_id, TurnOutcome(st.status, st.error, terminated=st.terminated),
        )
        if outcome.ok and session_id in self._titles_due:
            self._schedule_outcome_title(session_id)
        return outcome

    async def _persist_turn(
        self, session_id: str, st: _TurnState, channel: str | None,
        bump_updated_at: bool = True,
        persist_message: bool = True,
    ) -> None:
        """Persist a completed turn and emit the terminal ``done`` event.

        Shared by user runs and autonomous turns: stores the assistant
        message (with interleaved blocks), persists the SDK session id,
        records usage/cost, broadcasts ``done``, and touches the idle
        timer.

        ``bump_updated_at=False`` leaves the session's sidebar position
        alone — passed for turns the user never asked for (a fired wakeup,
        a background task settling), which are continuations of work that
        was already visible rather than new activity.

        ``persist_message=False`` stores no assistant message but still
        records usage and broadcasts ``done``: an autonomous turn that
        produced nothing visible must not leave an empty "Background
        continuation" row behind.
        """
        # Merge tool results into tool_calls_log
        self._merge_tool_results(st.tool_calls_log, st.tool_results_map)

        # Fold the latest dynamic-workflow snapshot onto its ``Workflow`` block
        # so the panel reconstructs after reload. This covers workflows that
        # settle *within* the launching turn — before the message row exists,
        # so the out-of-band merge_workflow_into_call has nothing to patch.
        # Longer workflows that settle after finalize are handled by that merge.
        self._fold_workflow_snapshots(st.ordered_blocks, self._workflows.get(session_id))

        # Spawning calls name the agent record they started, so the history
        # links each Agent/Workflow/Monitor card to its live roster entry.
        self._stamp_agent_ids(session_id, st.ordered_blocks)

        # Assistant output has no actor_id: ``role`` records model authorship,
        # while actor_id identifies principals that supplied input. Causal
        # attribution to the prompting actor is not stored.
        last = {
            "role": "assistant", "content": st.full_response_text,
            "channel": channel,
            "thinking": st.thinking_text if st.thinking_text else None,
            "blocks": st.ordered_blocks[st.block_floor:] or None,
            "native_turn_id": st.native_turn_id,
            "bump_updated_at": bump_updated_at,
            "actor": None,
        }
        if st.parts:
            # The steered messages and the reply around them: one write.
            await self._store_turn_rows(session_id, [
                *self._turn_part_rows(st, channel, bump_updated_at),
                *([last] if persist_message else []),
            ])
        elif persist_message:
            await self.sessions.add_message(session_id, **last)

        # Persist SDK session ID and update status
        if st.sdk_session_id:
            await self.sessions.mark_active(
                session_id,
                sdk_session_id=st.sdk_session_id,
                connected_at=await self.get_client_connected_at_async(session_id),
            )
            backend = self._backend_for_live_session(session_id)
            await self.db.bind_native_thread(
                backend.name, st.sdk_session_id, session_id,
            )
            if st.native_id_from_result and session_id in self._fork_sources:
                # The runtime finished a turn in the fork's own conversation:
                # from now on the fork resumes it.
                await self._clear_fork_source(session_id)

        # Persist usage for context bar on session switch. A window that came
        # with the turn counts first (codex, via thread/tokenUsage/updated;
        # a compact, which measures). A turn without one asks the runtime,
        # which knows the window that it compacts at.
        reported_window = (st.result_meta or {}).get("context_window")
        context_tokens = (st.result_meta or {}).get("context_tokens")
        stopped: asyncio.CancelledError | None = None
        if st.last_usage and not reported_window and not st.context_asked:
            st.context_asked = True
            try:
                measured = await self._context_at_turn_end(session_id)
            except asyncio.CancelledError as stop:
                # A stop or a shutdown while the runtime was asked. The reply
                # is stored by now: the turn's usage and cost are recorded
                # and its ``done`` goes out, as with a runtime that did not
                # answer, and then the stop goes on (the end of this method).
                measured, stopped = None, stop
            if measured is not None:
                reported_window = _positive_int(measured.get("max_tokens"))
                if context_tokens is None:
                    # How full the context is now: the context bar shows it
                    # in place of an estimate from the turn's usage.
                    context_tokens = _positive_int(measured.get("total_tokens"))
        if reported_window:
            max_context = int(reported_window)
        else:
            # The runtime said nothing: the model's window, as configured.
            max_context = (
                1_048_576
                if self.config.agent.context_1m_enabled_for(st.last_model)
                else 200_000
            )
            # A runtime that was given a size compacts at it (it caps the
            # size at the model's window), so the meter counts up to it.
            window = self._session_windows.get(session_id)
            if window:
                max_context = min(max_context, window)
        num_turns = (st.result_meta or {}).get("num_turns") or 1
        if context_tokens is None and st.last_call is not None and st.last_call in st.calls:
            # Neither the backend nor the runtime said how full the context
            # is: the last model call's context from the live cost tally,
            # else the turn's usage averaged over its calls (in the UI).
            latest = st.calls[st.last_call][1]
            context_tokens = sum(
                int(latest.get(k) or 0)
                for k in ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens")
            ) or None
        session_cost_usd: float | None = None
        # Whether the runtime reported the turn's cost. Usage alone isn't
        # that: a compact stores its measured context without any, and a
        # usage of zeros is still a dict.
        billed = False
        if st.last_usage:
            usage_data = {
                **st.last_usage,
                "max_context_tokens": max_context,
                "num_turns": num_turns,
            }
            if context_tokens is not None:
                usage_data["context_tokens"] = context_tokens
            session_record = await self.db.get_session(session_id)
            meta = json.loads(session_record.get("metadata") or "{}") if session_record else {}
            meta["last_usage"] = usage_data
            bound_model = self._session_models.get(session_id)
            if st.last_model and bound_model:
                # Baseline for serving-model change detection across
                # restarts (see _track_serving_model), with the model that
                # the turn ran under: it counts only for that one.
                meta["observed_model"] = st.last_model
                meta["observed_under"] = bound_model

            # Extract server_tool_use counts
            server_tool = st.last_usage.get("server_tool_use") or {}
            web_search = server_tool.get("web_search_requests", 0)
            web_fetch = server_tool.get("web_fetch_requests", 0)

            # Calculate per-turn cost. Semantics depend on the backend
            # (cost_is_cumulative capability):
            #
            # * Claude: the SDK's total_cost_usd is *cumulative*, NOT
            #   per-invocation.  We track the last known cumulative value
            #   in session metadata and compute the delta for this turn.
            #   A new client sets that value to where its counter starts
            #   (_get_or_create_client).  If the counter is below it all
            #   the same, compute_turn_cost attributes the new cumulative
            #   to this turn.
            # * Codex: the backend returns THIS turn's nullable billed cost,
            #   explicit cost basis, and (for ChatGPT auth) a separate
            #   API-equivalent estimate. Cumulative bookkeeping stays untouched.
            from nerve.db.usage import compute_turn_cost, extract_cache_ttl_split
            sdk_cost = (st.result_meta or {}).get("total_cost_usd")
            billed = sdk_cost is not None
            cost_is_cumulative = self._backend_for_live_session(
                session_id,
            ).capabilities.cost_is_cumulative
            if cost_is_cumulative:
                prev_cumulative = meta.get("_sdk_cumulative_cost", 0) or 0
                turn_cost, cost_source = compute_turn_cost(
                    sdk_cost, prev_cumulative, st.last_usage, model=st.last_model,
                )
                if cost_source == "sdk_reset":
                    logger.info(
                        "SDK cost counter of %s is below its baseline "
                        "(%.4f < %.4f); attributing new cumulative to this turn",
                        session_id, sdk_cost, prev_cumulative,
                    )
                elif cost_source == "estimate_backstop":
                    logger.warning(
                        "SDK reported no turn cost (cumulative %.4f, prev %.4f) "
                        "despite token traffic for %s — using token-based "
                        "estimate $%.4f",
                        sdk_cost, prev_cumulative, session_id, turn_cost,
                    )
                if sdk_cost is not None:
                    meta["_sdk_cumulative_cost"] = sdk_cost
                cost_basis = "api_billed"
                estimated_cost = None
            else:
                turn_cost = float(sdk_cost) if sdk_cost is not None else None
                cost_source = (st.result_meta or {}).get("cost_basis") or "unknown"
                cost_basis = cost_source
                estimated_cost = (st.result_meta or {}).get("estimated_cost_usd")

            # Save metadata (includes _sdk_cumulative_cost update). The keys
            # of this turn go into the row as it is now, under the session's
            # metadata lock: another writer (the chat's Daybreak switch) can
            # have changed the row since this turn read it.
            async with self._metadata_lock(session_id):
                current = self._row_metadata(await self.db.get_session(session_id))
                current.update({
                    key: meta[key]
                    for key in (
                        "last_usage", "observed_model", "observed_under",
                        "_sdk_cumulative_cost",
                    )
                    if key in meta
                })
                await self.db.update_session_metadata(session_id, current)

            # The Anthropic API splits cache_creation by TTL:
            #   usage.cache_creation.ephemeral_5m_input_tokens  (1.25x base)
            #   usage.cache_creation.ephemeral_1h_input_tokens  (2.00x base)
            # Older API responses omit the split; the aggregate still
            # lives in cache_creation_input_tokens.
            cache_5m, cache_1h = extract_cache_ttl_split(st.last_usage)

            # Persist per-turn usage to session_usage table
            await self.db.record_turn_usage(
                session_id=session_id,
                input_tokens=st.last_usage.get("input_tokens", 0),
                output_tokens=st.last_usage.get("output_tokens", 0),
                cache_creation=st.last_usage.get("cache_creation_input_tokens", 0),
                cache_read=st.last_usage.get("cache_read_input_tokens", 0),
                cache_creation_5m=cache_5m,
                cache_creation_1h=cache_1h,
                max_context=max_context,
                model=st.last_model,
                cost_usd=turn_cost,
                cost_basis=cost_basis,
                estimated_cost_usd=estimated_cost,
                duration_ms=(st.result_meta or {}).get("duration_ms"),
                duration_api_ms=(st.result_meta or {}).get("duration_api_ms"),
                num_turns=num_turns,
                web_search_requests=web_search,
                web_fetch_requests=web_fetch,
            )

            if turn_cost:
                await self.db.add_session_cost(session_id, turn_cost)
            # The session's total as stored now (a side question can add to
            # it at the same time): the live estimate counts on from it.
            record = await self.db.get_session(session_id)
            session_cost_usd = float((record or {}).get("total_cost_usd") or 0.0)
            live = self._live_usage.get(session_id)
            if live is not None:
                # How far the live estimate ran from the billed cost.
                logger.info(
                    "Session %s: live estimate $%.4f (calls $%.4f + agents $%.4f, "
                    "%d calls) vs billed $%.4f for the turn",
                    session_id,
                    live["turn_cost_usd"] + live["agents_cost_usd"],
                    live["turn_cost_usd"], live["agents_cost_usd"], live["calls"],
                    turn_cost or 0.0,
                )

        # The turn's cost is now recorded — settled Workflow snapshots must
        # leave the live registry or budget metering double-counts them.
        self._prune_settled_workflows(session_id)

        self._live_usage.pop(session_id, None)
        agents_base: float | None
        if billed:
            # The billed total now covers the agents' spend so far: estimates
            # from here count the agents' cost since this point.
            agents_base = self._agents_cost_now(session_id)
            self._agents_cost_base[session_id] = agents_base
        else:
            # Nothing was billed (a failed compact, a turn without usage):
            # the agents' spend since the last billed turn is still not in
            # the total, so the base stays where it was.
            agents_base = self._agents_cost_base.get(session_id)

        await broadcaster.broadcast_done(
            session_id,
            usage=st.last_usage,
            max_context_tokens=max_context,
            num_turns=num_turns,
            context_tokens=context_tokens,
            session_cost_usd=session_cost_usd,
            agents_cost_base=agents_base,
        )
        self.sessions.touch(session_id)
        if stopped is not None:
            raise stopped

    # ------------------------------------------------------------------ #
    #  Run agent                                                           #
    # ------------------------------------------------------------------ #

    async def run(
        self,
        session_id: str,
        user_message: str,
        source: str = "web",
        channel: str | None = None,
        model: str | None = None,
        effort_override: str | None = None,
        internal: bool = False,
        images: list[dict[str, Any]] | None = None,
        image_refs: list[dict[str, Any]] | None = None,
        bump_updated_at: bool = True,
        *,
        actor: Actor | None,
        cause: CauseArg = CAUSE_FROM_ACTOR,
        client_msg_id: str | None = None,
        origin: str | None = None,
        drop_leading_thinking: bool = False,
        mode: str = "queue",
        steer_window: int | None = None,
        listener: TurnListener | None = None,
        chat_only: bool = False,
    ) -> str:
        """Run the agent for a user message and return the final text response.

        Runs of one session are serialized by its run lock. A run that finds
        the lock held is listed in the session's turn queue (``queue_update``
        to every client) until it gets the lock; the queue runs in its order
        (:meth:`reorder_queue` changes it). Its sender may cancel it there
        (:meth:`cancel_queued_turn`), and then it returns ``""`` having
        persisted nothing. Stop never touches queued runs.

        Args:
            actor: Who supplied ``user_message``. The person who typed it for
                      a web, WebSocket or API turn; the agent's system
                      principal when the instance composed the prompt itself
                      (cron, a wakeup, a plan revision, a workflow leg). It is
                      stored on the persisted user message and on the session
                      if this run has to create one — never on the assistant's
                      reply, whose authorship is its ``role``. Required
                      keyword-only: an autonomous caller must say so rather
                      than inherit a person's identity by omission.
            cause: The session's cause, used only when this run creates the
                      session: an :class:`Actor`, an actor ID, or ``None``
                      for unknown. The default is the actor. An existing
                      session keeps its stored cause (see
                      :meth:`session_cause`), whoever sends the message.
            internal: If True, the user_message is a system-generated trigger
                      (e.g., background task completion) and won't be stored in
                      DB or shown in the UI.
            images: Optional list of image dicts with keys ``type``,
                    ``media_type``, and ``data`` (base64-encoded).
            image_refs: Optional metadata about uploaded files for persisting
                        in the user message blocks column (web uploads only).
            bump_updated_at: Whether the turn counts as activity that re-sorts
                      the sidebar. Callers pass False for a turn the user
                      never asked for — a self-scheduled ``ScheduleWakeup``
                      loop tick — so a session working through a loop keeps
                      its place in the list. Deliberately NOT inferred from
                      ``internal``: that flag only means "don't persist the
                      trigger message", and plenty of internal turns (a
                      run-later deferral, the star hook) are user-requested.
            client_msg_id: The sender's id for this message. A repeat (a
                      client retrying after a dropped socket) within 10
                      minutes runs nothing and returns ``""``; clients match
                      the queue entry and the started turn by it.
            origin: Label of where the message came from, shown on its queue
                      entry (``"web"``, ``"api"``, a channel name). Defaults
                      to ``source``.
            drop_leading_thinking: If True, the thinking that comes before
                      the turn's first text or tool call is neither broadcast
                      nor stored with the reply. Thinking after that is kept.
                      The onboarding conversation's first turn uses it, so
                      that the chat opens with the greeting.
            mode: ``"steer"``: while a turn of the session runs on a runtime
                      that can steer, the message goes into that turn (the
                      model reads it at its next step) and this run returns
                      ``""`` at once; the reply comes in the running turn.
                      Where the turn cannot take it, the message is queued.
                      ``"queue"`` (the default): it waits for the turn to end.
            steer_window: With ``mode="steer"``: the steering window
                      (:meth:`steer_window`) that was open when the message
                      arrived. A later one does not take it.
            listener: Gets the session's events from the moment this run
                      holds the run lock until it gives the lock to the next
                      run, except while the run drains autonomous turns
                      before its own turn: the events of this run's turn. It
                      also gets the error event when run() refuses this run
                      before it holds the lock. A channel sends its reply
                      with it, so that the reply of another turn does not go
                      to the channel.
            chat_only: The instance starts this turn itself and nobody reads
                      its result: a fired wakeup, a "Run later" message, the
                      continuation after a restart, the wake-up when a
                      session that this one started ends a turn. Its reply
                      goes to the session's chat only, so in a chat of the
                      web UI it takes steered messages, as a turn that a
                      message of the web chat starts does. A caller that
                      gets the reply (a channel, the API, a cron job) must
                      not pass it.

        Raises:
            NotAcceptingTurnsError: the engine is draining. The user message
                      is not stored, the session's clients get an error
                      event, and a queued run leaves the queue with the
                      reason ``refused``.
        """
        return (await self._run_turn(
            session_id=session_id,
            user_message=user_message,
            source=source,
            channel=channel,
            model=model,
            effort_override=effort_override,
            internal=internal,
            images=images,
            image_refs=image_refs,
            bump_updated_at=bump_updated_at,
            actor=actor,
            cause=cause,
            client_msg_id=client_msg_id,
            origin=origin,
            drop_leading_thinking=drop_leading_thinking,
            mode=mode,
            steer_window=steer_window,
            listener=listener,
            chat_only=chat_only,
        )).text

    async def run_turn(
        self,
        session_id: str,
        user_message: str,
        source: str = "web",
        channel: str | None = None,
        *,
        actor: Actor | None,
        client_msg_id: str | None = None,
        origin: str | None = None,
    ) -> TurnResult:
        """:meth:`run` for a message, and how the turn of this run ended.

        The arguments are those of :meth:`run`. The outcome is the one of this
        run's own turn: ``interrupted`` when its sender cancelled it while it
        waited in the queue, or when it was dropped as a repeated message
        (it stored nothing then), else the outcome of the turn that it
        stored. Raises what :meth:`run` raises.
        """
        return await self._run_turn(
            session_id=session_id,
            user_message=user_message,
            source=source,
            channel=channel,
            actor=actor,
            client_msg_id=client_msg_id,
            origin=origin,
        )

    async def _run_turn(
        self,
        session_id: str,
        user_message: str,
        source: str = "web",
        channel: str | None = None,
        model: str | None = None,
        effort_override: str | None = None,
        internal: bool = False,
        images: list[dict[str, Any]] | None = None,
        image_refs: list[dict[str, Any]] | None = None,
        bump_updated_at: bool = True,
        *,
        actor: Actor | None,
        cause: CauseArg = CAUSE_FROM_ACTOR,
        client_msg_id: str | None = None,
        origin: str | None = None,
        drop_leading_thinking: bool = False,
        compact: bool = False,
        mode: str = "queue",
        requeued: bool = False,
        steer_window: int | None = None,
        next_run: NextRunFn | None = None,
        listener: TurnListener | None = None,
        chat_only: bool = False,
    ) -> TurnResult:
        """``run()`` plus how the invocation's turn ended. ``compact``: the
        turn is the compact of :meth:`compact_session`, not a message.
        ``requeued``: a steered message that its turn did not read
        (:meth:`_requeue_steers`); its ``client_msg_id`` is already taken.
        ``next_run``: reads the next scheduled run of the cron job that runs
        the turn, which its time notes name.

        The engine records the start and the end of each run that is not a
        repeated message, in the session event ``turn`` (see
        :mod:`nerve.agent.turn_records`)."""
        # Resolved before the lock: an invalid cause fails here, before the
        # session is marked as running.
        cause_id = resolve_cause(actor, cause)
        if (
            client_msg_id and not requeued
            and self._is_duplicate_client_msg(session_id, client_msg_id)
        ):
            logger.info(
                "Session %s: dropped a repeated message (client_msg_id %s)",
                session_id, client_msg_id,
            )
            await self._emit_queue_update(session_id, removed=[{
                "queue_id": None, "client_msg_id": client_msg_id, "reason": "duplicate",
            }])
            return TurnResult("", TurnOutcome("interrupted", "dropped as a repeated message"))
        if mode == "steer" and not (internal or compact or requeued) and await self._try_steer(
            session_id, user_message, source=source, channel=channel,
            origin=origin, model=model, images=images, image_refs=image_refs,
            actor=actor, client_msg_id=client_msg_id, steer_window=steer_window,
        ):
            # In the running turn: its record covers the message.
            return TurnResult("", TurnOutcome("completed"))
        record = TurnRecord(
            self.db, session_id, checked_through=self._turns_checked_through,
            delivery=_current_turn_options().delivery,
        )
        try:
            result = await self._run_recorded(
                session_id, user_message, source, channel, model,
                effort_override=effort_override, internal=internal,
                images=images, image_refs=image_refs,
                bump_updated_at=bump_updated_at, actor=actor,
                cause_id=cause_id, client_msg_id=client_msg_id, origin=origin,
                drop_leading_thinking=drop_leading_thinking,
                compact=compact, record=record, next_run=next_run,
                listener=listener, chat_only=chat_only,
            )
        except asyncio.CancelledError:
            # A run that ends before it holds the run lock (a turn that ran
            # has its end already).
            await record.end("interrupted", self._cancelled_turn_reason())
            raise
        except Exception as e:
            await record.end("failed", str(e))
            raise
        await record.end(result.outcome.status, result.outcome.error)
        return result

    @property
    def turns_checked_through(self) -> int | None:
        """The highest session event ID after this process's startup check of
        the turns that the last process left running, or ``None`` when this
        engine made no check: an event with a higher ID is of this process."""
        return self._turns_checked_through

    def _cancelled_turn_reason(self) -> str:
        return "gateway shutdown" if self._shutting_down else "cancelled"

    async def _run_recorded(
        self,
        session_id: str,
        user_message: str,
        source: str,
        channel: str | None,
        model: str | None,
        *,
        effort_override: str | None,
        internal: bool,
        images: list[dict[str, Any]] | None,
        image_refs: list[dict[str, Any]] | None,
        bump_updated_at: bool,
        actor: Actor | None,
        cause_id: str | None,
        client_msg_id: str | None,
        origin: str | None,
        drop_leading_thinking: bool,
        compact: bool,
        record: TurnRecord,
        next_run: NextRunFn | None = None,
        listener: TurnListener | None = None,
        chat_only: bool = False,
    ) -> TurnResult:
        """The run of :meth:`_run_turn`: the queue, the run lock and the turn.
        ``record`` writes the start of the turn, and, with the run lock
        still held, its end: the session has turn work until the end of its
        turn is recorded, however the turn ends. ``listener`` is on the
        session's channel while this run holds the run lock."""
        if not self._accepting_turns:
            await self._refuse_turn(
                session_id, client_msg_id=client_msg_id, listener=listener,
            )
        # Serialize runs per session — messages for the same session wait
        # in the session's queue instead of failing with "already running",
        # and are listed while they wait. The run lock goes to the first
        # entry of the queue (_pass_run_lock), so the queue order is the run
        # order. The lock stays held while runs are queued.
        lock = self._session_locks.setdefault(session_id, asyncio.Lock())
        entry: QueuedTurn | None = None
        if lock.locked():
            entry = self._enqueue_turn(
                session_id, content=user_message, client_msg_id=client_msg_id,
                source=origin or source, internal=internal, actor=actor,
            )
        try:
            if entry is None:
                await lock.acquire()  # free: returns at once
            else:
                # Inside the try: a cancel here still dequeues.
                await self._emit_queue_update(session_id)
                await entry.granted
        except asyncio.CancelledError:
            if entry is not None:
                if entry.granted.done() and not entry.granted.cancelled():
                    # The lock came to this run in the same instant as the
                    # cancel: give it to the next run.
                    self._pass_run_lock(session_id, lock)
                self._dequeue_turn(session_id, entry)
                await self._emit_queue_update(session_id, removed=[{
                    "queue_id": entry.queue_id, "client_msg_id": entry.client_msg_id,
                    "reason": "cancelled",
                }])
                if entry.cancelled_by_request:
                    # Cancelled from the queue by its sender: nothing ran and
                    # nothing was persisted. The cancel was for this wait
                    # only, so the caller's task carries on normally.
                    task = asyncio.current_task()
                    if task is not None:
                        task.uncancel()
                    return TurnResult("", TurnOutcome("interrupted", "cancelled while queued"))
            raise
        turn_task = asyncio.current_task()
        try:
            if listener is not None:
                self._add_turn_listener(session_id, listener)
            # Check again: a drain can start while this run waits in the
            # queue. Its entry then leaves the queue as refused, not started.
            if not self._accepting_turns:
                await self._refuse_turn(
                    session_id, entry=entry, client_msg_id=client_msg_id,
                )
            # The Stop target from the moment this run holds the run lock:
            # Stop reaches the turn, never a message queued behind it.
            self.sessions.set_turn_task(session_id, turn_task)
            # The session can be archived or deleted before this run holds
            # the lock, or while it waits in the queue. No await since the
            # lock (see SessionManager.closing).
            closed = (
                self.sessions.closing_reason(session_id)
                or await self.db.closed_session_reason(session_id)
            )
            if closed:
                await self._refuse_turn(
                    session_id, entry=entry, client_msg_id=client_msg_id,
                    error=SessionClosedError(closed),
                )
            if entry is not None or client_msg_id:
                await self._emit_queue_update(session_id, removed=[{
                    "queue_id": entry.queue_id if entry is not None else None,
                    "client_msg_id": client_msg_id, "reason": "started",
                }])
            if internal or compact:
                # A turn that stores no message starts here; a turn of a
                # message starts when _run_inner stores the message.
                await record.start()
            # A turn whose reply goes to the chat only takes steered
            # messages: one that a message of the web chat starts (from its
            # socket, or an answer given there to a question of the agent),
            # and one that the instance starts itself in a chat of the web
            # UI (``chat_only``). The reply of a channel, API or cron turn
            # goes to its own sender, who must not get what a person in the
            # chat steered in.
            takes_steers = (origin == "web" and channel == "web" and not internal) or (
                chat_only and await self._is_web_chat(session_id)
            )
            result = await self._run_locked(
                session_id, user_message, source, channel, model,
                effort_override=effort_override, internal=internal,
                images=images, image_refs=image_refs,
                bump_updated_at=bump_updated_at, actor=actor,
                cause_id=cause_id,
                drop_leading_thinking=drop_leading_thinking,
                compact=compact,
                on_user_message=record.start,
                takes_steers=takes_steers,
                next_run=next_run,
            )
            await record.end(result.outcome.status, result.outcome.error)
            return result
        except asyncio.CancelledError:
            await record.end("interrupted", self._cancelled_turn_reason())
            raise
        except Exception as e:
            await record.end("failed", str(e))
            raise
        finally:
            self.sessions.clear_turn_task(session_id, turn_task)
            if listener is not None:
                self._remove_turn_listener(session_id, listener)
            self._pass_run_lock(session_id, lock)

    async def _run_locked(
        self,
        session_id: str,
        user_message: str,
        source: str,
        channel: str | None,
        model: str | None,
        *,
        effort_override: str | None,
        internal: bool,
        images: list[dict[str, Any]] | None,
        image_refs: list[dict[str, Any]] | None,
        bump_updated_at: bool,
        actor: Actor | None,
        cause_id: str | None,
        drop_leading_thinking: bool = False,
        compact: bool = False,
        on_user_message: Callable[[int], Awaitable[None]] | None = None,
        takes_steers: bool = False,
        next_run: NextRunFn | None = None,
    ) -> TurnResult:
        """The turn of :meth:`run`, with the run lock held: framing
        (buffering, running state, ``session_running``) around
        :meth:`_run_inner`, or around :meth:`_compact_inner` for a compact."""
        async with self._semaphore:
            # Buffered from here: a run cancelled while it waits for a slot
            # leaves no buffer behind.
            broadcaster.start_buffering(session_id)
            # Check again: a drain can start after the check in _run_turn,
            # for example while this turn waits for a concurrency slot. No
            # await between this check and mark_running, so drain() cannot
            # miss this turn.
            if not self._accepting_turns:
                broadcaster.stop_buffering(session_id)
                await self._refuse_turn(session_id)
            # Clear any stale deferred-stop flag left over from a *previous*
            # turn.  If /stop arrived while the old turn was still cleaning up
            # (mark_not_running hadn't run yet), the flag lingers and would
            # immediately kill this brand-new turn.  Flags set *during* this
            # turn's client init are unaffected — they're created after
            # mark_running below.
            self.sessions.pop_stop_request(session_id)
            self.sessions.mark_running(session_id)
            # Mark the turn as in flight so the finally below can
            # detect "ended without sending done/stopped/error" and
            # ship a synthetic done.  Clearing happens automatically
            # when a terminal event is broadcast.
            broadcaster.mark_turn_open(session_id)
            # Notify all connected clients that this session started running
            await self._broadcast_session_running(session_id, True)
            # No await from here to the try: its finally removes it.
            if channel is not None:
                self._run_channels[session_id] = channel
            try:
                if compact:
                    return await self._compact_inner(session_id, channel)
                return await self._run_inner(
                    session_id, user_message, source, channel, model,
                    effort_override=effort_override,
                    internal=internal, images=images,
                    image_refs=image_refs,
                    bump_updated_at=bump_updated_at,
                    actor=actor,
                    cause_id=cause_id,
                    drop_leading_thinking=drop_leading_thinking,
                    on_user_message=on_user_message,
                    takes_steers=takes_steers,
                    next_run=next_run,
                )
            finally:
                # The turn's rows are stored before anything that follows it.
                await self._await_turn_write(session_id)
                # Steered messages that the turn did not read run next.
                await self._end_steering(session_id, run_ended=True)
                self.sessions.mark_not_running(session_id)
                self._run_channels.pop(session_id, None)
                self._active_channel.pop(session_id, None)
                # Also when the turn ended without a terminal event: the
                # next turn must not start with this one's estimate.
                self._drop_live_usage(session_id)
                # Backstop: if _run_inner exited without broadcasting
                # done/stopped/error (post-stream DB exception, hung
                # CLI cancelled by an outer mechanism, etc.), the
                # frontend never learned the turn ended and is still
                # showing "thinking..." even though the server has
                # cleared is_running.  Ship a synthetic done so the
                # streaming UI exits cleanly.
                if broadcaster.is_turn_open(session_id):
                    logger.warning(
                        "Session %s ended without a terminal event "
                        "(done/stopped/error); sending synthetic done "
                        "so the frontend exits streaming state",
                        session_id,
                    )
                    try:
                        await broadcaster.broadcast_done(session_id)
                    except Exception as e:
                        logger.warning(
                            "Synthetic done broadcast failed for %s: %s",
                            session_id, e,
                        )
                        broadcaster.clear_turn_open(session_id)
                broadcaster.stop_buffering(session_id)
                # Notify all connected clients that this session stopped.
                # Carries pending work, so a session parked on a wakeup or
                # a background task stays "running" in the sidebar.
                await self._broadcast_session_running(session_id, False)

    async def _compact_inner(self, session_id: str, channel: str | None) -> TurnResult:
        """The compact turn of :meth:`compact_session`, framed by
        :meth:`_run_locked`. It ends like a turn of a message (cost, usage,
        ``done``, idle timer) but stores no message. With no live client, it
        starts one as a message does (see :meth:`_get_or_create_client`)."""
        st = _TurnState()
        compacted = False
        try:
            client = self.sessions.get_client(session_id)
            if client is None:
                client = await self._get_or_create_client(session_id, "web", None)
            # Autonomous turns that buffered since the last turn go first, as
            # before a message (see _run_inner).
            with self._turn_listener_off(session_id):
                await self._drain_pending_messages(
                    session_id, client, "web", channel, first_content_timeout=3.0,
                )
            broadcaster.mark_turn_open(session_id)
            await client.start_compact()
            async for event in client.receive_turn():
                if isinstance(event, SystemEvent) and event.subtype == COMPACT_BOUNDARY:
                    compacted = True
                elif isinstance(event, TurnCompleted):
                    self._record_turn_result(event, st)
                    break
                elif isinstance(event, (SystemEvent, CallUsage)) or _is_sidechain(event):
                    # Background agents go on while the conversation compacts,
                    # and the compact's own call shows in the running estimate.
                    await self._process_agent_event(session_id, event, st)
                # Text of the main chain is the runtime's answer to the
                # command ("No messages to compact"), not a reply: not shown.
        except asyncio.CancelledError:
            # A hard Stop: the runtime can be in the middle of the compact.
            st.status, st.error = "interrupted", "stopped by user"
            await self._discard_client(
                session_id, background_memorize=True, reason="force_stop",
            )
        except TurnRefusedError as e:
            # Nothing was sent: the client stays, as after a refused message.
            st.status, st.error = "failed", str(e)
        except Exception as e:  # noqa: BLE001 (the turn's outcome reports it)
            logger.warning("Compact failed for session %s: %s", session_id, e)
            st.status, st.error = "failed", str(e)
            await self._discard_client(
                session_id, background_memorize=True, reason="process_exit",
            )
        if st.result_meta is not None:
            # Claude's result of a compact reports no usage: measure the
            # context, which the context bar then shows (``context_tokens``).
            # Codex says it with the turn.
            st.context_asked = True
            context = await self.context_usage(session_id)
            if context is not None:
                st.last_usage = {**(st.last_usage or {}), "context_tokens": context["total_tokens"]}
                st.result_meta["context_window"] = context["max_tokens"]
        if st.status == "completed" and not compacted:
            if getattr(client, "turn_stopped", False) is True:
                st.status, st.error = "interrupted", "stopped by user"
            else:
                st.status, st.error = "failed", _NOTHING_TO_COMPACT
        outcome = await self._finalize_turn(session_id, st, channel, persist_message=False)
        return TurnResult("", outcome)

    async def _run_inner(
        self,
        session_id: str,
        user_message: str,
        source: str,
        channel: str | None,
        model: str | None,
        effort_override: str | None = None,
        internal: bool = False,
        images: list[dict[str, Any]] | None = None,
        image_refs: list[dict[str, Any]] | None = None,
        bump_updated_at: bool = True,
        *,
        actor: Actor | None,
        cause_id: str | None,
        drop_leading_thinking: bool = False,
        on_user_message: Callable[[int], Awaitable[None]] | None = None,
        takes_steers: bool = False,
        next_run: NextRunFn | None = None,
    ) -> TurnResult:
        # Ensure session exists in DB. ``cause_id`` applies only if the row
        # is created here.
        await self.sessions.get_or_create(
            session_id, source=source, actor=actor, cause=cause_id,
        )

        session = await self.db.get_session(session_id)

        if not internal and session:
            current_title = session.get("title")
            if current_title in (None, "", session_id):
                # One line: a title with a line break shows badly in a list.
                placeholder = " ".join(user_message[:40].split())
                if len(user_message) > 40:
                    placeholder = (
                        placeholder.rsplit(' ', 1)[0] + '...'
                        if ' ' in placeholder
                        else placeholder + '...'
                    )
                # Nerve sets the title: the system actor's change for the
                # session's cause, whoever sent the message.
                await self.db.update_session_title(
                    session_id, placeholder,
                    attribution=self._agent_attribution(session_id),
                    reason="placeholder", source="placeholder",
                )
                await broadcaster.broadcast(session_id, {
                    "type": "session_updated",
                    "session_id": session_id,
                    "title": placeholder,
                })
                asyncio.create_task(
                    self._generate_session_title(session_id, user_message),
                )
            if self.config.agent.outcome_titles and (
                current_title in (None, "", session_id)
                or (session.get("title_source") == "fork"
                    and session.get("status") == SessionStatus.CREATED.value)
            ):
                self._titles_due.add(session_id)
            else:
                self._titles_due.discard(session_id)

            # Store user message in DB (note attached images for display)
            db_text = _user_db_text(user_message, images)
            message_id = await self.sessions.add_message(
                session_id, "user", db_text, channel=channel,
                blocks=image_refs,
                actor=actor,
            )
            if on_user_message is not None:
                await on_user_message(message_id)

        # Turn accumulator — shared shape with the autonomous-turn drain.
        st = _TurnState(drop_leading_thinking=drop_leading_thinking)

        # Wakeup turns (fired by the cron-service sweep) carry a leading
        # marker block so the UI shows a "scheduled wakeup" chip. Persisted
        # in ordered_blocks (survives reload) and broadcast live below.
        if source == "wakeup":
            st.ordered_blocks.append({"type": "wakeup"})

        try:
            # Get or create persistent client for this session (a fork
            # branches from its stored source, see _get_or_create_client)
            client = await self._get_or_create_client(
                session_id, source, model,
                effort_override=effort_override,
            )

            # Check for deferred /stop that arrived while we were setting up
            if self.sessions.pop_stop_request(session_id):
                logger.info("Stop requested before agent turn — aborting session %s", session_id)
                return TurnResult("", self._end_turn(
                    session_id, TurnOutcome("interrupted", "stopped before the turn started"),
                ))

            # A runtime can refuse the turn (Codex: the chat's Daybreak
            # switch is on and its model has no program). Asked here, before
            # the turn takes its preamble and its agent notes, so that a
            # refused turn uses up nothing.
            refusal = await self._turn_refusal(client)
            if refusal:
                raise TurnRefusedError(refusal)

            # Drain autonomous-turn messages that buffered while no run was
            # active (background task settled in the race window before the
            # idle watcher claimed it).  Without this, receive_response()
            # below would consume the stale turn and terminate on ITS
            # ResultMessage — answering this message with the previous
            # turn's output (off-by-one desync).  The short first-content
            # timeout keeps a just-started autonomous turn from delaying
            # the user's message for long; if its content arrives later it
            # interleaves into this turn's stream (still rendered) and the
            # idle watcher self-heals the remainder.
            try:
                with self._turn_listener_off(session_id):
                    await self._drain_pending_messages(
                        session_id, client, source, channel,
                        first_content_timeout=3.0,
                    )
            except asyncio.CancelledError:
                raise
            except Exception as drain_err:
                logger.warning(
                    "Pre-query drain failed for session %s: %s",
                    session_id, drain_err,
                )
            # The drain's broadcast_done (if it processed a turn) cleared
            # the open-turn flag set by run(); re-arm it so the synthetic-
            # done backstop still covers THIS turn.
            broadcaster.mark_turn_open(session_id)
            # The tool calls from here on are of this turn: send_file, react
            # and send_sticker go to its channel. A tool call of an
            # autonomous turn that the drain ran does not.
            if channel is not None:
                self._active_channel[session_id] = channel

            # New user turn: what settled since the last turn is no longer
            # news (turn triggers, legacy chips, settled workflows).
            self._prune_turn_state(session_id)

            # Trailing wall-clock reminder. Precise time deliberately does
            # NOT live in the system prompt (only the date does): a
            # per-build timestamp there changes the prompt bytes on every
            # client rebuild, invalidating the prompt cache for the entire
            # conversation replay (see nerve/agent/cache_policy.py). As a
            # message-tail reminder it is fresher — per turn instead of per
            # client build — and costs nothing cache-wise. Not persisted to
            # the DB message (db_text above), so the UI stays clean.
            # The turn's clock starts here; the notes after its tool calls
            # count from this time (see _start_turn_clock).
            clock = self._start_turn_clock(session_id, next_run=next_run)
            # In the web chat the reminder also names the person who wrote the
            # message. An internal trigger is no one's message.
            sender = "" if internal else web_sender_name(actor, channel)
            query_text = self._with_time_note(user_message, images, clock, sender=sender)
            # A note of the sender of the turn (spawned sessions: the spend
            # so far; a skill that the person started), not stored either.
            turn_note = _current_turn_options().note
            if turn_note:
                query_text = f"{query_text}\n\n{turn_note}" if query_text else turn_note
            # Background work that ended outside the orchestrator's control
            # since its last turn (a gateway restart, the runtime ending, a
            # force stop, a model switch): the CLI cannot tell the model, so
            # one reminder goes with this turn. User stops are not noted (the
            # CLI reports them itself). Like the time note, never persisted.
            try:
                _agent_notes = await self.agents.take_orchestrator_notes(session_id)
            except Exception:  # noqa: BLE001 — a reminder never breaks a turn
                logger.debug("orchestrator notes failed for %s", session_id, exc_info=True)
                _agent_notes = None
            if _agent_notes:
                query_text = (
                    f"{query_text}\n\n{_agent_notes}" if query_text else _agent_notes
                )
            # Decisions of the skills library on proposals of this session
            # that went into its transcript and that no turn gave to the model
            # yet: data from a reviewer, never persisted with the user
            # message. Marked seen when the backend took this turn; an attempt
            # after that (a retry with a fresh client) does not carry it.
            _query_without_library_note = query_text
            _library_note, _library_noted = await self._library_decision_note(session_id)
            if _library_note:
                query_text = (
                    f"{query_text}\n\n{_library_note}" if query_text else _library_note
                )

            # Backend-neutral turn input: attachments pass through raw;
            # each backend converts to its native shape (Anthropic content
            # blocks / codex UserInput items) and applies its own escaping
            # rules (e.g. the Claude CLI's slash-command interception).
            turn_input = TurnInput(text=query_text, images=images)

            def _with_session_preamble(base: TurnInput) -> TurnInput:
                # Leading session-context block (static-prompt mode): the
                # session id and the frozen recall that the shared system
                # prompt leaves out. Rendered at client build; popped here
                # so it ships exactly once — with the FIRST user message of
                # the native conversation (later turns replay the
                # transcript). Rebuilt from ``query_text`` so a retry that
                # re-renders it never stacks two blocks. Like the time
                # note, not persisted to the DB message (db_text above).
                preamble = self._pending_preambles.pop(session_id, None)
                if not preamble:
                    return base
                return TurnInput(
                    text=prepend_session_preamble(query_text, preamble),
                    images=images,
                )

            # Send query + read response, with auto-retry on runtime crash.
            # The runtime may die during start_turn (TransportDiedError) or
            # during response reading (generic Exception from the stream).
            # Retry once with a fresh client if no content was received yet.
            #
            # The whole turn (query + every streamed event including tool
            # calls) is wrapped in ``lf_attrs`` so all OTEL spans emitted by
            # the Claude SDK carry our session_id / tags. The wrap is a
            # no-op when Langfuse is disabled (and for codex turns, which
            # are not instrumented — known v1 gap).
            _effective_model = (
                self._session_models.get(session_id) or model or ""
            )
            _lf_tags = [f"source:{source}", f"model:{_effective_model}"]
            if channel:
                _lf_tags.append(f"channel:{channel}")
            _lf_metadata = {
                "parent_session_id": session.get("parent_session_id") if session else None,
                "fork_from": session.get("fork_source_native_id") if session else None,
            }
            # Live marker so the UI shows the "scheduled wakeup" chip as the
            # turn streams (the persisted block above covers reload).
            if source == "wakeup":
                await broadcaster.broadcast_wakeup(session_id)
            with lf_attrs(
                session_id=session_id,
                tags=_lf_tags,
                metadata=_lf_metadata,
            ):
                for _attempt in range(2):
                    # Re-checked per attempt: a crash-retry that rebuilt the
                    # client on a fresh transcript re-renders the preamble.
                    turn_input = _with_session_preamble(turn_input)
                    try:
                        await client.start_turn(turn_input)
                        if takes_steers:
                            self._open_steering(session_id, client)
                    except TransportDiedError as _qerr:
                        if _attempt > 0:
                            raise
                        logger.warning(
                            "Agent runtime dead for session %s (query phase): %s — retrying",
                            session_id, _qerr,
                        )
                        self._stop_idle_watcher(session_id)
                        self.sessions.remove_client(session_id, reason="process_exit")
                        unregister_handler(session_id)
                        await self._safe_disconnect(client)
                        client = await self._get_or_create_client(
                            session_id, source, model,
                            effort_override=effort_override,
                        )
                        continue  # retry the query
                    if _library_noted:
                        # The backend took the turn that has the note: mark
                        # it seen, and drop it from the input of a retry.
                        await self._library_decisions_seen(session_id, _library_noted)
                        _library_noted = []
                        query_text = _query_without_library_note
                        _text = turn_input.text
                        if _library_note and _text.endswith(_library_note):
                            _text = _text[: -len(_library_note)].removesuffix("\n\n")
                        turn_input = dc_replace(turn_input, text=_text)

                    # Read response — may raise if the runtime crashes
                    # mid-stream or hangs idle beyond the per-message idle
                    # timeout (enforced inside the client's receive_turn).
                    try:
                        # A runtime that idles between turns can finish a
                        # result of its own before this query starts (a
                        # resumed CLI settles the agents the last process
                        # left behind, then reports an empty result). One
                        # that arrives before anything of this turn is not
                        # this turn's end: skip it and keep reading.
                        skip_strays = self._skips_stray_results(session_id)
                        turn_began = False
                        strays = 0
                        while True:
                            stray = False
                            async for event in client.receive_turn():
                                if not turn_began:
                                    if (
                                        skip_strays
                                        and strays < self._MAX_STRAY_RESULTS
                                        and _is_stray_result(event)
                                    ):
                                        stray = True
                                        break
                                    turn_began = _begins_turn(event)
                                done = await self._process_agent_event(
                                    session_id, event, st,
                                )
                                if done:
                                    # receive_turn also stops after the
                                    # terminal event; the explicit break
                                    # keeps the invariant local.
                                    break
                            if not stray:
                                break
                            strays += 1
                            logger.info(
                                "Skipped a result that came before the turn of "
                                "session %s started (left over from the runtime)",
                                session_id,
                            )

                    except asyncio.CancelledError:
                        raise  # propagate to outer handler
                    except Exception as _recv_err:
                        # Runtime crashed during response reading.
                        # Retry only if we haven't received any content yet
                        # (otherwise we'd produce duplicate/garbled output).
                        # A process that was told to end (SIGTERM) did not
                        # crash: a retry would undo the stop.
                        if st.got_content or _attempt > 0 or _ended_by_sigterm(_recv_err):
                            raise
                        logger.warning(
                            "Agent runtime crashed for session %s during response "
                            "(no content yet): %s — retrying with fresh client",
                            session_id, _recv_err,
                        )
                        # The new client knows nothing of what was steered
                        # into this attempt: those messages are queued.
                        await self._end_steering(session_id, run_ended=False)
                        self._stop_idle_watcher(session_id)
                        self.sessions.remove_client(session_id, reason="process_exit")
                        unregister_handler(session_id)
                        await self._safe_disconnect(client)
                        client = await self._get_or_create_client(
                            session_id, source, model,
                            effort_override=effort_override,
                        )
                        continue  # retry query + response
                    break  # success — exit retry loop

        except asyncio.CancelledError:
            outcome = self._end_turn(session_id, TurnOutcome(
                "interrupted", "gateway shutdown" if self._shutting_down else "stopped by user",
            ))
            logger.info("Session %s cancelled by user", session_id)
            partial = st.full_response_text + (
                "\n\n[Stopped by user]"
                if st.full_response_text
                else "[Stopped by user]"
            )

            # --- Critical cleanup first (must succeed for resume) ----------
            # Persist the native session id so the session can be resumed
            # later. For new sessions the DB still has NULL because
            # mark_active() ran before the runtime emitted anything; the
            # normal source (TurnCompleted) never arrives on an
            # interrupted turn, so fall back to the live client's early-
            # captured id.
            if not st.sdk_session_id:
                _live = self.sessions.get_client(session_id)
                if _live is not None:
                    with contextlib.suppress(Exception):
                        st.sdk_session_id = _live.native_session_id
            if st.sdk_session_id:
                await self.db.update_session_fields(
                    session_id, {"sdk_session_id": st.sdk_session_id},
                )
            await self.sessions.mark_stopped(session_id)
            self._stop_idle_watcher(session_id)
            unregister_handler(session_id)
            client = self.sessions.remove_client(
                session_id,
                reason="gateway_restart" if self._shutting_down else "force_stop",
            )
            if client:
                await self._safe_disconnect(client)

            # --- Non-critical: save message, broadcast, memorize -----------
            try:
                self._merge_tool_results(st.tool_calls_log, st.tool_results_map)
                last = {
                    "role": "assistant", "content": partial, "channel": channel,
                    "thinking": st.thinking_text if st.thinking_text else None,
                    "blocks": st.ordered_blocks[st.block_floor:] or None,
                    "actor": None,   # the model's own partial output
                }
                # Steered messages that the model read after the last event
                # that this turn processed: after the partial reply.
                late = [
                    {"role": "user", "content": s.db_text, "channel": s.channel,
                     "blocks": s.image_refs, "actor": s.actor}
                    for s in self._take_arrived_steers(session_id)
                ]
                if st.parts or late:
                    await self._store_turn_rows(
                        session_id, [*self._turn_part_rows(st, channel), last, *late],
                    )
                else:
                    await self.sessions.add_message(session_id, **last)
                await broadcaster.broadcast(session_id, {
                    "type": "stopped", "session_id": session_id,
                })
            except Exception as cleanup_err:
                logger.warning(
                    "Non-critical stop cleanup failed for %s: %s",
                    session_id, cleanup_err,
                )
            # Memorize in background — don't block the stop path
            await self.schedule_memorize(session_id)
            return TurnResult(partial, outcome)

        except TurnRefusedError as refused:
            # Nothing was sent and the runtime is as healthy as before: a
            # failed turn like one that the runtime itself failed, not a
            # crash. The client stays.
            await self._process_agent_event(
                session_id, TurnCompleted(status="failed", error=str(refused)), st,
            )

        except Exception as e:
            error_msg = f"Agent error: {e}"
            logger.error(error_msg, exc_info=True)

            # --- Poisoned context detection (Layer 2 safety net) ---
            # If the CLI's conversation history contains an unprocessable
            # image or document, every subsequent API call re-sends it and
            # gets 400.  The PreToolUse hook on Read (Layer 1) prevents
            # most cases, but images can also enter via MCP tools, sub-
            # agents, or the CLI's own internal processing.
            # When detected: kill the CLI, clear sdk_session_id so the
            # next turn starts a fresh conversation.
            err_str = str(e)
            is_poisoned = (
                "Could not process image" in err_str
                or "Could not process document" in err_str
            )
            # One oversized stream-json line (a large image tool result is
            # the routine case — see AgentConfig.cli_max_message_bytes) kills
            # the SDK's reader and with it the turn.  The CLI transcript is
            # intact, so the session stays resumable; say what happened.
            is_oversized = "exceeded maximum buffer size" in err_str
            # The runtime's process was told to end. The text says so, and
            # the outcome carries it: whoever reports the turn can tell a
            # stop from a failure (the cron service does).
            if _ended_by_sigterm(e):
                st.terminated = True
                error_msg = (
                    "Agent error: the runtime's process was terminated by "
                    f"SIGTERM (exit code {getattr(e, 'exit_code', None)})"
                )
            # Preserve resumability on crashed turns (parity with the old
            # any-message early capture): the terminal event never arrived,
            # so pull the native id off the live client. _finalize_turn's
            # mark_active then restores it after mark_error's clear.
            # Poisoned contexts are the exception — they MUST start fresh
            # (the old code re-persisted the poisoned id here; fixed).
            if not is_poisoned and not st.sdk_session_id:
                _live = self.sessions.get_client(session_id)
                if _live is not None:
                    with contextlib.suppress(Exception):
                        st.sdk_session_id = _live.native_session_id

            if is_poisoned:
                logger.warning(
                    "Poisoned context detected for session %s: %s — "
                    "killing CLI and clearing session to prevent loop",
                    session_id[:8], err_str,
                )
                error_msg = (
                    "The conversation contained an unprocessable image or "
                    "document that caused the API to reject every request. "
                    "The session has been reset to recover. The conversation "
                    "context was lost — please re-state your request."
                )
                # Clear sdk_session_id so next turn creates a fresh CLI
                await self.db.update_session_fields(
                    session_id, {"sdk_session_id": None},
                )

            if is_oversized:
                limit_mib = self.config.agent.cli_max_message_bytes / (1024 * 1024)
                error_msg = (
                    f"Agent error: a tool result exceeded the CLI transport's "
                    f"{limit_mib:.0f} MiB per-message limit (usually a large "
                    "image read), so the turn was aborted. The session can "
                    "continue; downscale the image or raise "
                    "agent.cli_max_message_bytes."
                )

            await broadcaster.broadcast_error(session_id, error_msg)
            # Schedule memorization BEFORE mark_error clears connected_at —
            # the frozen bound keeps coverage intact.  Scheduled, not
            # awaited: an inline memorize would hold the session lock for
            # the whole memorize-queue wait, stalling queued user messages.
            await self.schedule_memorize(session_id)
            # Clear resume — CLI state may be corrupted after error
            self._stop_idle_watcher(session_id)
            unregister_handler(session_id)
            client = self.sessions.remove_client(session_id, reason="process_exit")
            await self.sessions.mark_error(session_id, error_msg)
            if client:
                await self._safe_disconnect(client)
            st.full_response_text = error_msg
            st.status, st.error = "failed", error_msg

        # Persist the turn (assistant message + usage) and broadcast done.
        # Background-task continuation is handled by the CLI itself: when a
        # run_in_background task settles, the CLI runs an autonomous turn
        # which the idle stream watcher drains to the UI — no Nerve-side
        # output-file polling needed (the old regex watcher lived here).
        # The runtime ended this turn: a tool call from here on, while the
        # reply goes out, is of another turn (see _active_channel).
        self._active_channel.pop(session_id, None)
        outcome = await self._finalize_turn(
            session_id, st, channel, bump_updated_at=bump_updated_at,
        )
        # Codex collab agents end with the turn: one that got no result is
        # never coming back (it would otherwise hold the session "busy").
        self.agents.settle_turn_scoped(session_id)

        return TurnResult(st.full_response_text, outcome)

    # ------------------------------------------------------------------ #
    #  Autonomous turns — CLI activity between run() calls                 #
    # ------------------------------------------------------------------ #
    #
    # The CLI continues sessions on its own: when a background task
    # (Bash/Agent run_in_background, Monitor watch) settles, it emits
    # task_notification system messages and then runs a FULL agent turn
    # (model call + tool use + result) inside the subprocess.  Nothing
    # reads the SDK stream between run() calls, so historically those
    # turns piled up invisibly in the SDK's in-memory buffer (capacity
    # 100 — beyond that the SDK reader stalls and the control protocol
    # wedges with it) and the buffered ResultMessage then terminated the
    # NEXT receive_response() immediately, answering the next user
    # message with the previous turn's output (off-by-one desync).
    #
    # The idle stream watcher fixes both: it probes the buffer between
    # runs and drains autonomous turns through the same processing
    # pipeline as user turns — streamed live to the UI, persisted to the
    # DB, usage recorded.

    # How often the idle watcher probes the SDK buffer (seconds).
    _IDLE_STREAM_POLL_SECONDS = 0.5

    # With no turn open, a drain reads at most this many buffered batches per
    # call, then returns so a waiting run() gets the run lock (asyncio locks
    # are FIFO). Sustained sub-agent traffic can no longer starve a user turn.
    _DRAIN_MAX_IDLE_BATCHES = 200

    # At most this many leftover results are skipped before a user turn's own
    # (see _run_inner): a runtime that keeps answering empty is not stalled.
    _MAX_STRAY_RESULTS = 3

    async def _drain_pending_messages(
        self,
        session_id: str,
        client: Any,
        source: str,
        channel: str | None,
        manage_framing: bool = False,
        first_content_timeout: float = 30.0,
    ) -> int:
        """Drain agent events that arrived outside an active ``run()``.

        Autonomous runtime turns (Claude CLI background-task
        continuations) are routed through the same pipeline as user
        turns: blocks broadcast live, assistant message persisted with a
        leading ``{"type": "auto"}`` marker, usage recorded, ``done``
        emitted.  Standalone task lifecycle events update the background-
        task chips without opening a turn.

        Sub-agent (sidechain) events go to the agent registry: they never
        open, extend, frame or persist a turn, so background agents alone
        can never make the session look "running".

        Never parks while no turn is open (only consumes what's already
        buffered via ``try_receive_idle_events``), so the pre-query call
        inside ``run()`` cannot hang on an idle runtime, and returns after
        ``_DRAIN_MAX_IDLE_BATCHES`` such batches so a waiting ``run()``
        gets the lock.  A main-chain ``init`` opens a *tentative* turn: it
        holds the run lock but frames nothing (no ``mark_running``, no
        ``session_running``, no ``auto_turn``) and waits until an
        *absolute* deadline ``first_content_timeout`` after the ``init``
        for main-chain content or a main-chain ``TurnCompleted``; sidechain
        traffic never extends that wait.  Only main-chain content (or a
        main-chain ``TurnCompleted``) frames the turn.  Once content flows,
        the wait uses the same idle timeout as a normal run; on that
        timeout the partial turn is persisted and ``asyncio.TimeoutError``
        propagates so the caller can apply hung-runtime treatment — unless
        the session waits for the person (a question or a plan decision),
        when the wait goes on.  While only agents run no turn is open, so
        agent silence can never trip it.  A framed turn with nothing
        visible records its usage but stores no message.

        Backends without an idle stream return ``None`` from the probe
        immediately: the drain is a no-op for them. Codex's idle stream has
        only its sub-agents' work (sidechain events and task frames): this
        thread starts no turn of its own.

        Caller must hold the per-session run lock.  ``manage_framing``
        controls session-level run framing (mark_running/session_running/
        buffering, and the Stop target): the idle watcher passes True;
        ``run()`` passes False because its own framing is already open.
        With ``manage_framing``, each framed turn also gets its own turn
        record (see :mod:`nerve.agent.turn_records`): the start when it
        frames, the end when it closes, is stopped or fails, all with the
        run lock held. Without it, the record of the run covers the turn.

        Returns the number of completed autonomous turns processed.
        """
        idle_timeout = self.config.agent.cli_idle_timeout_seconds
        loop = asyncio.get_running_loop()
        turns = 0
        # An autonomous turn in progress: tentative (after init) or framed.
        st: _TurnState | None = None
        framed = False                      # auto_turn was broadcast for st
        tentative_deadline: float | None = None
        session_framing = False
        pending_model: ModelObserved | None = None
        # Usage of the turn's first call (message_start) comes before any
        # content frames the turn: replayed once it frames, as pending_model.
        pending_usage: list[CallUsage] = []
        idle_batches = 0                    # batches read while st is None
        deferred = False                    # an idle-timeout deferral was logged
        record: TurnRecord | None = None    # the record of the framed turn

        async def _end_record(status: str, error: str | None) -> None:
            nonlocal record
            if record is not None:
                ended, record = record, None
                await ended.end(status, error)

        def _new_state() -> _TurnState:
            s = _TurnState()
            # Leading marker block → "background continuation" chip in the
            # UI, both live (auto_turn event) and after reload (persisted).
            s.ordered_blocks.append({"type": "auto"})
            return s

        async def _frame() -> None:
            """Announce a real main-chain autonomous turn."""
            nonlocal st, framed, session_framing, tentative_deadline, pending_model, record
            if st is None:
                st = _new_state()
            if framed:
                return
            framed, tentative_deadline = True, None
            # An autonomous turn has its own clock: its notes count from now,
            # not from the message turn before it. It continues the work of
            # that turn, so its notes name the same cron job's next run.
            previous = self._turn_clocks.get(session_id)
            self._start_turn_clock(
                session_id, next_run=previous.next_run if previous else None,
            )
            if manage_framing:
                record = TurnRecord(
                    self.db, session_id, checked_through=self._turns_checked_through,
                )
                await record.start()
            # What woke the orchestrator: agents settled since its last turn.
            triggers, more = self.agents.take_turn_triggers(session_id)
            marker: dict[str, Any] = {"type": "auto"}
            if triggers:
                marker.update(triggers=triggers, more=more)
            st.ordered_blocks[0] = marker
            if manage_framing and not session_framing:
                session_framing = True
                if not broadcaster.is_buffering(session_id):
                    broadcaster.start_buffering(session_id)
                self.sessions.mark_running(session_id)
                # The Stop target while this turn runs.
                self.sessions.set_turn_task(session_id, asyncio.current_task())
                await self._broadcast_session_running(session_id, True)
            broadcaster.mark_turn_open(session_id)
            auto_turn: dict[str, Any] = {
                "type": "auto_turn", "session_id": session_id,
            }
            if triggers:
                auto_turn.update(triggers=triggers, more=more)
            await broadcaster.broadcast(session_id, auto_turn)
            if pending_model is not None:
                await self._process_agent_event(session_id, pending_model, st)
                pending_model = None
            for usage in pending_usage:
                await self._process_agent_event(session_id, usage, st)
            pending_usage.clear()

        async def _close_turn() -> None:
            nonlocal st, framed, turns
            if st is not None and framed:
                visible = len(st.ordered_blocks) > 1 or bool(st.full_response_text)
                if visible or st.last_usage is not None:
                    # Autonomous turn: the runtime resumed on its own (a
                    # background task settled). Continuation of work already
                    # in the list, so it must not re-sort the sidebar.
                    try:
                        await self._finalize_turn(
                            session_id, st, channel, bump_updated_at=False,
                            persist_message=visible,
                        )
                    except asyncio.CancelledError:
                        await _end_record("interrupted", "stopped while saving the turn")
                        raise
                    except Exception as e:
                        await _end_record("failed", f"turn not persisted: {e}")
                        raise
                    turns += 1
                # Nothing at all — dropped; the finally backstop ships a
                # synthetic done if framing opened.
                # The record of the turn ends in both cases.
                await _end_record(st.status, st.error)
            st, framed = None, False

        try:
            while True:
                if st is None:
                    if idle_batches >= self._DRAIN_MAX_IDLE_BATCHES:
                        # Yield the run lock to a waiting run(); the watcher's
                        # next poll resumes the drain.
                        break
                    # No turn open — only consume what's already buffered.
                    batch = client.try_receive_idle_events()
                    if inspect.isawaitable(batch):
                        # Codex maps a buffered notification asynchronously
                        # (an item can read a file); it never parks.
                        batch = await batch
                    if batch is None:
                        break  # nothing buffered / stream closed
                    idle_batches += 1
                else:
                    if not framed:
                        # Tentative turn: absolute deadline from the init;
                        # sidechain traffic never extends it.
                        park_timeout: float | None = max(
                            0.0, tentative_deadline - loop.time(),
                        )
                    elif not st.got_content:
                        park_timeout = first_content_timeout
                    else:
                        park_timeout = (
                            idle_timeout
                            if idle_timeout and idle_timeout > 0
                            else None
                        )
                    try:
                        batch = await client.receive_idle_events(park_timeout)
                    except asyncio.TimeoutError:
                        if not framed:
                            logger.info(
                                "drain[%s] tentative autonomous turn dropped "
                                "(no main-chain content within %.0fs)",
                                session_id, first_content_timeout,
                            )
                            st, pending_model = None, None
                            pending_usage.clear()
                            break
                        if not st.got_content:
                            # Framed but empty (as before): drop or record
                            # usage, defer the rest to the next drain.
                            await _close_turn()
                            break
                        if defer_idle_timeout(
                            get_handler(session_id), session_id, logged=deferred,
                        ):
                            # Silent because it waits for the person's answer,
                            # not hung: keep the turn open and wait again.
                            deferred = True
                            continue
                        logger.warning(
                            "Autonomous turn idle timeout (%ss) for session %s "
                            "— persisting partial turn and flagging runtime as hung",
                            idle_timeout, session_id,
                        )
                        st.full_response_text += (
                            "\n\n[Background turn interrupted: runtime went silent]"
                            if st.full_response_text
                            else "[Background turn interrupted: runtime went silent]"
                        )
                        st.status, st.error = "interrupted", "runtime went silent"
                        await _close_turn()
                        raise
                    deferred = False
                    if batch is None:
                        logger.warning(
                            "Agent stream ended mid-autonomous-turn for session %s",
                            session_id,
                        )
                        st.status, st.error = "failed", "agent stream ended mid-turn"
                        await _close_turn()
                        break

                if not batch:
                    continue  # unparseable / skip-and-continue payload

                for event in batch:
                    if _is_sidechain(event):
                        await self.agents.ingest_sidechain(session_id, event)
                        continue
                    if isinstance(event, SystemEvent):
                        if event.subtype == "init":
                            if st is None:
                                # The runtime is starting a turn. Hold the
                                # lock, frame nothing until main-chain
                                # content proves it is the orchestrator's.
                                st, framed = _new_state(), False
                                tentative_deadline = (
                                    loop.time() + first_content_timeout
                                )
                            continue
                        # Task lifecycle events — chips only.
                        await self._handle_system_event(session_id, event)
                        continue
                    if isinstance(event, ModelObserved) and not framed:
                        # Replayed once the turn frames; dropped with a turn
                        # that never does.
                        pending_model = event
                        continue
                    if isinstance(event, CallUsage) and not framed:
                        pending_usage.append(event)  # as pending_model
                        continue
                    if isinstance(event, TurnCompleted) and st is None:
                        # Stray terminal event with no preceding content
                        # (e.g. a prior drain timed out mid-turn).  Consume
                        # it so it can't desync the next turn.
                        logger.info(
                            "Consumed stray TurnCompleted during drain for %s",
                            session_id,
                        )
                        continue
                    if (
                        isinstance(event, TurnCompleted) and not framed
                        and _is_empty_result(event)
                    ):
                        # A turn the runtime began and ended without the
                        # model (a resumed runtime settling the agents the
                        # last process left; a turn Stop all interrupted at
                        # once): nothing to show, so it is never framed.
                        logger.info(
                            "drain[%s] empty autonomous turn dropped", session_id,
                        )
                        st, pending_model = None, None
                        pending_usage.clear()
                        continue
                    if not framed and isinstance(
                        event,
                        (TextDelta, ThinkingDelta, ToolUse, ToolResult,
                         TurnCompleted),
                    ):
                        # SubagentStarted is deliberately not here: its
                        # ToolUse (which precedes it) frames the turn.
                        await _frame()
                    if st is not None and framed:
                        if await self._process_agent_event(session_id, event, st):
                            await _close_turn()
                    # Anything else with no framed turn (SubagentStarted,
                    # ToolOutputDelta) is dropped.

        except asyncio.CancelledError:
            await _end_record(
                "interrupted",
                "gateway shutdown" if self._shutting_down else "stopped by user",
            )
            # /stop (or teardown) cancelled the drain mid-turn — persist
            # what we have so the partial turn isn't lost.
            if st is not None and framed and (
                st.got_content
                or st.full_response_text
                or len(st.ordered_blocks) > 1
            ):
                self._end_turn(session_id, TurnOutcome(
                    "interrupted",
                    "gateway shutdown" if self._shutting_down else "stopped by user",
                ))
                note = (
                    "[Interrupted: gateway shutdown]"
                    if self._shutting_down else "[Stopped by user]"
                )
                st.full_response_text += (
                    f"\n\n{note}" if st.full_response_text else note
                )
                with contextlib.suppress(Exception):
                    self._merge_tool_results(st.tool_calls_log, st.tool_results_map)
                    await self.sessions.add_message(
                        session_id, "assistant", st.full_response_text,
                        channel=channel,
                        thinking=st.thinking_text or None,
                        blocks=st.ordered_blocks or None,
                        actor=None,   # the model's own partial output
                    )
                    await broadcaster.broadcast(session_id, {
                        "type": "stopped", "session_id": session_id,
                    })
            raise
        except Exception as e:
            # The framed turn of a drain that raises ends as failed. A
            # timeout closed its turn before it raised: no record is open.
            await _end_record("failed", f"Agent error: {e}")
            raise
        finally:
            if manage_framing and session_framing:
                self.sessions.clear_turn_task(session_id, asyncio.current_task())
                self.sessions.mark_not_running(session_id)
                self._drop_live_usage(session_id)
                # Backstop: ship a synthetic done if no terminal event was
                # broadcast (mirrors run()'s finally).
                if broadcaster.is_turn_open(session_id):
                    with contextlib.suppress(Exception):
                        await broadcaster.broadcast_done(session_id)
                    broadcaster.clear_turn_open(session_id)
                broadcaster.stop_buffering(session_id)
                with contextlib.suppress(Exception):
                    await self._broadcast_session_running(session_id, False)

        return turns

    def _start_idle_watcher(
        self, session_id: str, client: Any, source: str,
    ) -> None:
        """Spawn the idle stream watcher for a freshly connected client.

        No-op for backends without an idle stream (the watcher would only
        burn a poll loop).
        """
        backend = self._backend_for_live_session(session_id)
        if not backend.capabilities.supports_idle_stream:
            return
        self._stop_idle_watcher(session_id)
        channel = self._run_channels.get(session_id)
        self._idle_watchers[session_id] = asyncio.create_task(
            self._idle_stream_watcher(session_id, client, source, channel),
            name=f"idle-watcher:{session_id}",
        )

    def _start_turn_clock(
        self, session_id: str, next_run: NextRunFn | None = None,
    ) -> TurnClock:
        """Start the clock of a turn of ``session_id``: a message turn in
        :meth:`_run_inner`, an autonomous turn when its drain frames it.

        ``next_run``: reads the next scheduled run of the cron job that
        started the turn, when a note is built. The interval of the notes is read now, so a changed
        ``agent.time_note_minutes`` applies from the next turn.
        """
        clock = TurnClock(
            started=datetime.now(timezone.utc),
            interval=timedelta(minutes=max(0, int(self.config.agent.time_note_minutes or 0))),
            zone=local_zone(self.config.timezone),
            next_run=next_run,
        )
        self._turn_clocks[session_id] = clock
        return clock

    def _elapsed_note(self, session_id: str, agent: str) -> str | None:
        """The note for a tool call of ``agent`` in ``session_id``'s
        current turn (``SessionSpec.elapsed_note``), or ``None``."""
        clock = self._turn_clocks.get(session_id)
        return clock.note(agent) if clock is not None else None

    def _stop_idle_watcher(self, session_id: str) -> None:
        """Cancel a session's idle watcher (no-op from within the watcher)."""
        task = self._idle_watchers.pop(session_id, None)
        if task is None or task.done():
            return
        # The watcher may itself trigger client teardown (_discard_client);
        # never cancel the current task from within itself.
        if task is asyncio.current_task():
            return
        task.cancel()

    async def _idle_stream_watcher(
        self,
        session_id: str,
        client: Any,
        source: str,
        channel: str | None,
    ) -> None:
        """Drain autonomous CLI turns to the UI while no run() is active.

        Probes the SDK message buffer (non-destructively, via stream
        statistics) every ``_IDLE_STREAM_POLL_SECONDS``.  When messages
        appear and no run is active, takes the per-session run lock and
        drains them as autonomous turns.  Exits when the client is
        replaced, discarded, or its subprocess dies.
        """
        try:
            while True:
                await asyncio.sleep(self._IDLE_STREAM_POLL_SECONDS)

                if self.sessions.get_client(session_id) is not client:
                    return  # replaced/discarded — new client gets a new watcher
                if self.sessions.is_running(session_id):
                    continue  # run() owns the stream right now
                if client.buffer_used() <= 0:
                    if not client.is_alive():
                        await self._reap_dead_client(session_id, client)
                        return
                    continue

                lock = self._session_locks.setdefault(session_id, asyncio.Lock())
                if lock.locked():
                    continue  # a run is starting; its pre-query drain covers this

                async with self._holding_run_lock(session_id, lock):
                    if self.sessions.get_client(session_id) is not client:
                        return

                    drain = asyncio.create_task(
                        self._drain_pending_messages(
                            session_id, client, source, channel,
                            manage_framing=True,
                        ),
                        name=f"auto-drain:{session_id}",
                    )
                    # Not registered for /stop here: the drain becomes the
                    # Stop target only once it frames a real main-chain turn
                    # (set_turn_task in its _frame). A drain that only
                    # ingests sub-agent traffic is no turn to stop.
                    try:
                        await drain
                    except asyncio.TimeoutError:
                        # Hung CLI mid-autonomous-turn — same treatment as a
                        # hung run(): kill the client, next message recreates.
                        logger.warning(
                            "Discarding hung client for session %s "
                            "(autonomous turn stalled)", session_id,
                        )
                        await self._discard_client(
                            session_id, background_memorize=True,
                            reason="hung_runtime",
                        )
                        return
                    except asyncio.CancelledError:
                        current = asyncio.current_task()
                        being_cancelled = bool(
                            current and current.cancelling()
                        )
                        if drain.cancelled() and not being_cancelled:
                            # /stop hard-cancelled the drain. Mid-turn CLI
                            # state is inconsistent — discard, mirroring
                            # run()'s cancel path.
                            await self.sessions.mark_stopped(session_id)
                            await self._discard_client(
                                session_id, background_memorize=True,
                                reason=(
                                    "gateway_restart" if self._shutting_down
                                    else "force_stop"
                                ),
                            )
                            return
                        if not drain.done():
                            drain.cancel()
                            with contextlib.suppress(BaseException):
                                await drain
                        raise

        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(
                "Idle stream watcher for session %s crashed: %s",
                session_id, e, exc_info=True,
            )

    async def _reap_dead_client(self, session_id: str, client: Any) -> None:
        """The runtime exited between turns: discard its client so the
        agents that ran on it end as interrupted (``process_ended``) instead
        of staying live until the next message. A run that holds the lock
        meets the dead client itself and replaces it."""
        lock = self._session_locks.setdefault(session_id, asyncio.Lock())
        if lock.locked() or self.sessions.get_client(session_id) is not client:
            return
        async with self._holding_run_lock(session_id, lock):
            if self.sessions.get_client(session_id) is not client:
                return
            logger.info(
                "Runtime of session %s exited between turns; discarding its client",
                session_id,
            )
            await self._discard_client(
                session_id, background_memorize=True, reason="process_exit",
            )

    # ------------------------------------------------------------------ #
    #  Cron / Hook runs                                                    #
    # ------------------------------------------------------------------ #

    async def _teardown_oneshot_client(
        self, session_id: str, *, keepalive_if_bg: bool = True,
    ) -> None:
        """Tear down a one-shot (cron / hook) run's SDK client.

        One-shot runs normally discard the client immediately to avoid leaking
        claude CLI subprocesses. The exception is a run that yields while a
        ``run_in_background`` task is still live: discarding here kills the
        subprocess and the idle-stream watcher that delivers the task's
        completion turn, so the agent would never resume to finish its work
        (the fix-worker "strand" failure). In that case keep the client alive —
        exactly as an interactive/web session does — and let
        ``run_idle_client_sweep`` reap it once the task settles (it already
        skips live-background-task sessions for the same reason).

        ``keepalive_if_bg`` MUST be False for runs whose ``session_id`` is
        reused across runs (``run_persistent_cron``'s generation session,
        reused until context rotation): parking such a client would let the
        NEXT scheduled run reuse the same client/conversation while the
        prior run's background task is still in flight, interleaving the
        two. Keep-alive is only safe for the unique-per-run isolated paths
        (``run_cron`` / ``run_hook``).
        """
        # Optimistic check: a task that settles between the watcher's last drain
        # and here still reads as live, parking a client whose work is actually
        # done — harmless, the next idle sweep reaps it.
        if keepalive_if_bg and self._has_live_background_tasks(session_id):
            logger.info(
                "One-shot session %s parked on a live background task — keeping "
                "client alive so its completion turn can resume the run; the "
                "idle sweep reaps it once the task settles.",
                session_id,
            )
            return
        # background_memorize: returning promptly closes the run log and frees
        # APScheduler to fire the next run — memorization queues on a global
        # lock and must not gate the run lifecycle.
        await self._discard_client(session_id, background_memorize=True)

    async def _stamp_cron_session_meta(
        self, session_id: str, mode: str, cache_ttl: str = "",
        context_window: int | None = None,
    ) -> None:
        """Stamp what a cron session's client build reads from its job.

        ``mode`` ("persistent" | "isolated") is the no-history prior for
        auto TTL resolution; ``cache_ttl`` is the per-job override from
        jobs.yaml (empty = no override). ``context_window`` is the size the
        job names (``None`` = none): written at each run and removed when
        the job names none, so a persistent job's session follows an edit.
        """
        session = await self.db.get_session(session_id)
        if not isinstance(session, dict):
            return
        try:
            meta = json.loads(session.get("metadata") or "{}")
        except (TypeError, ValueError):
            meta = {}
        updates: dict[str, Any] = {"cron_session_mode": mode}
        if cache_ttl:
            updates["cache_ttl_override"] = cache_ttl
        if context_window:
            updates[CONTEXT_WINDOW_JOB_KEY] = context_window
        stale_window = not context_window and CONTEXT_WINDOW_JOB_KEY in meta
        if not stale_window and all(meta.get(k) == v for k, v in updates.items()):
            return
        meta.update(updates)
        if stale_window:
            del meta[CONTEXT_WINDOW_JOB_KEY]
        await self.db.update_session_metadata(session_id, meta)

    def _cron_model(self, model: str | None, backend: str | None) -> str | None:
        """The model of a cron run whose job names its backend.

        A job with a backend and no model runs that backend's cron model.
        Without this the turn would take the model of the new session row,
        which is the backend's model for interactive sessions.
        """
        if model or not backend:
            return model
        named = self._backends.get(backend)
        return named.default_model("cron") if named is not None else None

    async def run_cron(
        self,
        job_id: str,
        prompt: str,
        model: str | None = None,
        run_id: str | None = None,
        cache_ttl: str = "",
        effort: str | None = None,
        *,
        cause: CauseArg = CAUSE_FROM_ACTOR,
        next_run: NextRunFn | None = None,
        backend: str | None = None,
        context_window: int | None = None,
    ) -> TurnResult:
        """Run an agent turn for a cron job in an isolated session.

        The SDK client is normally discarded immediately after the run
        completes to avoid leaking claude CLI subprocesses for one-shot jobs —
        unless the run yielded with a live ``run_in_background`` task, in which
        case it is kept alive so the agent can resume when the task completes
        (see ``_teardown_oneshot_client``).

        ``cause``: the cause of the run's session: the system actor (the
        default) for a scheduled run; the person who asked for the run when
        a person started it. ``next_run``: reads the job's next scheduled run,
        which the turn's time notes name. ``backend``: the backend the job
        names for its sessions; ``None`` is the cron backend of the config.
        ``context_window``: the context window the job names for its
        sessions, in tokens; ``None`` is the configured default.

        Returns the run's text and how its turn ended.
        """
        if run_id is None:
            run_id = new_cron_run_id()
        # A cron run is the instance's own work, regardless of who wrote the
        # schedule or who started the run. A person who started it is the
        # cause of the run's session.
        actor = self.db.system_actor
        session = await self.sessions.create_cron_session(
            job_id, run_id=run_id, actor=actor, cause=cause, backend=backend,
        )
        session_id = session["id"]
        await self._stamp_cron_session_meta(
            session_id, "isolated", cache_ttl, context_window,
        )
        try:
            return await self._run_turn(
                session_id=session_id,
                user_message=prompt,
                source="cron",
                # backend default_model(source) fills cron defaults
                model=self._cron_model(model, backend),
                effort_override=effort,
                actor=actor,
                next_run=next_run,
            )
        finally:
            await self._teardown_oneshot_client(session_id)

    async def run_persistent_cron(
        self,
        job_id: str,
        prompt: str,
        model: str | None = None,
        session_id: str | None = None,
        cache_ttl: str = "",
        effort: str | None = None,
        *,
        cause: CauseArg = CAUSE_FROM_ACTOR,
        next_run: NextRunFn | None = None,
        backend: str | None = None,
        context_window: int | None = None,
    ) -> TurnResult:
        """Run a persistent cron job that maintains context across runs.

        The caller (CronService) resolves which generation chat session the
        job currently owns and passes it as ``session_id`` — reusing it run
        after run so the SDK resumes conversation context, and minting a
        fresh session on context rotation (the old chat is preserved). When
        no ``session_id`` is given, falls back to the legacy stable id
        ``cron:{job_id}``. The client is discarded after each run to free
        the subprocess (sdk_session_id is preserved for the next resume).
        Unlike the isolated one-shot paths it does NOT keep the client alive
        for a live background task: the session is reused by the next run,
        which would collide with the parked task — so a persistent-cron
        background task that outlives its run is not resumed (use an
        isolated cron for long background work).

        ``cause`` and ``backend`` are as for :meth:`run_cron`. They apply
        only when this call creates the session; a session of earlier runs
        keeps its cause and its backend. ``next_run`` and ``context_window``
        are as for :meth:`run_cron`; the size applies to every run, also in
        a session of earlier runs.

        Returns the run's text and how its turn ended.
        """
        session_id = session_id or f"cron:{job_id}"
        actor = self.db.system_actor
        await self.sessions.get_or_create(
            session_id, title=f"Cron: {job_id}", source="cron", actor=actor,
            cause=cause, origin=cron_origin(job_id), backend=backend,
        )
        await self._stamp_cron_session_meta(
            session_id, "persistent", cache_ttl, context_window,
        )
        try:
            return await self._run_turn(
                session_id=session_id,
                user_message=prompt,
                source="cron",
                # backend default_model(source) fills cron defaults
                model=self._cron_model(model, backend),
                effort_override=effort,
                actor=actor,
                next_run=next_run,
            )
        finally:
            # The session is reused by the next run (until rotation), which
            # would collide with a parked background task — so persistent
            # crons always discard (no keep-alive). See _teardown_oneshot_client.
            await self._teardown_oneshot_client(session_id, keepalive_if_bg=False)

    async def run_hook(
        self,
        hook_name: str,
        hook_id: str,
        prompt: str,
        model: str | None = None,
    ) -> str:
        """Run an agent turn for a webhook in an isolated session.

        The SDK client is normally discarded immediately after the run
        completes — unless the run yielded with a live ``run_in_background``
        task, in which case it is kept alive so the agent can resume when the
        task completes (see ``_teardown_oneshot_client``).
        """
        actor = self.db.system_actor
        session = await self.sessions.create_hook_session(
            hook_name, hook_id, actor=actor,
        )
        session_id = session["id"]
        try:
            return await self.run(
                session_id=session_id,
                user_message=prompt,
                source="hook",
                model=model,  # backend default_model(source) fills cron defaults
                actor=actor,
            )
        finally:
            await self._teardown_oneshot_client(session_id)

    # ------------------------------------------------------------------ #
    #  Idle client sweep                                                   #
    # ------------------------------------------------------------------ #

    def _has_live_background_tasks(self, session_id: str) -> bool:
        """Whether *session_id* has a background task still running.

        The idle sweep consults this so it never discards a client that is
        parked on a live Bash/Agent ``run_in_background`` (or Monitor) task:
        discarding tears down the idle-stream watcher (``_idle_stream_watcher``)
        that delivers the task's completion turn, so the session would never
        wake when the task settles.

        Backed by the agent registry: any live (starting, running or stopping)
        agent record, housekeeping tasks excluded.
        """
        return self.agents.has_live(session_id)

    async def run_idle_client_sweep(self) -> int:
        """Disconnect clients that have been idle beyond the configured timeout.

        Idle clients still hold a claude CLI subprocess. Discarding them frees
        resources while preserving sdk_session_id for seamless resume later.

        Sessions parked on a live background task are skipped: discarding their
        client kills the idle-stream watcher that delivers the task's
        completion turn, so the session would never wake when the task settles.

        Returns count of clients disconnected.
        """
        timeout_minutes = self.config.sessions.client_idle_timeout_minutes
        if timeout_minutes <= 0:
            return 0

        idle_ids = self.sessions.get_idle_client_ids(timeout_minutes * 60)
        discarded = 0
        for sid in idle_ids:
            try:
                client = self.sessions.get_client(sid)
                alive = client is None or bool(client.is_alive())
            except Exception:  # noqa: BLE001 — unknown liveness: keep the old rule
                alive = True
            # A dead runtime keeps nothing alive: its agents are gone with it.
            if alive and self._has_live_background_tasks(sid):
                logger.info(
                    "Idle sweep: keeping session %s — background task in flight",
                    sid,
                )
                continue
            logger.info("Auto-closing idle client for session %s", sid)
            # background_memorize: free the claude subprocess now; indexing
            # follows whenever the memorize queue drains.
            await self._discard_client(
                sid, background_memorize=True, reason="idle_reap",
            )
            discarded += 1

        if discarded:
            logger.info(
                "Idle client sweep: disconnected %d client(s), %d still active",
                discarded,
                len(self.sessions._clients),
            )
        return discarded

    # ------------------------------------------------------------------ #
    #  Title generation                                                    #
    # ------------------------------------------------------------------ #

    async def _generate_session_title(
        self, session_id: str, first_message: str,
    ) -> None:
        """Generate a meaningful short title for a session using a fast model.

        The title is the system actor's change for the session's cause.
        """
        try:
            # Skip if no credentials are configured. An OAuth-only credential
            # cannot drive the API directly either (it is not an API key).
            if not self.config.provider.is_bedrock and not (
                self.config.resolve_anthropic_api_key()
            ):
                return

            # The async client: this runs on the gateway's event loop, and the
            # sync client's retry backoff is a blocking time.sleep that would
            # stop every stream and channel until the retries are done.
            async with self.config.create_async_anthropic_client(
                timeout=10.0,
            ) as client:
                response = await client.messages.create(
                    model=self.config.agent.title_model,
                    # Thinking counts toward max_tokens, and the 5.5 models
                    # think by default.
                    max_tokens=1024,
                    messages=[{
                        "role": "user",
                        "content": (
                            "Generate a short title (3-5 words, no quotes)"
                            " for a conversation that starts with:\n\n"
                            f"{first_message[:200]}"
                        ),
                    }],
                )
            title = response_text(response).strip().strip('"\'').lstrip('#').strip()
            if title and len(title) < 60 and await self.db.update_session_title(
                session_id, title,
                attribution=self._agent_attribution(session_id),
                reason="generated", source="generated",
                only_from=(None, "placeholder"),
            ):
                await broadcaster.broadcast(session_id, {
                    "type": "session_updated",
                    "session_id": session_id,
                    "title": title,
                })
                logger.info(
                    "Generated title for session %s: %s",
                    session_id, title,
                )
        except Exception as e:
            logger.warning("Failed to generate session title: %s", e)

    def _schedule_outcome_title(self, session_id: str) -> None:
        """Retitle the session from its turn, in the background (``agent.outcome_titles``)."""
        task = asyncio.create_task(self._apply_outcome_title(session_id))
        self._title_tasks.add(task)
        task.add_done_callback(self._title_tasks.discard)

    async def _apply_outcome_title(self, session_id: str) -> None:
        # Parked on background work: the turn that settles it retitles. Runs
        # after the turn's settle_turn_scoped, so only work that outlives it counts.
        if session_id not in self._titles_due or self._has_live_background_tasks(session_id):
            return
        self._titles_due.discard(session_id)
        try:
            session = await self.db.get_session(session_id)
            if not session or session.get("title_source") not in REPLACEABLE_SOURCES:
                return
            request, reply = await self.db.get_title_context(session_id)
            title = await self._outcome_title(session, request, reply)
            if title and await self.db.update_session_title(
                session_id, title,
                attribution=self._agent_attribution(session_id),
                reason="outcome", source="outcome", only_from=REPLACEABLE_SOURCES,
            ):
                await self._broadcast_title(session_id, title)
        except Exception as e:  # noqa: BLE001 — the session keeps its title
            logger.warning("Outcome title for session %s failed: %s", session_id, e)

    async def regenerate_session_title(
        self, session_id: str, *, attribution: Attribution,
    ) -> str | None:
        """Retitle the session from what it did, replacing any title, and
        return the new title, or ``None`` when no title could be made."""
        session = await self.db.get_session(session_id)
        if not session:
            return None
        request, reply = await self.db.get_title_context(session_id)
        title = await self._outcome_title(session, request, reply)
        if not title or not await self.db.update_session_title(
            session_id, title, attribution=attribution,
            reason="regenerated", source="outcome",
        ):
            return None
        await self._broadcast_title(session_id, title)
        return title

    async def _outcome_title(self, session: dict, request: str, reply: str) -> str | None:
        session_id = session["id"]
        parent_title = ""
        if session.get("parent_session_id"):
            parent = await self.db.get_session(session["parent_session_id"])
            parent_title = (parent or {}).get("title") or ""
        return await outcome_title(
            self.config, request=request, reply=reply, parent_title=parent_title,
            examples=await self.db.recent_manual_titles(STYLE_EXAMPLES),
            label=session_id,
        )

    async def _broadcast_title(self, session_id: str, title: str) -> None:
        # Global, so the sidebar of every client shows it, not only this chat's.
        await broadcaster.broadcast("__global__", {
            "type": "session_updated", "session_id": session_id, "title": title,
        })


def _is_plan_file(file_path: str) -> bool:
    """A file in the Claude CLI's plans directory, where plan mode keeps the
    session's plan (``<dir>/<slug>.md``).

    The CLI's directory is ``$CLAUDE_CONFIG_DIR/plans`` when that variable
    moves its config directory, else ``~/.claude/plans``. Its
    ``plansDirectory`` setting never applies here: Nerve loads no settings
    files (``setting_sources=[]``).
    """
    if "/.claude/plans/" in file_path:
        return True
    config_dir = os.environ.get("CLAUDE_CONFIG_DIR", "").strip()
    if not file_path or not config_dir:
        return False
    plans = os.path.join(os.path.abspath(os.path.expanduser(config_dir)), "plans")
    return os.path.abspath(os.path.expanduser(file_path)).startswith(plans + os.sep)


def _maybe_broadcast_plan_update(
    session_id: str,
    tool_use_id: str,
    tool_calls_log: list[dict[str, Any]],
) -> None:
    """If a Write/Edit targeted a plan file, broadcast the updated content."""
    # Find the tool call that produced this result
    tool_entry = None
    for entry in reversed(tool_calls_log):
        if entry.get("tool_use_id") == tool_use_id:
            tool_entry = entry
            break
    if not tool_entry:
        return

    tool_name = tool_entry.get("tool", "")
    tool_input = tool_entry.get("input", {})

    if tool_name not in ("Write", "Edit"):
        return

    file_path = str(tool_input.get("file_path", ""))
    if not _is_plan_file(file_path):
        return

    # Read the updated plan file and broadcast
    try:
        with open(file_path) as f:
            content = f.read()
        asyncio.get_event_loop().create_task(
            broadcaster.broadcast_plan_update(session_id, content),
        )
        logger.info("Broadcasted plan update for %s", file_path)
    except Exception as e:
        logger.warning("Failed to read plan file %s: %s", file_path, e)


_FILE_MODIFY_TOOLS = frozenset({"Edit", "Write", "NotebookEdit"})


def _maybe_broadcast_file_changed(
    session_id: str,
    tool_use_id: str,
    tool_calls_log: list[dict[str, Any]],
) -> None:
    """If a file-modifying tool succeeded, broadcast a file_changed event."""
    tool_entry = None
    for entry in reversed(tool_calls_log):
        if entry.get("tool_use_id") == tool_use_id:
            tool_entry = entry
            break
    if not tool_entry:
        return

    tool_name = tool_entry.get("tool", "")
    if tool_name not in _FILE_MODIFY_TOOLS:
        return

    tool_input = tool_entry.get("input", {})
    file_path = str(
        tool_input.get("file_path") or tool_input.get("notebook_path") or ""
    )
    if not file_path:
        return

    try:
        asyncio.get_event_loop().create_task(
            broadcaster.broadcast_file_changed(
                session_id,
                path=file_path,
                operation=tool_name.lower(),
                tool_use_id=tool_use_id,
            ),
        )
    except Exception as e:
        logger.debug("Failed to broadcast file_changed: %s", e)

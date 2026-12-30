"""Agent backend seam — protocols and shared datatypes.

The engine talks to agent runtimes exclusively through
:class:`AgentBackend` / :class:`AgentClient`. Backend-specific behavior
the engine must act on is declared in :class:`BackendCapabilities` —
never discovered via ``isinstance``.

See docs/plans/codex-backend.md §3 for the full design rationale.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Protocol,
    runtime_checkable,
)

from nerve.agent.backends.events import AgentEvent, TurnCompleted
from nerve.widget_state import WIDGET_STATE_TOOL, widgets_drawn

# async (session_id, file_path, content_or_none) -> None
SnapshotFn = Callable[[str, str, "str | None"], Awaitable[None]]
# async (session_id, {"agent_id", "agent_type", "effort"}) -> None
ObserveEffortFn = Callable[[str, dict], Awaitable[None]]
# (agent_id) -> the note for the tool result, or None
ElapsedNoteFn = Callable[[str], "str | None"]


class BackendError(Exception):
    """Base class for backend failures the engine's retry path handles."""


class TransportDiedError(BackendError):
    """The backend subprocess/stream died mid-operation."""


class ForkSourceMissingError(BackendError):
    """The native conversation that a fork branches from no longer exists."""


class TurnRefusedError(BackendError):
    """The runtime will not start the turn; the message says why.

    Nothing of the turn was sent and the runtime is as healthy as before, so
    the engine ends the turn as failed and keeps the client.
    """


# The error of a turn that must continue the session's conversation and
# cannot (see ContextLostError).
CONTEXT_LOST = (
    "The conversation of this session cannot be resumed, so the message did "
    "not run: a new conversation would not have the earlier turns"
)


class ContextLostError(TurnRefusedError):
    """A turn that must continue the session's native conversation found no
    conversation to resume: none is stored, the runtime no longer has it, or
    the runtime dropped it at resume. Nothing of the turn was sent."""

    def __init__(self) -> None:
        super().__init__(CONTEXT_LOST)


@dataclass
class TurnInput:
    """One user turn, engine-normalized.

    ``images``: list of dicts in one of two shapes —
    ``{"media_type": str, "data": <base64 str>}`` or ``{"path": str}``.
    ``documents``: PDF/document blocks (Claude-native; other backends
    surface an inline unsupported-input note instead of dropping them).
    A PDF in either list may also carry ``path``, its saved copy, which a
    backend names to the agent when it cannot send the PDF itself.
    """

    text: str
    images: list[dict[str, Any]] | None = None
    documents: list[dict[str, Any]] | None = None


@dataclass
class SessionSpec:
    """Everything a backend needs to build a client for one session.

    **``system_prompt`` never goes on a command line.** It carries the
    instance's private context — the operator's identity and memory files
    plus TOOLS.md, which indexes where the host's credentials live — and
    argv is world-readable: one unprivileged ``ps`` reads it out of every
    running session at once. Backends must hand it to their runtime out
    of band. Claude writes it to a 0600 file and passes the path
    (``--system-prompt-file``); Codex sends it as ``developerInstructions``
    inside the app-server JSON payload. A new backend that puts it in an
    argument is a data leak, not a style choice —
    ``tests/test_system_prompt_transport.py`` guards the invariant.
    """

    session_id: str
    source: str
    model: str | None
    effort: str
    system_prompt: str
    cwd: str
    resume_native_id: str | None = None
    fork: bool = False
    fork_last_turn_id: str | None = None
    interactive: Any = None          # InteractionHub (typed Any to avoid cycles)
    snapshot: SnapshotFn | None = None
    # Called with (session_id, details) the first time the runtime reports
    # the effort a turn or a sub-agent runs at (details: agent_id, agent_type,
    # effort). Optional: a backend that can't observe it never calls it.
    observe_effort: ObserveEffortFn | None = None
    # Called after a tool call with the id of the agent that made it (""
    # for the main loop): the note to add to the tool result, with the time
    # and how long the turn has run (nerve.agent.turn_clock), or None. A
    # backend that has no hook after a tool call never calls it.
    elapsed_note: ElapsedNoteFn | None = None
    cache_ttl: str = "5m"
    # How full the context gets before the runtime compacts the conversation,
    # in tokens (nerve.agent.context_window). None: the runtime decides. A
    # backend without such a setting ignores it.
    context_window: int | None = None
    max_turns: int = 1000            # 0 = no cap
    idle_timeout: float = 900.0
    # Principal ID that each model request of the client names, for a proxy
    # in front of the model API (nerve.inference_principal): the session's
    # cause in external mode. None: no principal. A backend that cannot send
    # it ignores it.
    inference_principal: str | None = None
    # The session's trigger for the same proxy (nerve.session_origin), in
    # external mode. None: no trigger. A backend that cannot send it ignores it.
    inference_trigger: str | None = None
    # The tag of the session's origin for the same proxy, for example the
    # cron job (nerve.session_origin.origin_tag), in external mode. None: no
    # origin. A backend that cannot send it ignores it.
    inference_origin: str | None = None
    # Registry tools this session is not offered, beyond the backend's own
    # exclusions: the ones of no use on the surface the session is read on
    # (nerve.agent.prompts.surface_excluded_tools).
    excluded_tools: frozenset[str] = frozenset()
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class BackendCapabilities:
    """Engine-visible behavioral differences between backends."""

    cost_is_cumulative: bool = True
    supports_idle_stream: bool = True
    supports_cache_ttl: bool = True
    # The runtime takes the size at which it compacts a conversation
    # (SessionSpec.context_window).
    supports_context_window: bool = False
    interactive_builtins: bool = True
    reports_context_window: bool = False
    # One background task (sub-agent, shell, workflow) can be stopped on its
    # own (AgentClient.stop_task).
    supports_task_stop: bool = False
    # A running foreground Bash call or sub-agent can be moved to the
    # background (AgentClient.background_tasks).
    supports_task_background: bool = False
    # Sub-agents stream their own transcript (sidechain events) to the host.
    supports_agent_transcripts: bool = False
    # The live client tells its context use by category
    # (AgentClient.context_usage).
    supports_context_usage: bool = False
    # The live client can compact the conversation on request
    # (AgentClient.start_compact).
    supports_compact: bool = False
    # The live client answers a question about the conversation outside of it
    # (AgentClient.side_question).
    supports_side_question: bool = False
    # A message can go into the running turn (AgentClient.steer).
    supports_steer: bool = False
    # A chat on this backend can be forked (POST /api/sessions/fork): the
    # runtime can branch its native conversation.
    supports_fork: bool = True


# A side question gets its answer within this many seconds, the start of the
# runtime included.
SIDE_QUESTION_SECONDS = 120.0


@dataclass
class SideAnswer:
    """The answer to a side question (:meth:`AgentClient.side_question`)."""

    text: str
    # What the question used, when the runtime does not count it in the
    # session's next turn (Claude does).
    usage: TurnCompleted | None = None
    # Why there is no answer, when the question used something all the same.
    error: str | None = None


@runtime_checkable
class AgentClient(Protocol):
    """A live, per-session agent runtime (one subprocess under the hood)."""

    @property
    def native_session_id(self) -> str | None:
        """Backend-native session/thread id, once known.

        Codex knows it at ``thread/start``; Claude learns it from the
        first stream message. The engine's cancel-persistence path reads
        this property (never raw stream messages).
        """
        ...

    async def connect(self) -> None: ...

    async def start_turn(self, turn: TurnInput) -> None: ...

    def receive_turn(self) -> AsyncIterator[AgentEvent]:
        """Yield events until (and including) ``TurnCompleted``.

        Must terminate for interrupted and failed turns too — the /stop
        flow's graceful wait depends on it.
        """
        ...

    async def interrupt(self, *, cancel_queued: bool = False) -> None:
        """End the current turn.

        ``cancel_queued`` also drops what the runtime queued for later
        turns (Claude: queued task notifications, so stop-all leaves nothing
        to wake the orchestrator). Backends without such a queue ignore it.
        """
        ...

    async def steer(self, turn: TurnInput, client_msg_id: str) -> bool:
        """Add a message to the running turn: the model reads it at its next
        step. Returns ``False`` when the runtime did not take it (no turn,
        a turn that cannot take input, a refusal); the engine then queues
        the message. When the model reads it, :meth:`receive_turn` yields
        ``SteerDelivered`` with ``client_msg_id``. The default: unsupported."""
        return False

    @property
    def supports_steer(self) -> bool:
        """Whether :meth:`steer` works on this client."""
        return False

    def arrived_steers(self) -> set[str]:
        """The ids of steered messages that the model has, also when
        :meth:`receive_turn` did not yield their ``SteerDelivered`` yet (its
        consumer was stopped). The default: none."""
        return set()

    async def stop_task(self, task_id: str) -> None:
        """Stop one background task (sub-agent, shell, workflow) of the
        runtime without touching the turn. The default: unsupported."""
        raise BackendError("stop_task unsupported")

    @property
    def supports_task_stop(self) -> bool:
        """Whether :meth:`stop_task` works on this client."""
        return False

    async def background_tasks(self, tool_use_id: str | None = None) -> bool:
        """Move running foreground work (a Bash call, a sub-agent) to the
        background: its tool call returns at once and the turn goes on, while
        the work keeps running as a background task. ``tool_use_id`` names
        the call; ``None`` moves all foreground work. Returns ``False`` when
        no running call has that id. The default: unsupported."""
        raise BackendError("background_tasks unsupported")

    @property
    def supports_task_background(self) -> bool:
        """Whether :meth:`background_tasks` works on this client."""
        return False

    @property
    def interrupt_spares_background(self) -> bool:
        """Whether :meth:`interrupt` leaves background agents running.

        ``False`` unless the backend proved it (Claude: the CLI got the
        per-task stop affordance at its first initialize). Stop asks before
        it would end background agents when this is ``False``.
        """
        return False

    async def context_usage(self) -> dict[str, Any]:
        """The context window now: ``total_tokens``, ``max_tokens``,
        ``auto_compact_threshold`` (``None`` when auto-compact is off) and
        ``categories`` (``{"name", "tokens"}`` of each category that is part
        of ``total_tokens``). The default: unsupported."""
        raise BackendError("context_usage unsupported")

    async def start_compact(self) -> None:
        """Send the runtime's compact command as a turn: the runtime replaces
        the conversation so far with a summary. Read the turn with
        :meth:`receive_turn`. The default: unsupported."""
        raise BackendError("compact unsupported")

    async def side_question(
        self, question: str, history: list[tuple[str, str]],
    ) -> SideAnswer:
        """Answer ``question`` from the conversation so far, idle or while a
        turn runs. The model has no tools, and neither the question nor the
        answer goes into the conversation. ``history``: the earlier side
        questions of the same exchange with their answers. The default:
        unsupported."""
        raise BackendError("side questions unsupported")

    async def mcp_app_for_tool(self, tool_name: str) -> "dict[str, str] | None":
        """The MCP App that a call of ``tool_name`` opens:
        ``{"server", "tool", "resource_uri"}`` when the tool belongs to a
        third-party MCP server and is linked to a ``ui://`` view (see
        nerve/mcp_apps.py). The default: none."""
        return None

    async def disconnect(self) -> None:
        """Full teardown, owning every process/transport internal."""
        ...

    def is_alive(self) -> bool: ...

    # -- autonomous/idle stream (only when supports_idle_stream) ------- #

    def try_receive_idle_events(self) -> "list[AgentEvent] | None":
        """Non-parking probe of the between-turns stream.

        One native message's translated events, ``[]`` for skip-and-
        continue payloads, ``None`` when nothing is buffered or the
        stream is closed.
        """
        ...

    async def receive_idle_events(
        self, timeout: "float | None",
    ) -> "list[AgentEvent] | None":
        """Park up to ``timeout`` seconds for the next between-turns
        message; raises ``asyncio.TimeoutError`` on expiry, returns
        ``None`` when the stream ended."""
        ...

    def buffer_used(self) -> int:
        """Messages buffered in the native stream (a count, not bytes; 0
        when N/A)."""
        ...


class AgentBackend(Protocol):
    """Factory + policy for one agent runtime family."""

    name: str
    capabilities: BackendCapabilities

    def default_model(self, source: str) -> str:
        """Default model for a session source when no explicit override."""
        ...

    async def create_client(self, spec: SessionSpec) -> AgentClient:
        """Build and connect a client.

        When a stale resume target had to be discarded (the backend
        recovered by starting a fresh native session), the returned
        client exposes ``resume_dropped == True`` and the engine clears
        the persisted ``sdk_session_id``.
        """
        ...

    def validate_resume_target(self, native_id: str, cwd: str) -> bool:
        """Cheap pre-check that a stored native id is still resumable.

        Backends without a cheap check return True and rely on
        ``create_client``'s resume-miss recovery instead.
        """
        ...

    def cost_counter_start(self, native_id: str, cwd: str) -> float:
        """The value at which the cost counter of a new client starts when
        the client resumes the conversation *native_id* or forks from it.

        Optional, and only for backends with ``cost_is_cumulative``: the
        engine takes a backend without it to start every counter at zero.
        May read files, so the engine calls it in a thread.
        """
        ...

    def write_fork_conversation(
        self, native_id: str, turn_id: str, cwd: str,
    ) -> str | None:
        """Write the conversation of a fork of *native_id* that ends with
        the turn *turn_id*, when the runtime cannot branch at that turn
        itself, and return its id: the fork then resumes that conversation
        as its own. Return None when the runtime can branch there: the
        client then forks (``SessionSpec.fork``).

        Optional: the engine takes a backend without it to branch at every
        turn. May read and write files, so the engine calls it in a thread.
        """
        ...

    def excluded_tools(self) -> set[str]:
        """Nerve-registry tool names NOT to expose for this backend.

        Union the runtime's own exclusions with
        :func:`config_excluded_tools`, which every backend shares.
        """
        ...

    async def validate_model(self, model: str) -> None:
        """Raise :class:`BackendError` when *model* cannot be served."""
        ...


def config_excluded_tools(config: Any, library: Any = None) -> set[str]:
    """Registry tools the configuration leaves nothing to serve.

    Separate from a backend's own exclusions, which turn on the runtime
    rather than the config. Read per session, so a reload takes effect
    without a restart.

    A tool that is offered but can only refuse costs a turn to find that
    out. ``send_channel_message`` is the case: outbound is off by default,
    and with it off no destination is reachable. ``list_channel_conversations``
    needs a channel that can list (``listing_channels``), and only hosted
    Slack that is switched on can. ``read_channel_messages``, ``read_channel_file``
    and ``delete_channel_message`` use the same channel. The memory tools
    are another case:
    they serve memU, and with ``memory.backend: loom`` the agent
    uses Loom's own tools from the MCP gateway's catalog instead.
    ``widget_state`` reads what the web chat's widgets saved, and without
    the sandbox that draws widgets there is no widget. ``publish_artifact``
    exists only in external mode with ``artifacts.publish`` on. The tools
    of the skills library (``library_search``, ``library_propose_change``,
    ``library_proposals``) exist only where Nerve reads a library and
    ``library`` (the engine's :class:`~nerve.skills.library.GatewayLibrary`)
    has a library document; with no ``library`` they are left out. The
    session tools (``session_create`` and the others) are left out while
    ``sessions.spawn.enabled`` is off.
    The topic tools need a Telegram bot with ``telegram.topics.enabled`` on.
    """
    excluded: set[str] = set()
    if not config.outbound_channels:
        excluded.add("send_channel_message")
    if not config.listing_channels:
        excluded.update((
            "list_channel_conversations", "read_channel_messages", "read_channel_file", "delete_channel_message",
        ))
    if not widgets_drawn(config):
        excluded.add(WIDGET_STATE_TOOL)
    telegram = config.telegram
    if not (telegram.enabled and telegram.bot_token and telegram.topics.enabled):
        from nerve.agent.tools.handlers.session_topics import SESSION_TOPIC_SPECS

        excluded.update(spec.name for spec in SESSION_TOPIC_SPECS)
    if config.memory.backend == "loom":
        from nerve.agent.tools.handlers.memory import MEMORY_SPECS

        excluded.update(spec.name for spec in MEMORY_SPECS)
    from nerve.artifacts.publish import PUBLISH_TOOL, publish_active

    if not publish_active(config):
        excluded.add(PUBLISH_TOOL)
    from nerve.skills.library_proposals import excluded_library_tools

    excluded.update(excluded_library_tools(config, library))
    if not config.sessions.spawn.enabled:
        from nerve.agent.spawn_policy import SESSION_TOOLS

        excluded.update(SESSION_TOOLS)
    return excluded


def runtime_only_catalog_tools(servers: Any) -> dict[str, list[str]]:
    """The tools of the MCP gateway's catalog servers in ``servers`` that the
    model is not offered, by server name, sorted.

    The runtime calls these tools itself: the upload tools of the
    ``nerve-artifacts`` server, which ``publish_artifact`` uses
    (:data:`nerve.artifacts.publish.RUNTIME_ONLY_TOOLS`). Each backend keeps
    them out of the tool list of the model in its own form. Every other tool
    of a server stays, also a tool that the runtime does not know.
    """
    from nerve.artifacts.publish import RUNTIME_ONLY_TOOLS

    names = {getattr(server, "name", "") for server in servers if getattr(server, "enabled", True)}
    return {name: sorted(tools) for name, tools in RUNTIME_ONLY_TOOLS.items() if name in names}

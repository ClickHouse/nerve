"""Agent backends — pluggable runtimes behind one engine seam.

The engine constructs every configured backend once at init via
:func:`build_backends` and resolves one per session (sticky — see
docs/plans/codex-backend.md §3). Backends receive their collaborators
through :class:`BackendDeps` to avoid engine↔backend import cycles.
"""

from __future__ import annotations

from collections.abc import Awaitable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable

from nerve.agent.backends.base import (
    AgentBackend,
    AgentClient,
    BackendCapabilities,
    BackendError,
    ForkSourceMissingError,
    SessionSpec,
    TransportDiedError,
    TurnInput,
    TurnRefusedError,
)
from nerve.agent.backends.events import (
    AgentEvent,
    ContextObserved,
    ModelObserved,
    NormalizedUsage,
    SteerDelivered,
    SubagentStarted,
    SubagentUsage,
    SystemEvent,
    TextDelta,
    ThinkingDelta,
    ToolResult,
    ToolOutputDelta,
    ToolUse,
    TurnCompleted,
)

if TYPE_CHECKING:
    from nerve.config import NerveConfig
    from nerve.db import Database


async def _serving_now() -> None:
    """The default of :attr:`BackendDeps.mcp_serving`: no wait."""


@dataclass
class BackendDeps:
    """Collaborators a backend may need, provided by the engine.

    Callables (rather than direct references) where the underlying value
    is hot-reloadable or wired up after engine construction.

    ``config`` is one of the hot ones. A config reload replaces the process
    config object; a backend that captured the old one would keep sending the
    options the operator has just changed, while the engine — which *is*
    re-pointed — reported the change applied and rendered it in the UI. One key
    live on one side of that seam and frozen on the other is the hardest state
    to diagnose there is, so backends resolve config per read instead of holding
    it.
    """

    config: Callable[[], "NerveConfig"]
    db: "Database"
    registry: Any                                   # ToolRegistry
    tool_ctx_factory: Callable[[str], Any]          # session_id -> ToolContext
    external_mcp_servers: Callable[[], list]        # live McpServerConfig cache
    claude_plugins: Callable[[], list] = field(default=lambda: [])
    # Codex tool-bridge collaborators (None until the gateway wires them):
    gateway_port: Callable[[], int | None] = field(default=lambda: None)
    mint_session_token: Callable[[str], str] | None = None
    # Returns when the listener at ``gateway_port`` serves, or after a bounded
    # wait. Codex awaits it before a session's process starts.
    mcp_serving: Callable[[], Awaitable[None]] = field(default=_serving_now)
    # External mode: every server in ``external_mcp_servers`` comes from the
    # MCP gateway's catalog (see nerve.mcp_gateway).
    managed_mcp: bool = False
    # External mode: the library of the MCP gateway
    # (nerve.skills.library.GatewayLibrary), None without one. Its tools
    # exist only while it has a library document.
    library: Callable[[], Any] = field(default=lambda: None)


def build_backends(deps: BackendDeps) -> dict[str, AgentBackend]:
    """Construct every known backend.

    Every backend is always constructed (construction is cheap, imports no
    optional SDK and has no side effects beyond mkdir of the codex home): a
    session created on codex must stay resumable even after the operator
    flips the config default back to claude, because the sticky
    ``sessions.backend`` column routes to the stored backend regardless of
    current config.
    """
    from nerve.agent.backends.antigravity import AntigravityBackend
    from nerve.agent.backends.claude import ClaudeBackend
    from nerve.agent.backends.codex import CodexBackend

    return {
        "claude": ClaudeBackend(deps),
        "codex": CodexBackend(deps),
        "antigravity": AntigravityBackend(deps),
    }


__all__ = [
    "AgentBackend",
    "AgentClient",
    "AgentEvent",
    "BackendCapabilities",
    "BackendDeps",
    "BackendError",
    "ContextObserved",
    "ForkSourceMissingError",
    "ModelObserved",
    "NormalizedUsage",
    "SessionSpec",
    "SteerDelivered",
    "SubagentStarted",
    "SubagentUsage",
    "SystemEvent",
    "TextDelta",
    "ThinkingDelta",
    "ToolResult",
    "ToolOutputDelta",
    "ToolUse",
    "TransportDiedError",
    "TurnCompleted",
    "TurnInput",
    "TurnRefusedError",
    "build_backends",
]

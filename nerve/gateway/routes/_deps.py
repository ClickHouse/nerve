"""Centralized dependency container for route modules.

Replaces the module-level globals (_engine, _db, _notification_service)
that were previously scattered across routes.py.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine
    from nerve.agent.tools import ToolContext, ToolRegistry
    from nerve.db import Database
    from nerve.external_agents.sync_service import SyncService
    from nerve.identity import Actor
    from nerve.notifications.service import NotificationService


@dataclass
class RouteDeps:
    engine: "AgentEngine"
    db: "Database"
    notification_service: "NotificationService | None" = None
    external_agents_sync: "SyncService | None" = None
    # The gateway serves the sandbox document of MCP Apps, and with it draws
    # widgets and, in local mode, shows views. The lifespan decides it once,
    # at startup.
    mcp_apps_serving: bool = False
    # The gateway serves the sandbox document for the Preview tab
    # (``artifacts.preview``). It turns on no view and no widget.
    preview_serving: bool = False


def set_mcp_apps_serving(serving: bool) -> None:
    """Say whether this gateway serves the sandbox document of MCP Apps,
    once the lifespan has decided it
    (:func:`nerve.gateway.mcp_apps_sandbox.serves_sandbox`).

    The MCP Apps routes, the widget routes, the route of the document itself
    and the headers of the web UI read it through :func:`get_deps`: the
    feature is on for the web UI as a whole or not at all.
    """
    if _deps is None:
        raise RuntimeError("init_deps() must be called before set_mcp_apps_serving()")
    _deps.mcp_apps_serving = bool(serving)


def set_preview_serving(serving: bool) -> None:
    """Say whether this gateway serves the sandbox document for the Preview
    tab, once the lifespan has decided it
    (:func:`nerve.gateway.mcp_apps_sandbox.serves_preview`).

    The preview routes, the route of the document and the headers of the web
    UI read it. The MCP Apps and widget routes do not.
    """
    if _deps is None:
        raise RuntimeError("init_deps() must be called before set_preview_serving()")
    _deps.preview_serving = bool(serving)


def set_external_agents_sync(service: "SyncService | None") -> None:
    """Wire the external-agents sync service after lifespan creates it.

    Symmetric to :func:`set_notification_service`. Routes that expose
    sync status / manual re-sync read the live service through
    :func:`get_deps`.
    """
    if _deps is None:
        raise RuntimeError("init_deps() must be called before set_external_agents_sync()")
    _deps.external_agents_sync = service


_deps: RouteDeps | None = None


def init_deps(engine: "AgentEngine", db: "Database") -> None:
    """Initialize route dependencies. Called once during server startup."""
    global _deps
    _deps = RouteDeps(engine=engine, db=db)


def set_notification_service(service: "NotificationService") -> None:
    """Wire notification service after it's created."""
    if _deps is None:
        raise RuntimeError("init_deps() must be called before set_notification_service()")
    _deps.notification_service = service


def get_deps() -> RouteDeps:
    """Get the dependency container. Raises if not initialized."""
    if _deps is None:
        raise RuntimeError("Route dependencies not initialized. Call init_deps() first.")
    return _deps


def get_tool_registry() -> "ToolRegistry":
    """Return the live tool registry from the engine.

    HTTP routes that invoke tools (``task_create``, ``task_update``, etc.)
    use this to call into the unified handler surface, so business logic
    stays in one place instead of duplicated between the MCP path and the
    REST path.
    """
    return get_deps().engine.registry


def build_route_tool_context(
    session_id: str = "system", *, actor: "Actor | None" = None,
) -> "ToolContext":
    """Construct a :class:`ToolContext` for an HTTP-route-initiated tool call.

    Routes don't belong to an LLM session, so we use a stable
    ``session_id`` value (``"system"`` by default) for any tool that
    reads ``ctx.session_id``. Notification-style tools are *not* invoked
    from routes today, but if they ever are they'll attribute to that
    well-known sentinel.

    ``actor`` is the request's actor. A person who calls a route makes the
    change for themselves, so it is both the actor and the cause of the
    handler's writes.
    """
    from nerve.agent.tools import ToolContext  # local import to avoid cycle

    deps = get_deps()
    engine = deps.engine
    return ToolContext(
        session_id=session_id,
        workspace=engine.config.workspace,
        db=deps.db,
        memory_bridge=engine._memory_bridge,
        xmemory_bridge=engine._xmemory_bridge,
        config=engine.config,
        skill_manager=engine._skill_manager,
        engine=engine,
        notification_service=deps.notification_service,
        actor=actor,
        cause=actor,
    )

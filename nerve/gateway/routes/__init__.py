"""Route assembler — collects all domain routers into one APIRouter.

Usage in server.py:
    from nerve.gateway.routes import register_all_routes, init_deps, set_notification_service
    init_deps(engine, db)
    app.include_router(register_all_routes())
"""

from __future__ import annotations

from fastapi import APIRouter

from nerve.artifacts.publish import publish_active
from nerve.config import get_config
from nerve.gateway.auth import is_external_mode
from nerve.notifications import webpush
from nerve.gateway.routes._deps import (
    get_deps,
    init_deps,
    set_external_agents_sync,
    set_mcp_apps_serving,
    set_notification_service,
    set_preview_serving,
)
from nerve.gateway.routes import (
    accounts,
    actors,
    artifacts,
    agents,
    chat_shares,
    auth,
    setup,
    settings,
    sessions,
    session_context,
    session_summaries,
    side_questions,
    tasks,
    plans,
    skills,
    skills_library,
    mcp_servers,
    mcp_apps,
    memory,
    preview,
    diagnostics,
    cron,
    sources,
    notifications,
    push,
    files,
    github,
    workspace,
    external_agents,
    prompt_rewrite,
    models,
    codex,
    workflow_runs,
    review_loops,
    config,
    tour,
    widget_state,
)

__all__ = [
    "register_all_routes",
    "init_deps",
    "set_notification_service",
    "set_external_agents_sync",
    "set_mcp_apps_serving",
    "set_preview_serving",
    "get_deps",
]


def register_all_routes() -> APIRouter:
    """Assemble and return the combined API router.

    In external mode, the gateway manages people, so the local account routes
    and the first-account claim are not registered. The platform delivers Web
    Push, so the push subscription routes are not registered either; the app
    manifest is. The setup checklist is registered in both modes: any
    signed-in person may run setup.
    """
    local_accounts = not is_external_mode()
    router = APIRouter()
    router.include_router(auth.router)
    if local_accounts:
        router.include_router(accounts.router)
    router.include_router(actors.router)
    if local_accounts:
        router.include_router(setup.claim_router)
    router.include_router(setup.router)
    router.include_router(settings.router)
    router.include_router(tour.router)
    router.include_router(sessions.router)
    router.include_router(session_context.router)
    router.include_router(session_summaries.router)
    router.include_router(side_questions.router)
    router.include_router(agents.router)
    router.include_router(tasks.router)
    router.include_router(plans.router)
    # Before the skill routes, whose /api/skills/{skill_id:path} takes any rest.
    router.include_router(skills_library.router)
    router.include_router(skills.router)
    router.include_router(mcp_servers.router)
    router.include_router(mcp_apps.router)
    router.include_router(widget_state.router)
    router.include_router(memory.router)
    # Only with artifacts.preview: with the switch off no preview route exists.
    if get_config().artifacts_preview_active:
        router.include_router(preview.router)
    # Only in external mode with artifacts.publish: the Publish button and
    # the shares of chats.
    if publish_active(get_config()):
        router.include_router(artifacts.router)
        router.include_router(chat_shares.router)
    router.include_router(diagnostics.router)
    router.include_router(cron.router)
    router.include_router(sources.router)
    router.include_router(notifications.router)
    router.include_router(push.manifest_router)
    if not webpush.platform_sends():
        router.include_router(push.router)
    router.include_router(files.router)
    router.include_router(github.router)
    router.include_router(workspace.router)
    router.include_router(external_agents.router)
    router.include_router(prompt_rewrite.router)
    router.include_router(models.router)
    router.include_router(codex.router)
    router.include_router(workflow_runs.router)
    router.include_router(review_loops.router)
    router.include_router(config.router)
    return router

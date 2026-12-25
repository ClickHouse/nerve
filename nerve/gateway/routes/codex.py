"""Codex operator/preflight and worker-token endpoints."""

from __future__ import annotations

import re

from fastapi import APIRouter, Depends, HTTPException, Request

from nerve.agent.backends.codex import daybreak
from nerve.agent.backends.codex.ultracode import (
    installation_status,
    list_dashboard_runs,
    read_dashboard_run,
    recoverable_runs,
)
from nerve.agent.mcp_selection import selection_from_metadata
from nerve.gateway.auth import (
    ACTOR_CONTEXT_HEADER,
    MCP_WORKER_CLAIM,
    NO_IDENTITY_DETAIL,
    NO_SECRET_DETAIL,
    create_mcp_session_token,
    effective_jwt_secret,
    identity_store,
    is_external_mode,
    require_auth,
    resolve_actor_from_claims,
)
from nerve.gateway.routes._deps import get_deps
from nerve.identity import ActorResolutionError
from nerve.mcp_server.auth import McpAuthError, authenticate_mcp, bound_session_id

router = APIRouter()
WORKER_TOKEN_HEADER_DETAIL = f"This route does not accept the {ACTOR_CONTEXT_HEADER} header"
_WORKER_ID_RE = re.compile(r"^ultracode-[a-f0-9]{16}$")


def _dashboard_deps():
    deps = get_deps()
    ultracode = deps.engine.config.codex.ultracode
    if not (ultracode.enabled and ultracode.dashboard):
        # A 404 lets old/current frontends feature-detect this optional page
        # without advertising a disabled operator surface.
        raise HTTPException(status_code=404, detail="Ultracode dashboard is disabled")
    return deps


@router.post("/api/codex/worker-token")
async def mint_worker_token(request: Request):
    """Exchange a parent session token for a worker-scoped two-hour token.

    The only caller is the worker shim of a Codex session
    (``nerve.agent.backends.codex.worker_wrapper``), which calls the gateway
    on 127.0.0.1 with the parent token and never sends the actor context
    header. A request with that header comes through the gateway in front of
    Nerve, on behalf of a person or another agent: in external mode it never
    runs as the system actor here, so it is refused.
    """
    if is_external_mode() and request.headers.getlist(ACTOR_CONTEXT_HEADER):
        raise HTTPException(status_code=403, detail=WORKER_TOKEN_HEADER_DETAIL)
    deps = get_deps()
    body = await request.json()
    worker_id = str(body.get("worker_id") or "")
    if not _WORKER_ID_RE.fullmatch(worker_id):
        raise HTTPException(status_code=400, detail="Invalid Ultracode worker id")
    secret = effective_jwt_secret(deps.engine.config)
    if not secret:
        # No secret is pinned before startup completes, so there is nothing
        # to sign with.
        raise HTTPException(status_code=503, detail=NO_SECRET_DETAIL)
    try:
        payload = authenticate_mcp(request.scope, deps.engine.config)
    except McpAuthError as e:
        raise HTTPException(status_code=401, detail=str(e)) from e
    # Every ingress that verifies a token resolves an actor, this one included:
    # the caller is a backend agent subprocess, so it resolves to the system
    # principal, and an instance whose identity bootstrap has not run hands out
    # no credentials at all.
    store = identity_store()
    if store is None:
        raise HTTPException(status_code=503, detail=NO_IDENTITY_DETAIL)
    try:
        await resolve_actor_from_claims(store, payload)
    except ActorResolutionError as e:
        raise HTTPException(status_code=401, detail=str(e)) from e
    session_id = bound_session_id(payload)
    if not session_id or (payload or {}).get(MCP_WORKER_CLAIM):
        raise HTTPException(status_code=403, detail="Parent MCP session token required")
    token = create_mcp_session_token(
        secret, session_id, ttl_seconds=2 * 60 * 60, worker_id=worker_id,
    )
    response = {"token": token, "worker_id": worker_id, "expires_in": 7200}
    worker_config = await _worker_config(deps, session_id)
    if worker_config:
        response["config"] = worker_config
    worker_daybreak = await _worker_daybreak(deps, session_id)
    if worker_daybreak is not None:
        response["daybreak"] = worker_daybreak
    return response


async def _worker_config(deps, session_id: str) -> list[str]:
    """The ``--config`` overrides that a worker adds for the MCP servers
    that its parent session is kept from (``mcp_only`` / ``mcp_exclude``).

    A worker runs in a turn of its parent's runtime, so the runtime's limit
    is the one it keeps to: the servers of Codex's own config that the
    runtime turned off, known to the live client only
    (``CodexClient.worker_limit_overrides``). A change of the session's
    choice is stored at once and reaches the runtime at its next turn. With
    no such runtime, the session's stored choice decides. A limited session
    whose servers are not known gets no token: its worker must not start
    with a server that the session is kept from.
    """
    sessions = getattr(deps.engine, "sessions", None)
    client = sessions.get_client(session_id) if sessions is not None else None
    of_runtime = getattr(client, "worker_limit_overrides", None)
    if callable(of_runtime):
        overrides = of_runtime()
    else:
        db = getattr(deps, "db", None)
        session = await db.get_session(session_id) if db is not None else None
        selection = selection_from_metadata((session or {}).get("metadata"))
        limited = selection.only is not None or bool(selection.exclude)
        overrides = None if limited else []
    if overrides is None:
        raise HTTPException(
            status_code=409,
            detail=(
                "The MCP servers that this session is kept from are not known "
                "yet, so no worker starts"
            ),
        )
    return overrides


async def _worker_daybreak(deps, session_id: str) -> dict | None:
    """What a worker needs to follow its parent chat's Daybreak switch.

    ``None`` with the switch off: the answer is then what it was before the
    switch existed. With it on, the chat's model and the program of each
    model, and a mark when the Codex that Nerve runs cannot give a worker
    the program (see ``CodexBackend.worker_daybreak``). The worker wrapper
    adds the program to the worker's command line, and starts no worker
    that would run without it.
    """
    # Without a database there is no session row, and so no switch.
    db = getattr(deps, "db", None)
    session = await db.get_session(session_id) if db is not None else None
    if not daybreak.enabled(session):
        return None
    backend = deps.engine._backends["codex"]
    return backend.worker_daybreak(
        session.get("model") or backend.default_model(session.get("source") or "web"),
    )


@router.get("/api/codex/status", dependencies=[Depends(require_auth)])
async def codex_status():
    deps = get_deps()
    backend = deps.engine._backends.get("codex")
    preflight = await backend.preflight() if backend is not None else {
        "available": False, "reason": "Codex backend is not registered",
    }
    return {
        "preflight": preflight,
        "ultracode": installation_status(deps.engine.config),
        "recoverable_runs": recoverable_runs(deps.engine.config),
    }


@router.get(
    "/api/codex/ultracode/dashboard", dependencies=[Depends(require_auth)],
)
async def ultracode_dashboard_status():
    deps = _dashboard_deps()
    status = installation_status(deps.engine.config)
    return {
        "enabled": True,
        "installed": bool(status.get("installed")),
        "version": status.get("version"),
        "read_only": True,
        # Explicitly distinguish this safe renderer from upstream's detached
        # unauthenticated mutation server.
        "upstream_ui": False,
    }


@router.get("/api/codex/ultracode/runs", dependencies=[Depends(require_auth)])
async def ultracode_dashboard_runs(limit: int = 50):
    deps = _dashboard_deps()
    return {"runs": list_dashboard_runs(deps.engine.config, limit=limit)}


@router.get(
    "/api/codex/ultracode/runs/{workflow_id}", dependencies=[Depends(require_auth)],
)
async def ultracode_dashboard_run(workflow_id: str):
    deps = _dashboard_deps()
    run = read_dashboard_run(deps.engine.config, workflow_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Ultracode run not found")
    return {"run": run}

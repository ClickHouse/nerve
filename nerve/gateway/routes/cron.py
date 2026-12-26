"""Cron job routes."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.identity import Actor, attribution_for

router = APIRouter(dependencies=[Depends(require_auth)])


@router.get("/api/cron/jobs")
async def list_cron_jobs():
    """List all registered cron/source jobs with schedule and next run."""
    from nerve.gateway.server import _cron_service

    if not _cron_service:
        return {"jobs": []}

    jobs = await _cron_service.list_jobs()
    return {"jobs": jobs}


@router.get("/api/cron/schedule")
async def cron_schedule():
    """The next work the instance will start on its own, and what each job's
    gates forecast for its next run (see ``CronService.schedule_report``)."""
    from nerve.gateway.server import _cron_service

    if not _cron_service:
        return {"next": None, "jobs": []}

    return await _cron_service.schedule_report()


@router.post("/api/cron/reload")
async def reload_cron_jobs():
    """Re-read cron config and apply changes to the scheduler without a restart."""
    from nerve.config import ConfigError
    from nerve.gateway.server import _cron_service

    if not _cron_service:
        raise HTTPException(status_code=503, detail="Cron service not available")

    try:
        result = await _cron_service.reload()
    except ConfigError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    return {"reloaded": True, **result}


@router.post("/api/cron/jobs/{job_id}/trigger")
async def trigger_cron_job(job_id: str, actor: Actor = Depends(require_auth)):
    """Manually trigger a specific cron job or source runner.

    The run log records the person as actor and cause. A job's turn runs as
    the system actor on their behalf.
    """
    from nerve.gateway.server import _cron_service

    if not _cron_service:
        raise HTTPException(status_code=503, detail="Cron service not available")

    attribution = attribution_for(actor)
    # Source runner
    runners = getattr(_cron_service, "_source_runners", [])
    runner = next((r for r in runners if r.job_id == job_id), None)
    if runner:
        await _cron_service._run_source_wrapper(runner, attribution, origin="manual")
        return {"job_id": job_id, "triggered": True}

    # Regular cron job
    try:
        await _cron_service.run_job(job_id, attribution=attribution)
        return {"job_id": job_id, "triggered": True}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


class JobEnabledRequest(BaseModel):
    enabled: bool


@router.put("/api/cron/jobs/{job_id}/enabled")
async def set_cron_job_enabled(
    job_id: str, req: JobEnabledRequest, actor: Actor = Depends(require_auth),
):
    """Switch a cron job on or off: write ``enabled`` into its YAML file and
    reload. A person's action: a system or MCP token gets 403."""
    from nerve.gateway.server import _cron_service

    await _change_job(actor, lambda: _cron_service.set_job_enabled(job_id, req.enabled))
    return {"job_id": job_id, "enabled": req.enabled}


async def _change_job(actor: Actor, change: Callable[[], Awaitable[object]]) -> None:
    """Run ``change``, which writes a job's YAML file, with its failures as
    HTTP errors."""
    from nerve.config import ConfigError
    from nerve.cron.service import CronToggleRefused
    from nerve.gateway.server import _cron_service

    if not actor.is_human:
        raise HTTPException(status_code=403, detail="A person changes cron jobs here, not a token.")
    if not _cron_service:
        raise HTTPException(status_code=503, detail="Cron service not available")

    try:
        await change()
    except CronToggleRefused as e:
        raise HTTPException(status_code=409, detail=str(e)) from e
    except ConfigError as e:  # before ValueError, its base class
        raise HTTPException(status_code=400, detail=str(e)) from e
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
    except OSError as e:
        raise HTTPException(status_code=500, detail="The cron file could not be written.") from e


@router.get("/api/cron/mcp-servers")
async def list_cron_mcp_servers():
    """The MCP servers that a cron job can be given or kept from."""
    from nerve.gateway.server import _cron_service

    return {"servers": await _cron_service.mcp_servers() if _cron_service else []}


@router.get("/api/cron/tools")
async def list_cron_tools():
    """The built-in tools and the tools of Nerve that ``tools_only`` of a job
    or a chat can name, each with a line on what it is for."""
    from nerve.gateway.server import _cron_service

    return {"tools": _cron_service.tools() if _cron_service else []}


@router.get("/api/cron/mcp-servers/{name}/tools")
async def list_cron_mcp_server_tools(name: str):
    """The tools of one MCP server, for turning single ones off
    (``mcp_tools_exclude``): ``{"tools": [{"name", "description"}], "error"}``.
    Nerve asks the server, so the answer can take some seconds; ``error``
    says why there is no list. 404 for a server that sessions do not get."""
    from nerve.gateway.server import _cron_service

    if not _cron_service:
        raise HTTPException(status_code=503, detail="Cron service not available")
    try:
        return await _cron_service.server_tools(name)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e


class JobMcpRequest(BaseModel):
    mode: Literal["all", "only", "exclude"]
    servers: list[str] = []


@router.put("/api/cron/jobs/{job_id}/mcp")
async def set_cron_job_mcp(
    job_id: str, req: JobMcpRequest, actor: Actor = Depends(require_auth),
):
    """Choose the MCP servers of a cron job's sessions: write ``mcp_only`` or
    ``mcp_exclude`` into its YAML file and reload. A person's action, as the
    Active switch."""
    from nerve.gateway.server import _cron_service

    await _change_job(
        actor, lambda: _cron_service.set_job_mcp(job_id, req.mode, req.servers),
    )
    return {"job_id": job_id, "mode": req.mode, "servers": req.servers}


class JobToolsRequest(BaseModel):
    tools: list[str] | None


@router.put("/api/cron/jobs/{job_id}/tools")
async def set_cron_job_tools(
    job_id: str, req: JobToolsRequest, actor: Actor = Depends(require_auth),
):
    """Limit a cron job to the named built-in tools and tools of Nerve
    (``tools_only``), or lift the limit with ``null``. A person's action."""
    from nerve.gateway.server import _cron_service

    await _change_job(actor, lambda: _cron_service.set_job_tools(job_id, req.tools))
    return {"job_id": job_id, "tools": req.tools}


class JobMcpToolsRequest(BaseModel):
    mcp_tools_exclude: dict[str, list[str]] | None


@router.put("/api/cron/jobs/{job_id}/mcp-tools")
async def set_cron_job_mcp_tools(
    job_id: str, req: JobMcpToolsRequest, actor: Actor = Depends(require_auth),
):
    """Turn off single tools of a cron job's MCP servers
    (``mcp_tools_exclude``), by server; ``null`` or ``{}`` turns none off.
    A person's action."""
    from nerve.gateway.server import _cron_service

    await _change_job(
        actor, lambda: _cron_service.set_job_mcp_tools(job_id, req.mcp_tools_exclude),
    )
    return {"job_id": job_id, "mcp_tools_exclude": req.mcp_tools_exclude}


@router.post("/api/cron/jobs/{job_id}/rotate")
async def rotate_cron_session(job_id: str):
    """Force-rotate a persistent cron session's context."""
    from nerve.gateway.server import _cron_service

    if not _cron_service:
        raise HTTPException(status_code=503, detail="Cron service not available")

    try:
        result = await _cron_service.rotate_session(job_id)
        return result
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


def _in_progress() -> frozenset[int]:
    """The rows of the run log whose runs the cron service has in progress."""
    from nerve.gateway.server import _cron_service

    return _cron_service.runs_in_progress() if _cron_service else frozenset()


def _mark_runs(runs: list[dict], before: frozenset[int]) -> list[dict]:
    """Each run of the run log with what the cron service knows of it.

    ``going``: the run is in progress. A row without a result does not tell
    by itself: a process that stopped during a run left its row behind.
    ``interrupted``: it is such a row (opened before the cron service
    started). A row without a result that is neither can be a run of
    another process (``nerve cron <job>``): it only has no result yet.

    ``before`` is :func:`_in_progress` from before the rows were read. A run
    that ended while they were read is in it and no longer in progress now;
    its row was read without a result, so it counts as going, and the event
    of its end makes the client read again.
    """
    from nerve.gateway.server import _cron_service

    live = before | _in_progress()
    for run in runs:
        open_row = run.get("status") is None
        run["going"] = open_row and run.get("id") in live
        run["interrupted"] = bool(
            open_row and not run["going"] and _cron_service
            and _cron_service.left_behind(run.get("started_at"))
        )
    return runs


@router.get("/api/cron/jobs/{job_id}/chats")
async def get_cron_chats(job_id: str, limit: int = 5):
    """The chats of a job, newest first: one for each session that its runs
    ran in, with the latest run in it and the number of runs
    (see ``CronStore.get_cron_chats``). ``going`` tells whether that run is
    in progress, ``interrupted`` whether it was left without a result."""
    deps = get_deps()
    before = _in_progress()
    chats = await deps.db.get_cron_chats(job_id, limit=max(1, min(limit, 50)))
    return {"job_id": job_id, "chats": _mark_runs(chats, before)}


@router.get("/api/cron/logs")
async def get_cron_logs(
    job_id: str = "",
    limit: int = 50,
    offset: int = 0,
    hide_empty: bool = False,
    session_id: str = "",
):
    """Runs newest first. ``hide_empty`` leaves out the source runs that found
    nothing new; ``empty`` is their number, whether hidden or not.
    ``session_id`` keeps the runs in that session. ``going`` tells of each
    run whether it is in progress, ``interrupted`` whether it was left
    without a result."""
    deps = get_deps()
    before = _in_progress()
    limit = max(1, min(limit, 200))
    offset = max(0, offset)
    job = job_id or None
    # Named only when asked for: a list of all runs reads as before.
    only = {"session_id": session_id} if session_id else {}
    logs = await deps.db.get_cron_logs(
        job_id=job, limit=limit, offset=offset, hide_empty=hide_empty, **only,
    )
    total = await deps.db.count_cron_logs(job_id=job, hide_empty=hide_empty, **only)
    empty = await deps.db.count_empty_cron_logs(job_id=job, **only)
    return {
        "logs": _mark_runs(logs, before), "total": total, "empty": empty, "limit": limit, "offset": offset,
    }

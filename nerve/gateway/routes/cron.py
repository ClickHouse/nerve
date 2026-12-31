"""Cron job routes."""

from __future__ import annotations

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.identity import Actor, attribution_for

router = APIRouter(dependencies=[Depends(require_auth)])


# The answers. The routes name them with ``responses``, as in tasks.py.


CronRunStatus = Literal["success", "error", "stopped", "missed"] | None


class CronLastRun(BaseModel):
    status: CronRunStatus
    started_at: str
    finished_at: str | None
    session_id: str | None


class CronRunning(BaseModel):
    runs: int
    started_at: str
    session_id: str | None


class CronLastFinished(BaseModel):
    status: Literal["success", "error"]
    started_at: str
    finished_at: str | None
    summary: str | None
    error: str | None
    session_id: str | None


class CronJobStats(BaseModel):
    runs: int
    success: int
    error: int
    missed: int


class _CronJobRow(BaseModel):
    id: str
    schedule: str
    description: str
    enabled: bool
    next_run: str | None
    last_run: CronLastRun | None
    running: CronRunning | None
    last_finished: CronLastFinished | None
    failures: int
    stats_7d: CronJobStats


class CronJob(_CronJobRow):
    type: Literal["cron"]
    kind: Literal["agent", "workflow"]
    source: Literal["system", "user"]
    prompt_file: str
    prompt_workspace_path: str | None
    session_mode: str
    lock: bool
    gates: list[str]
    last_session_id: str | None


class CronSource(_CronJobRow):
    """A source runner in the list of the jobs."""

    type: Literal["source"]
    kind: Literal["source"]
    last_session_id: None


class CronJobList(BaseModel):
    jobs: list[Annotated[CronJob | CronSource, Field(discriminator="type")]]


class CronScheduledTick(BaseModel):
    at: str
    name: str = Field(
        description=(
            "A job id, source:<name>, or wakeup:<start of the session id>. Each character "
            "outside A-Za-z0-9._:- is _, and the end is cut after 64 characters, so it can "
            "differ from the id in jobs"
        ),
    )
    kind: Literal["cron", "source", "wakeup"]


class CronJobForecast(BaseModel):
    id: str
    next_run: str | None
    forecast: Literal["run", "skip"] | None = Field(description="null without a next run")
    reason: str | None = Field(description="Only for skip")


class CronSchedule(BaseModel):
    next: CronScheduledTick | None
    jobs: list[CronJobForecast]


class CronTriggered(BaseModel):
    job_id: str
    triggered: bool


class CronJobEnabled(BaseModel):
    job_id: str
    enabled: bool


class CronRotated(BaseModel):
    job_id: str
    rotated: bool
    session_age_hours: float | None
    old_session_id: str | None
    new_session_id: str | None


class CronChat(BaseModel):
    """A chat of a job, with the latest run in it."""

    id: int
    job_id: str
    session_id: str
    status: Literal["success", "error", "stopped"] | None
    started_at: str
    finished_at: str | None
    summary: str | None
    error: str | None
    going: bool
    interrupted: bool
    runs: int
    first_started_at: str
    cost_usd: float | None


class CronChatList(BaseModel):
    job_id: str
    chats: list[CronChat]


class CronLog(BaseModel):
    """A run in the log."""

    id: int
    job_id: str
    session_id: str | None
    status: CronRunStatus
    started_at: str
    finished_at: str | None
    as_of: str | None
    summary: str | None
    output: str | None
    error: str | None
    records: int | None
    actor_id: str | None
    caused_by_actor_id: str | None
    session_cost_usd: float | None
    going: bool
    interrupted: bool


class CronLogList(BaseModel):
    logs: list[CronLog]
    total: int
    empty: int
    limit: int
    offset: int


@router.get("/api/cron/jobs", responses={200: {"model": CronJobList}})
async def list_cron_jobs():
    """List all registered cron/source jobs with schedule and next run."""
    from nerve.gateway.server import _cron_service

    if not _cron_service:
        return {"jobs": []}

    jobs = await _cron_service.list_jobs()
    return {"jobs": jobs}


@router.get("/api/cron/schedule", responses={200: {"model": CronSchedule}})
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


@router.post("/api/cron/jobs/{job_id}/trigger", responses={200: {"model": CronTriggered}})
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


class CronJobEnabledRequest(BaseModel):
    enabled: bool


@router.put("/api/cron/jobs/{job_id}/enabled", responses={200: {"model": CronJobEnabled}})
async def set_cron_job_enabled(
    job_id: str, req: CronJobEnabledRequest, actor: Actor = Depends(require_auth),
):
    """Switch a cron job on or off: write ``enabled`` into its YAML file and
    reload. A person's action: a system or MCP token gets 403."""
    from nerve.config import ConfigError
    from nerve.cron.service import CronToggleRefused
    from nerve.gateway.server import _cron_service

    if not actor.is_human:
        raise HTTPException(status_code=403, detail="A person switches cron jobs, not a token.")
    if not _cron_service:
        raise HTTPException(status_code=503, detail="Cron service not available")

    try:
        await _cron_service.set_job_enabled(job_id, req.enabled)
    except CronToggleRefused as e:
        raise HTTPException(status_code=409, detail=str(e)) from e
    except ConfigError as e:  # before ValueError, its base class
        raise HTTPException(status_code=400, detail=str(e)) from e
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
    except OSError as e:
        raise HTTPException(status_code=500, detail="The cron file could not be written.") from e
    return {"job_id": job_id, "enabled": req.enabled}


@router.post("/api/cron/jobs/{job_id}/rotate", responses={200: {"model": CronRotated}})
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


@router.get("/api/cron/jobs/{job_id}/chats", responses={200: {"model": CronChatList}})
async def get_cron_chats(job_id: str, limit: int = 5):
    """The chats of a job, newest first: one for each session that its runs
    ran in, with the latest run in it and the number of runs
    (see ``CronStore.get_cron_chats``). ``going`` tells whether that run is
    in progress, ``interrupted`` whether it was left without a result."""
    deps = get_deps()
    before = _in_progress()
    chats = await deps.db.get_cron_chats(job_id, limit=max(1, min(limit, 50)))
    return {"job_id": job_id, "chats": _mark_runs(chats, before)}


@router.get("/api/cron/logs", responses={200: {"model": CronLogList}})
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

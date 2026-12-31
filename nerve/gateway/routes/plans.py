"""Plan routes."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from nerve.agent.interactive import get_awaiting_ids
from nerve.agent.plan_service import (
    PlanNotFound,
    PlanNotPending,
    TaskNotFound,
    approve_plan,
    decline_plan,
    request_plan_revision,
)
from nerve.agent.session_options import SessionOptionsError
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.identity import Actor, attribution_for

logger = logging.getLogger(__name__)

router = APIRouter()


class PlanUpdateRequest(BaseModel):
    status: str = ""        # decline
    feedback: str = ""


class PlanReviseRequest(BaseModel):
    feedback: str


class PlanApproveRequest(BaseModel):
    backend: str | None = None
    model: str | None = None


# The answers. The routes name them with ``responses``, as in tasks.py.


class PlanVersion(BaseModel):
    """The row of a plan. The list of one task has no titles."""

    id: str
    task_id: str
    session_id: str | None
    impl_session_id: str | None
    status: Literal[
        "pending", "implementing", "done", "failed", "declined", "superseded", "closed", "approved",
    ]
    plan_type: str = Field(
        description="generic, skill-create or skill-update. An agent can write another text",
    )
    version: int
    parent_plan_id: str | None
    summary: str | None
    content: str
    feedback: str | None
    change_note: str | None
    model: str | None
    created_at: str
    created_by_actor_id: str | None
    caused_by_actor_id: str | None
    reviewed_at: str | None
    reviewed_by_actor_id: str | None
    reviewed_caused_by_actor_id: str | None


class Plan(PlanVersion):
    task_title: str | None


class PlanSession(BaseModel):
    id: str
    title: str | None
    updated_at: str
    is_running: bool
    awaiting_input: bool
    parked: bool


class PlanDetail(Plan):
    impl_session: PlanSession | None


class PlanList(BaseModel):
    plans: list[Plan]


class PlanVersionList(BaseModel):
    plans: list[PlanVersion]


class PlanUpdated(BaseModel):
    plan_id: str
    updated: bool


class PlanRevisionRequested(BaseModel):
    plan_id: str
    task_id: str
    session_id: str
    status: Literal["revision_requested"]


class PlanApproved(BaseModel):
    plan_id: str
    impl_session_id: str


@router.get("/api/plans", responses={200: {"model": PlanList}})
async def list_plans(status: str = "", task_id: str = "", actor: Actor = Depends(require_auth)):
    deps = get_deps()
    plans = await deps.db.list_plans(
        status=status or None,
        task_id=task_id or None,
    )
    return {"plans": plans}


@router.get("/api/plans/{plan_id}", responses={200: {"model": PlanDetail}})
async def get_plan(plan_id: str, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    plan = await deps.db.get_plan(plan_id)
    if not plan:
        raise HTTPException(status_code=404, detail="Plan not found")
    plan["impl_session"] = await _impl_session(deps, plan.get("impl_session_id"))
    return plan


async def _impl_session(deps, session_id: str | None) -> dict | None:
    """The implementation session's title and live state, for the plan page.

    ``None`` when the plan has no implementation session or its row is gone.
    ``parked``: no turn runs, but a wake-up is scheduled or background work
    still runs, as for the parked dot in the session list.
    """
    if not session_id:
        return None
    session = await deps.db.get_session(session_id)
    if not session:
        return None
    engine = deps.engine
    return {
        "id": session_id,
        "title": session.get("title"),
        "updated_at": session.get("updated_at"),
        "is_running": engine.is_session_running(session_id),
        "awaiting_input": session_id in get_awaiting_ids(),
        "parked": bool(await engine.pending_wakeup(session_id))
        or engine.has_live_background_tasks(session_id),
    }


@router.patch("/api/plans/{plan_id}", responses={200: {"model": PlanUpdated}})
async def update_plan(plan_id: str, req: PlanUpdateRequest, actor: Actor = Depends(require_auth)):
    deps = get_deps()

    # Decline is the only status transition the UI drives through PATCH.
    # Delegate to the shared service so the WebUI, MCP tool, and Telegram
    # all mark the plan declined and close the task identically.
    if req.status == "declined":
        try:
            await decline_plan(
                db=deps.db, engine=deps.engine,
                plan_id=plan_id, feedback=req.feedback,
                actor=actor, cause=actor, caller_session_id="web",
            )
        except PlanNotFound:
            raise HTTPException(status_code=404, detail="Plan not found")
        except TaskNotFound:
            raise HTTPException(status_code=404, detail="Task not found")
        except PlanNotPending as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return {"plan_id": plan_id, "updated": True}

    # Generic field update (e.g. feedback-only, or a non-decline status).
    plan = await deps.db.get_plan(plan_id)
    if not plan:
        raise HTTPException(status_code=404, detail="Plan not found")

    fields = {}
    if req.status:
        fields["status"] = req.status
        fields["reviewed_at"] = datetime.now(timezone.utc).isoformat()
    if req.feedback:
        fields["feedback"] = req.feedback

    if fields:
        # A status or feedback change is this person's review decision. It
        # applies only while the plan still has the status read above, so a
        # decision made in the meantime is not overwritten.
        if not await deps.db.compare_and_update_plan(
            plan_id, expect_status=plan["status"],
            attribution=attribution_for(actor), **fields,
        ):
            raise HTTPException(
                status_code=409,
                detail=f"Plan is no longer '{plan['status']}'; another decision was made first",
            )

    return {"plan_id": plan_id, "updated": True}


@router.post("/api/plans/{plan_id}/revise", responses={200: {"model": PlanRevisionRequested}})
async def revise_plan(plan_id: str, req: PlanReviseRequest, actor: Actor = Depends(require_auth)):
    """Send revision feedback to the persistent planner session.

    Thin wrapper around ``request_plan_revision`` — the shared helper
    handles validation, persistence, and dispatch. Errors are mapped to
    HTTP status codes so the UI can surface meaningful messages instead
    of silently dropping non-pending revision attempts.
    """
    if not req.feedback.strip():
        raise HTTPException(status_code=400, detail="Feedback is required")

    deps = get_deps()
    try:
        result = await request_plan_revision(
            db=deps.db,
            engine=deps.engine,
            plan_id=plan_id,
            feedback=req.feedback,
            actor=actor,
            cause=actor,
        )
    except PlanNotFound:
        raise HTTPException(status_code=404, detail="Plan not found")
    except TaskNotFound:
        raise HTTPException(status_code=404, detail="Task not found")
    except PlanNotPending as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return result


@router.post("/api/plans/{plan_id}/approve", responses={200: {"model": PlanApproved}})
async def approve_plan_route(
    plan_id: str,
    req: PlanApproveRequest | None = None,
    actor: Actor = Depends(require_auth),
):
    """Approve a plan and spawn an implementation session.

    Thin wrapper around the shared ``approve_plan`` service so the WebUI,
    MCP tool, and Telegram all spawn identically-briefed implementation
    sessions. Helper exceptions map to HTTP status codes.
    """
    deps = get_deps()
    try:
        result = await approve_plan(
            db=deps.db, engine=deps.engine, plan_id=plan_id,
            backend=req.backend if req else None, model=req.model if req else None,
            # The session exists because this person approved the plan.
            actor=actor, cause=actor, caller_session_id="web",
        )
    except SessionOptionsError as exc:
        raise HTTPException(status_code=exc.status, detail=str(exc)) from exc
    except PlanNotFound:
        raise HTTPException(status_code=404, detail="Plan not found")
    except TaskNotFound:
        raise HTTPException(status_code=404, detail="Task not found")
    except PlanNotPending as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return {
        "plan_id": result["plan_id"],
        "impl_session_id": result["impl_session_id"],
    }


@router.get("/api/tasks/{task_id}/plans", responses={200: {"model": PlanVersionList}})
async def get_task_plans(task_id: str, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    plans = await deps.db.get_plans_for_task(task_id)
    return {"plans": plans}

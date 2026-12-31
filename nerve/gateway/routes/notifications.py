"""Notification routes."""

from __future__ import annotations

import logging
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.identity import Actor, attribution_for

logger = logging.getLogger(__name__)

router = APIRouter(dependencies=[Depends(require_auth)])

# The notification types that wait for an answer from the person.
_ANSWER_TYPES = ("question", "approval")


class NotificationAnswerRequest(BaseModel):
    answer: str


class SilenceCreateRequest(BaseModel):
    pattern: str
    reason: str = ""
    ttl_hours: float = 0


# The answers. The routes name them with ``responses``, as in tasks.py.


class Notification(BaseModel):
    id: str
    session_id: str
    session_title: str | None
    type: Literal["notify", "question", "approval"]
    title: str
    body: str
    priority: str = Field(description="low, normal, high or urgent. An agent can write another text")
    status: Literal["pending", "answered", "dismissed", "expired", "silenced"]
    options: str | None = Field(description="JSON text of a list of strings")
    answer: str | None
    answered_by: str | None
    answered_at: str | None
    answered_by_actor_id: str | None
    dismissed_by_actor_id: str | None
    channels_delivered: str | None = Field(description="JSON text of a list of strings")
    telegram_message_id: str | None
    telegram_chat_id: str | None
    created_at: str
    expires_at: str | None
    redeliver_at: str | None
    redelivery_count: int
    target_kind: str | None
    target_id: str | None
    metadata: str = Field(description="JSON text of an object")


class NotificationList(BaseModel):
    notifications: list[Notification]
    pending_count: int
    pending_answer_count: int


class NotificationAnswered(BaseModel):
    notification_id: str
    answered: bool


class NotificationDismissed(BaseModel):
    notification_id: str
    dismissed: bool


class NotificationDismissedCount(BaseModel):
    dismissed: int


@router.get("/api/notifications", responses={200: {"model": NotificationList}})
async def list_notifications(
    status: str = "",
    type: str = "",
    session_id: str = "",
    limit: int = 50,
):
    deps = get_deps()
    notifications = await deps.db.list_notifications(
        status=status or None,
        type=type or None,
        session_id=session_id or None,
        limit=min(limit, 200),
        channel="web",
    )
    pending_count = await deps.db.count_pending_notifications(channel="web")
    # The counts ignore the filters and the limit: the list can leave out a
    # pending row, for example of a cron session, which the session list
    # also leaves out.
    pending_answer_count = await deps.db.count_pending_notifications(
        channel="web", types=_ANSWER_TYPES,
    )
    return {
        "notifications": notifications,
        "pending_count": pending_count,
        "pending_answer_count": pending_answer_count,
    }


# --------------------------------------------------------------------- #
#  Silences (deterministic suppression rules)                            #
#                                                                        #
#  Declared BEFORE the ``/{notification_id}`` route so the literal       #
#  ``/silences`` path is not captured as a notification id.              #
# --------------------------------------------------------------------- #


@router.get("/api/notifications/silences")
async def list_silences(
    include_disabled: bool = False,
):
    deps = get_deps()
    silences = await deps.db.list_silences(include_disabled=include_disabled)
    return {"silences": silences}


@router.post("/api/notifications/silences")
async def create_silence(
    req: SilenceCreateRequest,
    actor: Actor = Depends(require_auth),
):
    pattern = (req.pattern or "").strip()
    if not pattern:
        raise HTTPException(status_code=400, detail="pattern is required")
    try:
        re.compile(pattern, re.IGNORECASE)
    except re.error as exc:
        raise HTTPException(status_code=400, detail=f"invalid regex: {exc}")

    expires_at = None
    if req.ttl_hours and req.ttl_hours > 0:
        expires_at = (
            datetime.now(timezone.utc) + timedelta(hours=req.ttl_hours)
        ).isoformat()

    deps = get_deps()
    silence_id = f"sil-{uuid.uuid4().hex[:8]}"
    row = await deps.db.create_silence(
        silence_id=silence_id,
        pattern=pattern,
        reason=(req.reason or "").strip(),
        created_by="web",
        expires_at=expires_at,
        attribution=attribution_for(actor),
    )
    if deps.notification_service:
        deps.notification_service.invalidate_silence_cache()
    return row


@router.delete("/api/notifications/silences/{silence_id}")
async def delete_silence(silence_id: str, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    ok = await deps.db.delete_silence(silence_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Silence not found")
    # The row is deleted, so no column can hold who removed it.
    logger.info("Silence %s removed by actor %s", silence_id, actor.actor_id)
    if deps.notification_service:
        deps.notification_service.invalidate_silence_cache()
    return {"silence_id": silence_id, "deleted": True}


@router.get("/api/notifications/{notification_id}", responses={200: {"model": Notification}})
async def get_notification(notification_id: str):
    deps = get_deps()
    notif = await deps.db.get_notification(notification_id)
    if not notif:
        raise HTTPException(status_code=404, detail="Notification not found")
    return notif


@router.post("/api/notifications/{notification_id}/answer", responses={
    200: {"model": NotificationAnswered},
})
async def answer_notification(
    notification_id: str,
    req: NotificationAnswerRequest,
    actor: Actor = Depends(require_auth),
):
    deps = get_deps()
    if not deps.notification_service:
        raise HTTPException(status_code=503, detail="Notification service not available")
    success = await deps.notification_service.handle_answer(
        notification_id=notification_id,
        answer=req.answer,
        answered_by="web",
        answerer=actor,
    )
    if not success:
        raise HTTPException(status_code=409, detail="Notification already answered or not found")
    return {"notification_id": notification_id, "answered": True}


@router.post("/api/notifications/{notification_id}/dismiss", responses={
    200: {"model": NotificationDismissed},
})
async def dismiss_notification(
    notification_id: str,
    actor: Actor = Depends(require_auth),
):
    deps = get_deps()
    if not deps.notification_service:
        raise HTTPException(status_code=503, detail="Notification service not available")
    success = await deps.notification_service.handle_dismiss(
        notification_id, actor=actor,
    )
    if not success:
        raise HTTPException(status_code=409, detail="Notification not pending")
    return {"notification_id": notification_id, "dismissed": True}


@router.post("/api/notifications/dismiss-all", responses={
    200: {"model": NotificationDismissedCount},
})
async def dismiss_all_notifications(actor: Actor = Depends(require_auth)):
    deps = get_deps()
    count = await deps.db.dismiss_all_notifications(
        attribution=attribution_for(actor),
    )
    return {"dismissed": count}

"""Whether the panel offers its tour to the person who asks.

The panel shows the offer to a person who has neither started nor skipped the
tour on this agent. Both routes are about the caller only.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends

from nerve.gateway.auth import refuse_non_person, require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.identity import Actor

router = APIRouter()


async def _require_person(actor: Actor = Depends(require_auth)) -> Actor:
    refuse_non_person(actor, "The tour is for a person, not for a system or MCP token.")
    return actor


@router.get("/api/tour")
async def get_tour(actor: Actor = Depends(_require_person)):
    return {"seen": await get_deps().db.has_seen_tour(actor.actor_id)}


@router.post("/api/tour/seen")
async def mark_tour_seen(actor: Actor = Depends(_require_person)):
    await get_deps().db.mark_tour_seen(actor.actor_id)
    return {"seen": True}

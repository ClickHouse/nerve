"""Bulk lookup for the actor ids stored in attribution columns.

The attribution columns are listed in :mod:`nerve.db.actor_columns`. The
endpoint returns every ``actor_refs`` row, so it covers each ID that one of
those columns holds.

The response is built field by field from ``actor_refs`` plus the login name of
the account behind a human actor, so credential and access state cannot leak
into attribution display.
"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from nerve import identity
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps

router = APIRouter()


# The answer. The route names it with ``responses``, as in tasks.py.


class Actor(BaseModel):
    id: str
    kind: Literal["human", "system", "agent"]
    display_name: str | None
    username: str | None


class ActorList(BaseModel):
    actors: list[Actor]


def actor_out(row: dict) -> dict:
    """The public shape of an actor: an id, what kind it is, and its names.

    ``username`` is the login name of the account behind a human actor, so a
    label can fall back to it when no display name is set. It is ``None`` for
    the system principal and for an account that has not been given one.
    """
    return {
        "id": row["id"],
        "kind": row["kind"],
        "display_name": row["display_name"],
        "username": row.get("username"),
    }


@router.get("/api/actors", responses={200: {"model": ActorList}})
async def list_actors(actor: identity.Actor = Depends(require_auth)):
    """Every actor this instance knows, for resolving a list of rows at once.

    Returns one row per person plus the system principal, allowing a client to
    resolve all names in a session list with one request.
    """
    deps = get_deps()
    rows = await deps.db.list_actor_refs()
    return {"actors": [actor_out(row) for row in rows]}

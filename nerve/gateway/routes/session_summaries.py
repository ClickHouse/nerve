"""The written summary of a chat, for the experimental chat page.

``GET /api/sessions/{session_id}/summary`` gives what
``nerve/agent/session_summaries.py`` wrote, and ``POST`` on the same path
starts a run for all that the chat has now.

A read also starts a check of the open waiting points that name pull
requests or plans (:func:`check_settled`): the answer does not wait for it,
and a point that it finds settled gives the event ``session_summary_updated``.

A position in these answers names a place in the stored chat:
``"<message id>"``, or ``"<message id>:<block index>"`` with the index into
the stored ``blocks`` of an assistant message.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from nerve.agent.session_summaries import position, unavailable_reason
from nerve.agent.summary_answer import MAX_WAITS
from nerve.config import get_config
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import RouteDeps, get_deps
from nerve.identity import Actor

logger = logging.getLogger(__name__)

router = APIRouter()

OFF_TEXT = "Summaries are off. Settings > Experimental turns them on."
PARTIAL_TEXT = "The summary covers only the first part of the chat. The next turn goes on from there."


class SummaryLink(BaseModel):
    url: str
    label: str


class SummaryAdvice(BaseModel):
    """What the person can answer: the text of a button, and the message that
    goes to the chat."""

    label: str
    reply: str


class SummarySettled(BaseModel):
    how: Literal["merged", "closed", "approved", "declined"]
    at: str | None


class SummaryWait(BaseModel):
    """One point that waits for the person. ``undoable`` is false when the
    advice merges, publishes, sends, deletes or costs money, or when the
    model was not sure."""

    id: str
    text: str
    ref: str | None
    context: str
    if_waiting: str
    advice: SummaryAdvice | None
    undoable: bool
    links: list[SummaryLink]
    settled: SummarySettled | None


class SummaryPart(BaseModel):
    id: str
    from_: str = Field(alias="from")
    to: str
    at: str
    title: str
    summary: str
    links: list[SummaryLink]


class SummaryNote(BaseModel):
    id: str
    kind: Literal["assumption", "chose", "unchecked", "open", "wrong", "decided", "changed"]
    text: str
    ref: str
    checked: bool


class SessionSummary(BaseModel):
    """``parts`` are in the order of the chat and cover it up to ``through``
    without a gap. ``notes`` have the most important one first."""

    state: Literal["none", "writing", "ready", "failed"]
    available: bool
    reason: str | None
    through: str | None
    updated_at: str | None
    work: str = ""
    now: str = ""
    waits: list[SummaryWait] = []
    parts: list[SummaryPart] = []
    notes: list[SummaryNote] = []


def summary_answer(row: dict | None, *, writing: bool, unavailable: str | None) -> SessionSummary:
    """The answer for a row of ``session_summaries``. A summary that covers
    only a first piece of the chat has no ``now`` and no ``waits``: they are
    of the middle of the chat."""
    summary = (row and row["summary"]) or {}
    if row and row["partial"]:
        summary = {**summary, "now": "", "waits": []}
    error = row["error"] if row else None
    if row and row["partial"]:
        error = f"{error} {PARTIAL_TEXT}" if error else PARTIAL_TEXT
    if writing:
        state = "writing"
    elif error:
        state = "failed"
    else:
        state = "ready" if summary else "none"
    return SessionSummary.model_validate({
        **summary,
        "state": state,
        "available": unavailable is None,
        "reason": unavailable or (None if writing else error),
        "through": position(row["through_message_id"], row["through_block"]) if summary else None,
        "updated_at": row["updated_at"] if row else None,
    })


#: The states (:meth:`SessionSummaries.state`) that settle a point that waits
#: for a pull request or a plan.
_SETTLED = {
    "merged": "merged", "closed": "closed", "approved": "approved", "done": "approved", "declined": "declined",
}
#: The time for one call of check_settled. The chats that are left come with
#: the next one.
CHECK_SECONDS = 120.0
#: The addresses that one check of a chat reads: one for each of its points.
MAX_ADDRESSES = MAX_WAITS

# The chats whose points are looked at now, and when each was looked at last
# (monotonic).
_checking: set[str] = set()
_checked: dict[str, float] = {}


def check_settled(deps: RouteDeps, rows: list[dict], *, at_most_every: float = 0.0) -> None:
    """Look whether open waiting points of summaries (rows of
    ``session_summaries``) are settled: all links of the point are pull
    requests that are merged or closed, or plans that are decided.

    Returns at once. One task looks at the chats one after the other and
    reads one pull request at a time, from the cache of the pull request
    cards, so that the cards do not wait for a long list: at most
    ``MAX_ADDRESSES`` for each chat, for at most ``CHECK_SECONDS``. What it finds goes
    into the store, with the event ``session_summary_updated`` for the chat.
    A chat that was looked at less than ``at_most_every`` seconds ago is left
    out."""
    if not get_config().ui.experimental:
        return
    now = time.monotonic()
    due = [
        row for row in rows
        if row["open_waits"] and row["session_id"] not in _checking
        and now - _checked.get(row["session_id"], float("-inf")) >= at_most_every
    ]
    if not due:
        return
    _checking.update(row["session_id"] for row in due)
    deps.engine.summaries.keep(_check(deps, due))


async def _check(deps: RouteDeps, rows: list[dict]) -> None:
    try:
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(CHECK_SECONDS):
                for row in rows:
                    if not get_config().ui.experimental:
                        return
                    _checked[row["session_id"]] = time.monotonic()
                    await _check_chat(deps, row["session_id"], row["summary"]["waits"])
    finally:
        _checking.difference_update(row["session_id"] for row in rows)


async def _check_chat(deps: RouteDeps, session_id: str, waits: list[dict]) -> None:
    try:
        settled = await _settled_waits(deps, waits)
        links = {wait["id"]: wait["links"] for wait in waits}
        if settled and await deps.db.settle_summary_waits(session_id, settled, links=links):
            await deps.engine.summaries.announce(session_id)
    except Exception as exc:  # noqa: BLE001 - the next read looks again
        logger.debug("The check of the waiting points of %s failed: %s", session_id, type(exc).__name__)


async def _settled_waits(deps: RouteDeps, waits: list[dict]) -> dict[str, dict]:
    settled = {}
    found: dict[str, str | None] = {}
    for wait in waits:
        if wait["settled"] or not wait["links"]:
            continue
        states = set()
        for url in (link["url"] for link in wait["links"]):
            if url not in found:
                if not get_config().ui.experimental:
                    return {}
                state = await deps.engine.summaries.state(url) if len(found) < MAX_ADDRESSES else None
                found[url] = _SETTLED.get(state)
            states.add(found[url])
            if None in states:
                break
        else:
            # Of several links, the one that the person has to know most.
            how = next(how for how in ("declined", "closed", "approved", "merged") if how in states)
            settled[wait["id"]] = {"how": how, "at": None}
    return settled


@router.get("/api/sessions/{session_id}/summary", response_model=SessionSummary)
async def get_session_summary(session_id: str, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    if not await deps.db.get_session(session_id):
        raise HTTPException(status_code=404, detail="Session not found")
    row = await deps.db.get_session_summary(session_id)
    if row:
        check_settled(deps, [row])
    return summary_answer(
        row, writing=deps.engine.summaries.writing(session_id), unavailable=unavailable_reason(get_config()),
    )


@router.post("/api/sessions/{session_id}/summary", response_model=SessionSummary, status_code=202)
async def write_session_summary(session_id: str, actor: Actor = Depends(require_auth)):
    """Start a run for all that the chat has now, or let the run that goes on
    cover it."""
    deps = get_deps()
    if not await deps.db.get_session(session_id):
        raise HTTPException(status_code=404, detail="Session not found")
    config = get_config()
    if not config.ui.experimental:
        raise HTTPException(status_code=409, detail=OFF_TEXT)
    if reason := unavailable_reason(config):
        raise HTTPException(status_code=409, detail=reason)
    deps.engine.summaries.write(session_id, actor.actor_id if actor.is_human else None)
    return summary_answer(await deps.db.get_session_summary(session_id), writing=True, unavailable=None)

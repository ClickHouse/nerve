"""Side questions: a question about a chat, answered outside of it (see
``docs/api.md``).

Errors are ``{"detail": {"code": ..., "message": ...}}``, so clients branch
on ``code``.
"""

from __future__ import annotations

import asyncio
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field, StringConstraints

from nerve.agent.engine import NotAcceptingTurnsError, SideQuestionError
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.gateway.routes.session_answers import (
    SessionNotFound,
    SideQuestionAnswer,
    SideQuestionRefusal,
)
from nerve.gateway.routes.tasks import Refused, RefusedOrText
from nerve.identity import Actor

router = APIRouter()

_MAX_QUESTION_CHARS = 8_000
_MAX_ANSWER_CHARS = 40_000
_MAX_HISTORY = 10

_Question = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=_MAX_QUESTION_CHARS),
]


class SideExchange(BaseModel):
    question: _Question
    answer: Annotated[str, StringConstraints(max_length=_MAX_ANSWER_CHARS)]


class SideQuestionRequest(BaseModel):
    question: _Question
    history: list[SideExchange] = Field(default_factory=list, max_length=_MAX_HISTORY)


def _error(status: int, code: str, message: str) -> HTTPException:
    return HTTPException(status_code=status, detail={"code": code, "message": message})


async def _gone(request: Request) -> None:
    """Return when the client has closed the request. Its body is read by
    now, so the close is the next message. ``is_disconnected`` does not see
    it behind an HTTP middleware."""
    while (await request.receive())["type"] != "http.disconnect":
        pass


@router.post("/api/sessions/{session_id}/side-question", responses={
    200: {"model": SideQuestionAnswer},
    404: {"model": Refused[SessionNotFound]},
    409: {"model": Refused[SideQuestionRefusal]},
    502: {"model": Refused[SideQuestionRefusal]},
    503: {"model": RefusedOrText[SideQuestionRefusal]},
})
async def side_question(
    session_id: str, req: SideQuestionRequest, request: Request,
    actor: Actor = Depends(require_auth),
):
    """Answer a question about the conversation without changing it. A client
    that closes the request ends the question."""
    deps = get_deps()
    if not await deps.db.get_session(session_id):
        raise _error(404, "session_not_found", f"Session {session_id} not found")
    ask = asyncio.create_task(deps.engine.ask_side_question(
        session_id, req.question, [(h.question, h.answer) for h in req.history],
    ))
    gone = asyncio.create_task(_gone(request))
    try:
        await asyncio.wait({ask, gone}, return_when=asyncio.FIRST_COMPLETED)
        if not ask.done():
            raise _error(499, "cancelled", "The question was cancelled.")
        return {"answer": ask.result()}
    except SideQuestionError as e:
        raise _error(502 if e.code == "failed" else 409, e.code, str(e)) from e
    except NotAcceptingTurnsError as e:
        raise _error(503, "not_accepting_turns", str(e)) from e
    finally:
        for task in (ask, gone):
            task.cancel()
        await asyncio.gather(ask, gone, return_exceptions=True)

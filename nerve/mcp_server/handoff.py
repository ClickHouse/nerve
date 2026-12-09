"""The hand-off tools of a person's MCP client: ``agent_send`` and ``agent_session``.

A person who calls the MCP endpoint in external mode (see
:mod:`nerve.mcp_server.person`) gives the agent work with ``agent_send`` and
reads how it goes with ``agent_session``:

* ``agent_send(message, session_id?)`` sends a message as the person, through
  the code path of the person's own chat message (``POST /api/chat``): the
  session's run lock and queue, its budgets, model and rules. Without
  ``session_id`` it starts a new session that belongs to the person. With it,
  only a session of the person that ``agent_send`` started. It does not wait
  for the turn.
* ``agent_session(session_id, wait_seconds)`` waits at most
  :data:`WAIT_MAX_SECONDS` for the turn to end, and returns its status, the
  agent's last answer (at most :data:`ANSWER_MAX_CHARS` characters), the open
  question, and the error of a failed turn.

A session that ``agent_send`` started has the origin detail
``tool = agent_send`` (:data:`~nerve.session_origin.DETAIL_TOOL`), which Nerve
writes once, when it creates the session. The tools accept only such a
session that the person created. The session is a session of the web chat
(source ``web``): it shows in the session list, and the person can continue it
there.

The tools are not in the default registry, so the agent's own sessions do not
get them (the in-process tools of a Claude session, a Codex session on the
loopback listener), and the system prompt does not name them. The MCP endpoint
offers them only to a request whose limit names them (``limited`` of
:func:`~nerve.mcp_server.server.build_mcp_server`): a person's request, in
external mode. A token client and local mode do not get them.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from nerve.agent import interactive
from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.identity import Actor, attribution_for
from nerve.session_origin import (
    DETAIL_CLIENT,
    DETAIL_TOOL,
    TRIGGER_EXTERNAL,
    Origin,
    session_origin,
)

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine, TurnOutcome

logger = logging.getLogger(__name__)

AGENT_SEND = "agent_send"
AGENT_SESSION = "agent_session"

# The bounds of an agent_session answer.
ANSWER_MAX_CHARS = 20_000
QUESTION_MAX_CHARS = 4_000
ERROR_MAX_CHARS = 2_000
WAIT_MAX_SECONDS = 60
_POLL_SECONDS = 0.25

# The label of a message of agent_send in the session's queue, and the
# transport that answers a question with it.
MCP_LABEL = "mcp"

# The client name in a session's origin is at most this long.
_CLIENT_MAX_CHARS = 64

# The deny message of an interaction (a form, a question of the runtime, a
# plan or an approval) that waits when agent_send gets a message for the
# session. The message itself then runs as the next turn.
ANSWERED_WITH_MESSAGE = "The person sent a message instead of an answer"

NOT_FOUND = "No session {session_id!r} that agent_send started for you"
ONLY_FOR_A_PERSON = "This tool is only for a person's MCP client"

# Attempts to find a free ID for a new session.
_NEW_ID_ATTEMPTS = 5

# The latest turn that agent_send started, by session, for the most recent
# sessions. Only in memory: after a restart, agent_session reads the state
# that the database has.
_MAX_REMEMBERED = 1_000


@dataclass
class _Sent:
    task: asyncio.Task | None = None
    # How the turn ended; None while it runs.
    outcome: "TurnOutcome | None" = None
    # The newest message of the session when the turn ended. A newer message
    # is a later turn, which makes the outcome old.
    last_message_id: int | None = None


_sent: OrderedDict[str, _Sent] = OrderedDict()

# The turns of agent_send that have not ended. The loop keeps only weak
# references to tasks, and a later message to the session replaces its entry
# in _sent while the earlier turn still runs or waits.
_runs: set[asyncio.Task] = set()


def _person(ctx: ToolContext) -> Actor | None:
    actor = ctx.actor
    return actor if actor is not None and actor.is_human else None


def _json(payload: dict[str, Any], *, is_error: bool = False) -> ToolResult:
    return ToolResult.text(
        json.dumps(payload, ensure_ascii=False), is_error=is_error, structured=payload,
    )


def _cut(text: str, limit: int) -> tuple[str, bool]:
    return (text, False) if len(text) <= limit else (text[:limit], True)


async def handoff_session(db: Any, person: Actor, session_id: str) -> dict | None:
    """The row of ``session_id`` when ``person`` created it with agent_send."""
    row = await db.get_session(session_id)
    if row is None or row.get("created_by_actor_id") != person.actor_id:
        return None
    if session_origin(row).detail.get(DETAIL_TOOL) != AGENT_SEND:
        return None
    return row


async def _new_session(engine: "AgentEngine", person: Actor, client: str) -> str | None:
    """Create a session of the web chat for ``person``, as ``POST /api/chat``
    does for a new ID, with the origin of agent_send."""
    origin = Origin(TRIGGER_EXTERNAL, {DETAIL_CLIENT: client, DETAIL_TOOL: AGENT_SEND})
    for _ in range(_NEW_ID_ATTEMPTS):
        session_id = str(uuid.uuid4())[:8]
        # The ID of a deleted session is not used again.
        if await engine.db.closed_session_reason(session_id) is not None:
            continue
        if await engine.db.get_session(session_id) is not None:
            continue
        await engine.sessions.get_or_create(
            session_id, source="web", actor=person, origin=origin,
        )
        if await handoff_session(engine.db, person, session_id) is not None:
            return session_id
    return None


async def _last_message_id(db: Any, session_id: str) -> int | None:
    rows = await db.get_messages(session_id, limit=1)
    return rows[-1]["id"] if rows else None


async def _run(engine: "AgentEngine", sent: _Sent, session_id: str,
               message: str, person: Actor) -> None:
    """The person's message as a turn of the web chat, and how it ended."""
    from nerve.agent.engine import TurnOutcome

    try:
        with engine.watch_turns(session_id) as turn:
            await engine.run(
                session_id=session_id,
                user_message=message,
                source="web",
                channel="web",
                actor=person,
                origin=MCP_LABEL,
            )
        sent.outcome = turn.outcome or TurnOutcome()
    except asyncio.CancelledError:
        sent.outcome = TurnOutcome("interrupted", "stopped")
        raise
    except Exception as e:  # noqa: BLE001 - kept for agent_session
        logger.info("agent_send turn in %s did not run: %s", session_id, e)
        sent.outcome = TurnOutcome("failed", str(e))
    finally:
        try:
            sent.last_message_id = await _last_message_id(engine.db, session_id)
        except Exception:  # noqa: BLE001 - the state is best effort
            logger.debug("agent_send: no last message for %s", session_id)


def _start(engine: "AgentEngine", session_id: str, message: str, person: Actor) -> None:
    sent = _Sent()
    sent.task = asyncio.create_task(
        _run(engine, sent, session_id, message, person),
        name=f"agent_send:{session_id}",
    )
    _runs.add(sent.task)
    sent.task.add_done_callback(_runs.discard)
    _sent[session_id] = sent
    _sent.move_to_end(session_id)
    while len(_sent) > _MAX_REMEMBERED:
        oldest = next(iter(_sent))
        task = _sent[oldest].task
        if task is not None and not task.done():
            break
        _sent.pop(oldest)


async def _pending_question(db: Any, session_id: str) -> dict | None:
    rows = await db.list_notifications(
        status="pending", type="question", session_id=session_id, limit=1,
    )
    return rows[0] if rows else None


async def _answer_open_question(
    ctx: ToolContext, person: Actor, session_id: str, message: str,
) -> bool:
    """Give ``message`` to what waits for the person in the session.

    An interaction that pauses the turn (a form, a question of the runtime,
    a plan, an approval) is closed with :data:`ANSWERED_WITH_MESSAGE`, as the
    web chat closes it with a message, and the message then runs as the next
    turn (returns ``False``). An open ``ask_user`` question takes the message
    as its answer through the notification service, which runs the turn that
    gives the answer to the session, as for an answer in the web UI (returns
    ``True``).
    """
    hub = interactive.get_handler(session_id)
    waiting = hub.pending() if hub is not None else []
    for pending in waiting:
        hub.deny(pending.interaction_id, ANSWERED_WITH_MESSAGE)
    if waiting or ctx.notification_service is None:
        return False
    question = await _pending_question(ctx.db, session_id)
    if question is None:
        return False
    return await ctx.notification_service.handle_answer(
        question["id"], message, answered_by=MCP_LABEL, answerer=person,
    )


async def agent_send_handler(ctx: ToolContext, args: dict) -> ToolResult:
    person = _person(ctx)
    if person is None or ctx.engine is None or ctx.db is None:
        return ToolResult.text(ONLY_FOR_A_PERSON, is_error=True)
    engine = ctx.engine
    message = args["message"]
    if not message.strip():
        return ToolResult.text("The message is empty", is_error=True)
    if not engine.accepting_turns:
        from nerve.agent.engine import NotAcceptingTurnsError

        return ToolResult.text(str(NotAcceptingTurnsError()), is_error=True)

    session_id = args.get("session_id")
    if session_id:
        if await handoff_session(ctx.db, person, session_id) is None:
            return ToolResult.text(NOT_FOUND.format(session_id=session_id), is_error=True)
        # The person's own message into an archived session opens it again,
        # as in the web chat.
        await engine.reopen_archived(session_id, attribution=attribution_for(person))
        try:
            if await _answer_open_question(ctx, person, session_id, message):
                return _json({"session_id": session_id, "status": "running"})
        except Exception as e:  # noqa: BLE001 - a drain refuses the answer
            return ToolResult.text(f"The answer was not taken: {e}", is_error=True)
    else:
        client = str(ctx.runtime_metadata.get("runtime") or "external")[:_CLIENT_MAX_CHARS]
        session_id = await _new_session(engine, person, client)
        if session_id is None:
            return ToolResult.text("No session could be created", is_error=True)

    _start(engine, session_id, message, person)
    return _json({"session_id": session_id, "status": "running"})


def _interaction_question(pending: Any) -> dict:
    text, cut = _cut(
        json.dumps(pending.tool_input, ensure_ascii=False, default=str),
        QUESTION_MAX_CHARS,
    )
    return {
        "tool": pending.tool_name,
        "kind": pending.interaction_type,
        "text": text,
        "truncated": cut,
    }


def _ask_user_question(row: dict) -> dict:
    text = row.get("title") or ""
    if row.get("body"):
        text = f"{text}\n\n{row['body']}"
    text, cut = _cut(text, QUESTION_MAX_CHARS)
    try:
        options = json.loads(row.get("options") or "[]")
    except (TypeError, ValueError):
        options = []
    return {"tool": "ask_user", "kind": "question", "text": text,
            "truncated": cut, "options": options if isinstance(options, list) else []}


async def _open_question(db: Any, session_id: str) -> dict | None:
    hub = interactive.get_handler(session_id)
    waiting = hub.pending() if hub is not None else []
    if waiting:
        return _interaction_question(waiting[0])
    row = await _pending_question(db, session_id)
    return _ask_user_question(row) if row is not None else None


def _running(engine: "AgentEngine", session_id: str) -> bool:
    sent = _sent.get(session_id)
    if sent is not None and sent.task is not None and not sent.task.done():
        return True
    return engine.sessions.has_turn_work(session_id)


async def _failure(engine: "AgentEngine", row: dict, session_id: str) -> str | None:
    """The error of the session's last turn, or ``None``."""
    sent = _sent.get(session_id)
    if sent is not None and sent.outcome is not None and not sent.outcome.ok:
        newest = await _last_message_id(engine.db, session_id)
        if newest is None or sent.last_message_id is None or newest <= sent.last_message_id:
            return sent.outcome.describe()
    if row.get("status") == "error":
        for event in await engine.db.get_session_events(session_id, limit=20):
            if event.get("event_type") == "error":
                detail = event.get("details")
                if isinstance(detail, dict) and detail.get("error"):
                    return str(detail["error"])
                break
        return "The agent's runtime stopped with an error"
    return None


async def _last_answer(db: Any, session_id: str) -> str:
    for message in reversed(await db.get_messages(session_id, limit=50)):
        if message.get("role") == "assistant" and (message.get("content") or "").strip():
            return message["content"]
    return ""


async def session_state(engine: "AgentEngine", row: dict, session_id: str) -> dict:
    """The status of a session that agent_send started, for agent_session."""
    db = engine.db
    question = await _open_question(db, session_id)
    error = None
    if question is not None:
        status = "waiting_for_answer"
    elif _running(engine, session_id):
        status = "running"
    else:
        error = await _failure(engine, row, session_id)
        status = "failed" if error else "done"
    answer, cut = _cut(await _last_answer(db, session_id), ANSWER_MAX_CHARS)
    state: dict[str, Any] = {
        "session_id": session_id,
        "status": status,
        "answer": answer,
        "answer_truncated": cut,
    }
    if question is not None:
        state["question"] = question
    if error is not None:
        state["error"] = _cut(error, ERROR_MAX_CHARS)[0]
    return state


async def agent_session_handler(ctx: ToolContext, args: dict) -> ToolResult:
    person = _person(ctx)
    if person is None or ctx.engine is None or ctx.db is None:
        return ToolResult.text(ONLY_FOR_A_PERSON, is_error=True)
    engine = ctx.engine
    session_id = args["session_id"]
    row = await handoff_session(ctx.db, person, session_id)
    if row is None:
        return ToolResult.text(NOT_FOUND.format(session_id=session_id), is_error=True)

    wait = min(max(float(args.get("wait_seconds") or 0), 0.0), WAIT_MAX_SECONDS)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait
    while (
        loop.time() < deadline
        and _running(engine, session_id)
        and await _open_question(ctx.db, session_id) is None
    ):
        await asyncio.sleep(min(_POLL_SECONDS, max(deadline - loop.time(), 0.0)))
    row = await ctx.db.get_session(session_id) or row
    return _json(await session_state(engine, row, session_id))


AGENT_SEND_SCHEMA = {
    "type": "object",
    "properties": {
        "message": {
            "type": "string",
            "minLength": 1,
            "description": "The message to the agent, as you would write it in the web chat.",
        },
        "session_id": {
            "type": "string",
            "minLength": 1,
            "maxLength": 128,
            "description": (
                "A session that agent_send started for you, to continue it or to "
                "answer its open question. Leave it out to start a new session."
            ),
        },
    },
    "required": ["message"],
    "additionalProperties": False,
}

AGENT_SESSION_SCHEMA = {
    "type": "object",
    "properties": {
        "session_id": {
            "type": "string",
            "minLength": 1,
            "maxLength": 128,
            "description": "A session that agent_send started for you.",
        },
        "wait_seconds": {
            "type": "number",
            "minimum": 0,
            "maximum": WAIT_MAX_SECONDS,
            "default": 0,
            "description": (
                f"Wait at most this many seconds (0 to {WAIT_MAX_SECONDS}) for the "
                "turn to end or to ask a question."
            ),
        },
    },
    "required": ["session_id"],
    "additionalProperties": False,
}

AGENT_SEND_SPEC = ToolSpec(
    name=AGENT_SEND,
    description=(
        "Give the agent a message as yourself, as in its web chat, and do not "
        "wait for the answer. Without session_id, a new session starts; it is "
        "yours and shows in the agent's web panel, where you can continue it. "
        "With the session_id of a session that agent_send started for you, the "
        "message continues it: while a turn runs, the message waits behind it; "
        "when the agent asked a question, the message is the answer. Returns "
        "JSON with session_id and status. Then call agent_session to read the "
        "answer."
    ),
    input_schema=AGENT_SEND_SCHEMA,
    handler=agent_send_handler,
)

AGENT_SESSION_SPEC = ToolSpec(
    name=AGENT_SESSION,
    description=(
        "Read a session that agent_send started for you. Waits at most "
        f"wait_seconds (0 to {WAIT_MAX_SECONDS}) for the turn to end or to ask "
        "a question. Returns JSON: status (running, waiting_for_answer, done "
        f"or failed), answer (the agent's last answer, at most {ANSWER_MAX_CHARS:,} "
        "characters; answer_truncated says when it is cut), question (the open "
        "question, for waiting_for_answer) and error (for failed). Answer a "
        "question with agent_send and the same session_id. Call again while "
        "the status is running."
    ),
    input_schema=AGENT_SESSION_SCHEMA,
    handler=agent_session_handler,
)

HANDOFF_SPECS = (AGENT_SEND_SPEC, AGENT_SESSION_SPEC)

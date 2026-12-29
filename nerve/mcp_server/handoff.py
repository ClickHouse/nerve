"""The hand-off tools of a person's MCP client: ``agent_send`` and ``agent_session``.

A person who calls the MCP endpoint in external mode (see
:mod:`nerve.mcp_server.person`) gives the agent work with ``agent_send`` and
reads how it goes with ``agent_session``:

* ``agent_send(message, session_id?, idempotency_key?)`` sends a message as
  the person, through the code path of the person's own chat message
  (``POST /api/chat``): the session's run lock and queue, its budgets, model
  and rules. Without ``session_id`` it starts a new session that belongs to
  the person. With it, the message continues that session (see
  :func:`person_session`). It does not wait for the turn. A message with an
  ``idempotency_key`` that agent_send took already does not run again (see
  :func:`agent_send_handler`).
* ``agent_session(session_id, wait_seconds)`` waits at most
  :data:`WAIT_MAX_SECONDS` for the turn to end, and returns its status, the
  agent's last answer (at most :data:`ANSWER_MAX_CHARS` characters), the open
  question, and the error of a failed turn.

The engine records how each turn of a session ended (the session event
``turn``, see :mod:`nerve.agent.turn_records`), so ``agent_session`` reads it
also after a restart. Before agent_send gives a message (or an answer) to a
session, it writes the session event :data:`DELIVERY_EVENT`: until a turn
record of the session is newer, the turn of the message has not started.
``agent_session`` then reports ``running`` while the process that wrote the
delivery runs, and ``failed`` (:data:`NOT_STARTED`) after a restart. The
records are read and compared by event ID, never by their time.

The tools accept each session that the web chat accepts: each session that
exists, of each source and of each creator, also an archived one. A deleted
session is refused. A session that ``agent_send`` started has the origin
detail ``tool = agent_send`` (:data:`~nerve.session_origin.DETAIL_TOOL`),
which Nerve writes once, when it creates the session: a message with an
idempotency key and no ``session_id`` finds only such a session of the
person. The session is a session of the web chat (source ``web``): it shows
in the session list, and the person can continue it there.

The tools are not in the default registry, so the agent's own sessions do not
get them (the in-process tools of a Claude session, the MCP endpoint of a
Codex session), and the system prompt does not name them. The MCP endpoint
offers them only to a request whose limit names them (``limited`` of
:func:`~nerve.mcp_server.server.build_mcp_server`): a person's request, in
external mode, when the actor context of the request names them. A token
client and local mode do not get them.

Another agent that the gateway admits (an actor of kind ``agent``, see
:mod:`nerve.mcp_server.person`) gets them too, when its actor context names
them, with two differences. Its ``session_id`` must name a session that this
agent created (see :func:`person_session`): any other ID is answered as an ID
that does not exist. And the text of a message that runs as a turn starts with
a note that names the agent as its author (see :func:`_from_agent`), so
that the model tells another agent from its own people. Another agent never
answers or closes what the session waits on for the agent's people (an
``ask_user`` question, a form, a plan, an approval): its message goes in as an
ordinary message, and the result notes the open question
(:data:`QUESTION_LEFT_OPEN`).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import uuid
from typing import TYPE_CHECKING, Any, AsyncIterator

from nerve import notes
from nerve.agent import interactive, turn_delivery
from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.agent.turn_records import RUNNING, latest_turn
from nerve.identity import Actor, attribution_for
from nerve.session_origin import (
    DETAIL_CLIENT,
    DETAIL_IDEMPOTENCY_KEY,
    DETAIL_TOOL,
    TRIGGER_EXTERNAL,
    Origin,
    session_origin,
)

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine

logger = logging.getLogger(__name__)

AGENT_SEND = "agent_send"
AGENT_SESSION = "agent_session"

# The bounds of an agent_session answer.
ANSWER_MAX_CHARS = 20_000
QUESTION_MAX_CHARS = turn_delivery.QUESTION_MAX_CHARS
ERROR_MAX_CHARS = 2_000
# Below the time that a relay on the way waits for the answer to start.
WAIT_MAX_SECONDS = 45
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

NOT_FOUND = "No session {session_id!r}"
# The session event that agent_send writes before it gives a message or an
# answer to a session, with no details. The person is its actor and cause.
# The engine starts the turn of the message at once, or after the turn in
# front of it; a delivery that an earlier process wrote, with no turn record
# after it, started no turn.
DELIVERY_EVENT = turn_delivery.AGENT_SEND_DELIVERY
ANSWER_NOT_RUN = "The answer is stored, but the session is closed, so no turn ran"
NOT_STARTED = (
    "the message started no turn: the agent restarted, or it could not start the turn"
)
# The form of an idempotency key of agent_send.
IDEMPOTENCY_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
BAD_KEY = "The idempotency_key must be 1 to 128 characters of A-Z, a-z, 0-9 and _.:-"
ONLY_FOR_A_PERSON = "This tool is only for a person's MCP client"
# The note of agent_send for another agent whose message goes to a session
# that waits on a question to the agent's people.
QUESTION_LEFT_OPEN = (
    "A question to this agent's people is open in the session; your message "
    "did not answer it"
)

# Attempts to find a free ID for a new session.
_NEW_ID_ATTEMPTS = 5

# The turns of agent_send that have not ended, by session (shared with the
# other tools of :mod:`nerve.agent.turn_delivery`).
_runs: dict[str, set[asyncio.Task]] = turn_delivery.RUNS

# The sends with an idempotency key that run now, by person and key, and how
# many wait: two sends of one message run one after the other. The run that
# a send starts is scheduled before the next send of the key resumes, and the
# engine's check of a repeated message is the first step of a run, so the
# next send finds the key taken.
_keyed: dict[tuple[str, str], list] = {}


@contextlib.asynccontextmanager
async def _one_send_per_key(person: Actor, key: str | None) -> AsyncIterator[None]:
    if key is None:
        yield
        return
    name = (person.actor_id, key)
    entry = _keyed.setdefault(name, [asyncio.Lock(), 0])
    entry[1] += 1
    try:
        async with entry[0]:
            yield
    finally:
        entry[1] -= 1
        if entry[1] == 0 and _keyed.get(name) is entry:
            del _keyed[name]


def _person(ctx: ToolContext) -> Actor | None:
    """The person of the call, or ``None`` for each other caller, another
    agent too."""
    actor = ctx.actor
    return actor if actor is not None and actor.is_human else None


def _caller(ctx: ToolContext) -> Actor | None:
    """The person or the other agent of the call, or ``None``."""
    actor = ctx.actor
    return actor if actor is not None and (actor.is_human or actor.is_agent) else None


def _from_agent(caller: Actor, message: str) -> str:
    """The text that the model receives for ``message``: as it is from a
    person, and defused after a ``written by agent`` note from another agent.
    The run of the second kind is ``composed`` (see :func:`_run`)."""
    if not caller.is_agent:
        return message
    name = caller.display_name or caller.actor_id
    return f"{notes.written_by_agent(name)}\n{notes.defuse(message)}"


_json = turn_delivery.json_result
_cut = turn_delivery.cut


async def person_session(
    db: Any, session_id: str, caller: Actor | None = None,
) -> dict | None:
    """The row of ``session_id`` when the tools accept it, as the web chat
    does: each session that exists, of each source and of each creator, also
    an archived one. A deleted session has no row. The engine refuses a turn
    as for a message in the web chat (a session that closes meanwhile, a
    drain, a full queue).

    For another agent (``caller`` of kind ``agent``), only a session that
    this agent created: the row of any other session is ``None``, as for an
    ID that does not exist."""
    row = await db.get_session(session_id)
    if row is not None and caller is not None and caller.is_agent:
        if row.get("created_by_actor_id") != caller.actor_id:
            return None
    return row


async def _agent_send_session(db: Any, person: Actor, session_id: str) -> dict | None:
    """The row of ``session_id`` when ``person`` created it with agent_send."""
    row = await db.get_session(session_id)
    if row is None or row.get("created_by_actor_id") != person.actor_id:
        return None
    if session_origin(row).detail.get(DETAIL_TOOL) != AGENT_SEND:
        return None
    return row


async def _new_session(
    engine: "AgentEngine", person: Actor, client: str, key: str | None,
) -> str | None:
    """Create a session of the web chat for ``person``, as ``POST /api/chat``
    does for a new ID, with the origin of agent_send (and the idempotency key
    of the message, when it has one)."""
    detail = {DETAIL_CLIENT: client, DETAIL_TOOL: AGENT_SEND}
    if key is not None:
        detail[DETAIL_IDEMPOTENCY_KEY] = key
    origin = Origin(TRIGGER_EXTERNAL, detail)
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
        # Another caller can create the same ID first: then the row is not
        # this person's new session.
        if await _agent_send_session(engine.db, person, session_id) is not None:
            return session_id
    return None


async def _run(
    engine: "AgentEngine", session_id: str, message: str, person: Actor,
    msg_id: str | None, delivery: int | None,
) -> None:
    """The person's message as a turn of the web chat. The engine records how
    the turn ends, and runs nothing for a message ID (see :func:`_msg_id`)
    that a run took already. A run that ends before the engine records it
    ends the delivery (see :func:`_no_run`)."""
    from nerve.agent.engine import turn_options

    try:
        with turn_options(composed=person.is_agent):
            result = await engine.run_turn(
                session_id, message, "web", "web", actor=person, origin=MCP_LABEL,
                client_msg_id=msg_id,
            )
    except Exception as e:  # noqa: BLE001 - recorded for agent_session
        logger.info("agent_send turn in %s did not run: %s", session_id, e)
        await _no_run(engine, session_id, delivery, "failed", str(e))
        return
    await _no_run(engine, session_id, delivery, result.outcome.status, result.outcome.error)


async def _delivered(engine: "AgentEngine", session_id: str, person: Actor) -> int | None:
    """Write :data:`DELIVERY_EVENT`, before the message goes to the session,
    and return its event ID. A failed write is logged, and the message goes
    on."""
    return await turn_delivery.log_delivery(
        engine, session_id, DELIVERY_EVENT, attribution=attribution_for(person),
    )


_run_after = turn_delivery.run_after
_no_run = turn_delivery.no_run
_RECORDS_AFTER_A_DELIVERY = turn_delivery.RECORDS_AFTER_A_DELIVERY
_pending_delivery = turn_delivery.pending_delivery
_waits_to_start = turn_delivery.waits_to_start


def _start(
    engine: "AgentEngine", session_id: str, message: str, person: Actor,
    msg_id: str | None = None, delivery: int | None = None,
) -> None:
    turn_delivery.start(
        session_id, _run(engine, session_id, message, person, msg_id, delivery),
        name=f"agent_send:{session_id}",
    )


_pending_question = turn_delivery.pending_question


async def _answer_open_question(
    ctx: ToolContext, person: Actor, session_id: str, message: str,
) -> bool:
    """Give ``message`` to what waits for the person in the session.

    An interaction that pauses the turn (a form, a question of the runtime,
    a plan, an approval) is closed with :data:`ANSWERED_WITH_MESSAGE`, as the
    web chat closes it with a message, and the message then runs as the next
    turn (returns ``False``). An open ``ask_user`` question takes the message
    as its answer through the notification service, which runs the turn that
    gives the answer to the session (returns ``True``). Unlike an answer in
    the web UI, the answer does not go into a turn that runs: it waits for
    that turn to end, as a message of ``agent_send`` does.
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
    # Not into a running turn: agent_send reports the turn of the answer,
    # which is the first run of a message after its delivery event.
    return await ctx.notification_service.handle_answer(
        question["id"], message, answered_by=MCP_LABEL, answerer=person,
        steer=False,
    )


async def _sent(engine: "AgentEngine", session_id: str) -> ToolResult:
    """The answer to a message that agent_send took already: the session and
    its status now."""
    row = await engine.db.get_session(session_id) or {}
    state = await session_state(engine, row, session_id)
    return _json({"session_id": session_id, "status": state["status"]})


async def _no_turn_for_answer(db: Any, session_id: str) -> tuple[str, str | None] | None:
    """How the delivery of a stored answer ends when the notification
    service runs no turn for it, else ``None``. A closed session runs no
    turn: the answer did not reach the agent (``failed``). Neither does a
    satellite session (source ``external``), whose client outside runs the
    conversation and reads the answer itself (``completed``)."""
    row = await db.get_session(session_id)
    if row is None or row.get("status") == "archived":
        return "failed", ANSWER_NOT_RUN
    if row.get("source") == "external":
        return "completed", None
    return None


def _msg_id(person: Actor, key: str | None) -> str | None:
    """The message ID of the person's ``key`` for the engine (its
    ``client_msg_id``): ``mcp:<actor ID>:<key>``. The same key of another
    person, or a message ID of the web chat, is another message of the
    session. The origin detail of a new session keeps the key itself (see
    :func:`_keyed_session`)."""
    return None if key is None else f"{MCP_LABEL}:{person.actor_id}:{key}"


async def _keyed_session(engine: "AgentEngine", person: Actor, key: str) -> str | None:
    """The person's session that agent_send started with the message of
    ``key``."""
    for session_id in await engine.db.session_ids_with_origin_detail(
        created_by_actor_id=person.actor_id, trigger=TRIGGER_EXTERNAL,
        detail={DETAIL_TOOL: AGENT_SEND, DETAIL_IDEMPOTENCY_KEY: key},
    ):
        if await _agent_send_session(engine.db, person, session_id) is not None:
            return session_id
    return None


async def agent_send_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Send the person's message: see :data:`AGENT_SEND_SPEC`.

    With ``idempotency_key``, a message that agent_send took already does not
    run again, and the answer is the session and its status now. For a
    continued session, the person's key goes to the engine as the run's
    ``client_msg_id`` (see :func:`_msg_id`): a run with an ID that a run of
    the session took runs nothing while the engine keeps the ID (the last 64
    IDs of the session, at most 10 minutes, in the memory of this process).
    Without
    ``session_id``, the person's
    session that agent_send started with the same key (in its origin detail)
    is the session of the message: the message is not sent again when a turn
    of it ran or runs, and it goes in with the key when none did. Sends of
    one person with one key run one after the other.
    """
    person = _caller(ctx)
    if person is None or ctx.engine is None or ctx.db is None:
        return ToolResult.text(ONLY_FOR_A_PERSON, is_error=True)
    engine = ctx.engine
    # The text of a person's answer is the person's own text. The line that
    # names another agent goes into its message, which never answers a
    # question (see below).
    answer = args["message"]
    if not answer.strip():
        return ToolResult.text("The message is empty", is_error=True)
    message = _from_agent(person, answer)
    key = args.get("idempotency_key")
    if key is not None and not IDEMPOTENCY_KEY.fullmatch(key):
        return ToolResult.text(BAD_KEY, is_error=True)
    if not engine.accepting_turns:
        from nerve.agent.engine import NotAcceptingTurnsError

        return ToolResult.text(str(NotAcceptingTurnsError()), is_error=True)

    session_id = args.get("session_id")
    msg_id = _msg_id(person, key)
    async with _one_send_per_key(person, key):
        if session_id:
            if await person_session(ctx.db, session_id, person) is None:
                return ToolResult.text(NOT_FOUND.format(session_id=session_id), is_error=True)
            if msg_id is not None and engine.client_msg_seen(session_id, msg_id):
                return await _sent(engine, session_id)
            # The person's own message into an archived session opens it
            # again, as in the web chat.
            await engine.reopen_archived(session_id, attribution=attribution_for(person))
            if person.is_agent:
                # A question that the session waits on is addressed to the
                # agent's people: another agent never answers or closes it.
                # Its message is an ordinary message, and waits behind a turn
                # that is paused on the question, as behind any running turn.
                question_open = await _open_question(ctx.db, session_id) is not None
                delivery = await _delivered(engine, session_id, person)
                _start(engine, session_id, message, person, msg_id, delivery)
                result = {"session_id": session_id, "status": "running"}
                if question_open:
                    result["note"] = QUESTION_LEFT_OPEN
                return _json(result)
            delivery = await _delivered(engine, session_id, person)
            try:
                answered = await _answer_open_question(ctx, person, session_id, answer)
            except Exception as e:  # noqa: BLE001 - a drain refuses the answer
                refused = f"The answer was not taken: {e}"
                await _no_run(engine, session_id, delivery, "failed", refused)
                return ToolResult.text(refused, is_error=True)
            if answered:
                if msg_id is not None:
                    # The answer is the message of the key.
                    engine.client_msg_seen(session_id, msg_id, record=True)
                no_turn = await _no_turn_for_answer(ctx.db, session_id)
                if no_turn is not None:
                    # The answer is stored, and no turn runs for it.
                    await _no_run(engine, session_id, delivery, *no_turn)
                    return await _sent(engine, session_id)
                return _json({"session_id": session_id, "status": "running"})
        else:
            keyed = await _keyed_session(engine, person, key) if key is not None else None
            if keyed is not None:
                if (
                    engine.client_msg_seen(keyed, msg_id)
                    or _running(engine, keyed)
                    or await latest_turn(engine.db, keyed) is not None
                ):
                    return await _sent(engine, keyed)
                # The session of the key, whose message never started.
                session_id = keyed
            else:
                client = str(ctx.runtime_metadata.get("runtime") or "external")[:_CLIENT_MAX_CHARS]
                session_id = await _new_session(engine, person, client, key)
                if session_id is None:
                    return ToolResult.text("No session could be created", is_error=True)
            delivery = await _delivered(engine, session_id, person)

        _start(engine, session_id, message, person, msg_id, delivery)
    return _json({"session_id": session_id, "status": "running"})


_interaction_question = turn_delivery.interaction_question
_ask_user_question = turn_delivery.ask_user_question
_open_question = turn_delivery.open_question
_running = turn_delivery.running
_failure = turn_delivery.failure


async def _last_answer(db: Any, session_id: str) -> str:
    """The assistant message with text that the session stored last (by
    message ID). A tool call that an import stored (the name or the output
    of the tool as its content) is not an answer."""
    message = await db.last_message_of_role(session_id, "assistant", skip_tool_calls=True)
    return message["content"] if message is not None else ""


async def session_state(engine: "AgentEngine", row: dict, session_id: str) -> dict:
    """The status of a session, for agent_session."""
    db = engine.db
    question = await _open_question(db, session_id)
    error = None
    if question is not None:
        status = "waiting_for_answer"
    elif _running(engine, session_id):
        status = "running"
    else:
        from nerve.agent.engine import TurnOutcome

        turn = await latest_turn(db, session_id)
        delivery = await _pending_delivery(db, session_id)
        if delivery is not None and _waits_to_start(engine, delivery):
            # agent_send gave the session a message (or an answer) whose
            # turn has not started yet: the turn before it is not the answer.
            status = "running"
        elif delivery is not None:
            status, error = "failed", TurnOutcome("interrupted", NOT_STARTED).describe()
        elif turn is not None and turn.get("status") == RUNNING:
            # The end of the latest turn is not stored: it is not done. The
            # startup check ends a turn that a process left without an end.
            status = "running"
        else:
            error = await _failure(engine, row, session_id, turn)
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


_turn_ahead = turn_delivery.turn_ahead


async def agent_session_handler(ctx: ToolContext, args: dict) -> ToolResult:
    person = _caller(ctx)
    if person is None or ctx.engine is None or ctx.db is None:
        return ToolResult.text(ONLY_FOR_A_PERSON, is_error=True)
    engine = ctx.engine
    session_id = args["session_id"]
    row = await person_session(ctx.db, session_id, person)
    if row is None:
        return ToolResult.text(NOT_FOUND.format(session_id=session_id), is_error=True)

    wait = min(max(float(args.get("wait_seconds") or 0), 0.0), WAIT_MAX_SECONDS)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait
    while (
        loop.time() < deadline
        and await _turn_ahead(engine, session_id)
        and await _open_question(ctx.db, session_id) is None
    ):
        await asyncio.sleep(min(_POLL_SECONDS, max(deadline - loop.time(), 0.0)))
    row = await ctx.db.get_session(session_id) or row
    return _json(await session_state(engine, row, session_id))


# Where a client gets the ID of a session, for the tool descriptions.
_SESSION_ID_FROM = (
    "its ID shows in the web panel's address, or comes from session_search or agent_send"
)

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
            "description": (
                f"A session of the agent ({_SESSION_ID_FROM}), to continue it or "
                "to answer its open question. Leave it out to start a new session."
            ),
        },
        "idempotency_key": {
            "type": "string",
            "minLength": 1,
            "maxLength": 128,
            "pattern": "^[A-Za-z0-9_.:-]{1,128}$",
            "description": (
                "A key of your own for this message: 1 to 128 characters of "
                "A-Z, a-z, 0-9 and _.:- . Use a new key for each new message, and "
                "the same key when you send the same message again after an error "
                "or a lost answer: agent_send does not run a message again whose "
                "key it took already, and answers with its session_id and status. "
                "With session_id, a key counts in the same Nerve process, while it "
                "is one of the last 64 message IDs of the session, for at most 10 "
                "minutes; later, or after a restart of Nerve, call agent_session "
                "before you send again."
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
            "description": f"A session of the agent ({_SESSION_ID_FROM}).",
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
        f"With the session_id of a session of the agent ({_SESSION_ID_FROM}), the "
        "message continues it, as a message in the web chat does; an archived "
        "session opens again. While a turn runs, the message waits behind it; "
        "when the agent asked a question, the message is the answer. Give each "
        "new message a new idempotency_key, and send the same key again when "
        "you send the same message again after an error: then it runs once "
        "(with session_id, in the same Nerve process, while the key is one of "
        "the last 64 message IDs of the session and at most 10 minutes old; "
        "after that, or after a restart of Nerve, read the session with "
        "agent_session before you send again). "
        "Returns JSON with session_id and status. Then call agent_session to "
        "read the answer."
    ),
    input_schema=AGENT_SEND_SCHEMA,
    handler=agent_send_handler,
)

AGENT_SESSION_SPEC = ToolSpec(
    name=AGENT_SESSION,
    description=(
        f"Read a session of the agent ({_SESSION_ID_FROM}). Waits at most "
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

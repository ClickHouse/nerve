"""Give a message to a session as a turn that runs in the background.

The tools that give a session a message and do not wait for its turn share
this module: the hand-off tools of a person's MCP client (``agent_send``, see
:mod:`nerve.mcp_server.handoff`) and the session tools of the agent
(``session_send``, see :mod:`nerve.agent.spawned_sessions`). Each tool keeps
its own policy: who may call it, which sessions it accepts, how the turn runs
and what it reports.

Before a tool gives a message to a session, it writes a delivery event (one
of :data:`DELIVERY_EVENTS`) to the session. The engine records how each turn
of a session ended (the session event ``turn``, see
:mod:`nerve.agent.turn_records`). Until a record of the run of a message is
newer than the delivery, the turn of the message has not started. While the
process that wrote the delivery runs, the turn is about to start
(:func:`waits_to_start`). A delivery of an earlier process, with no turn
after it, started no turn. The records are read and compared by event ID,
never by their time.

The tasks that run the turns are kept in :data:`RUNS` until they end: the
loop keeps only weak references to tasks.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import TYPE_CHECKING, Any, Coroutine

from nerve.agent import interactive
from nerve.agent.tools.registry import ToolResult
from nerve.agent.turn_records import (
    RUNNING,
    TURN_EVENT,
    TurnRecord,
    is_run_of_a_message,
    latest_turn,
)
from nerve.identity import UNATTRIBUTED, Attribution

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine

logger = logging.getLogger(__name__)

# The delivery event of agent_send, and of the session tools of the agent.
AGENT_SEND_DELIVERY = "agent_send_delivery"
SESSION_SEND_DELIVERY = "session_send_delivery"
DELIVERY_EVENTS = (AGENT_SEND_DELIVERY, SESSION_SEND_DELIVERY)

QUESTION_MAX_CHARS = 4_000

# The turn records after a delivery that are read to find the run of its
# message, which starts first.
RECORDS_AFTER_A_DELIVERY = 50

# The tasks of the turns that have not ended, by session.
RUNS: dict[str, set[asyncio.Task]] = {}


def json_result(payload: dict[str, Any], *, is_error: bool = False) -> ToolResult:
    """A tool result whose text is ``payload`` as JSON."""
    return ToolResult.text(
        json.dumps(payload, ensure_ascii=False), is_error=is_error, structured=payload,
    )


def cut(text: str, limit: int) -> tuple[str, bool]:
    """``text`` cut to ``limit`` characters, and whether it was cut."""
    return (text, False) if len(text) <= limit else (text[:limit], True)


def start(session_id: str, run: Coroutine[Any, Any, Any], *, name: str) -> asyncio.Task:
    """Run ``run`` in a task of the session, kept in :data:`RUNS` until it ends."""
    task = asyncio.create_task(run, name=name)
    tasks = RUNS.setdefault(session_id, set())
    tasks.add(task)

    def _done(ended: asyncio.Task) -> None:
        tasks.discard(ended)
        if not tasks and RUNS.get(session_id) is tasks:
            del RUNS[session_id]

    task.add_done_callback(_done)
    return task


def running(engine: "AgentEngine", session_id: str) -> bool:
    """Whether a task of :data:`RUNS` runs for the session, or the session has
    turn work (a turn, a queued message, an autonomous turn)."""
    return bool(RUNS.get(session_id)) or engine.sessions.has_turn_work(session_id)


async def log_delivery(
    engine: "AgentEngine", session_id: str, event_type: str, *,
    attribution: Attribution = UNATTRIBUTED, details: dict | None = None,
) -> int | None:
    """Write the delivery event ``event_type``, before the message goes to the
    session, and return its event ID. A failed write is logged and gives
    ``None``: the message goes on."""
    try:
        return await engine.db.log_session_event(
            session_id, event_type, details, attribution=attribution,
        )
    except Exception:  # noqa: BLE001 - the message goes on
        logger.warning("No %s event for %s", event_type, session_id)
        return None


async def turn_after(db: Any, session_id: str, delivery: int) -> dict | None:
    """The first record of the run of a message after the delivery
    ``delivery`` (a session event row), or ``None``. A turn that stores no
    message (one that the runtime starts by itself, a wakeup) does not count:
    the message's own run is still to come."""
    for record in await db.session_events_after(
        delivery, event_type=TURN_EVENT, session_id=session_id,
        limit=RECORDS_AFTER_A_DELIVERY,
    ):
        if is_run_of_a_message(record.get("details")):
            return record
    return None


async def run_after(db: Any, session_id: str, delivery: int) -> bool:
    """Whether the run of a message started after the delivery ``delivery``."""
    return await turn_after(db, session_id, delivery) is not None


async def no_run(
    engine: "AgentEngine", session_id: str, delivery: int | None, status: str,
    error: str | None,
) -> None:
    """End a delivery whose message started no run: when no run of a message
    started after it, write the turn record of a run that ended before it
    started (an end without a start), with ``status`` and ``error``. So a
    reader reports how the message ended, and does not wait for it."""
    if delivery is None or await run_after(engine.db, session_id, delivery):
        return
    await TurnRecord(engine.db, session_id).end(status, error)


async def pending_delivery(db: Any, session_id: str) -> dict | None:
    """The newest delivery event of the session (of any of
    :data:`DELIVERY_EVENTS`, by event ID) when no run of a message started
    after it, else ``None``."""
    newest: dict | None = None
    for event_type in DELIVERY_EVENTS:
        rows = await db.latest_session_events(session_id, event_type=event_type, limit=1)
        if rows and (newest is None or rows[0]["id"] > newest["id"]):
            newest = rows[0]
    if newest is None or await run_after(db, session_id, newest["id"]):
        return None
    return newest


def waits_to_start(engine: "AgentEngine", delivery: dict) -> bool:
    """Whether the turn of a delivery can still start: this process wrote it
    (its event ID is above the engine's startup check), so the turn is about
    to start. A delivery of an earlier process started no turn."""
    checked_through = engine.turns_checked_through
    return checked_through is None or delivery["id"] > checked_through


async def turn_ahead(engine: "AgentEngine", session_id: str) -> bool:
    """Whether a turn of the session runs, is about to start (a delivery with
    no turn record after it), or has no stored end yet."""
    if running(engine, session_id):
        return True
    delivery = await pending_delivery(engine.db, session_id)
    if delivery is not None:
        return waits_to_start(engine, delivery)
    turn = await latest_turn(engine.db, session_id)
    return turn is not None and turn.get("status") == RUNNING


async def pending_question(db: Any, session_id: str) -> dict | None:
    """The open ``ask_user`` question of the session, or ``None``."""
    rows = await db.list_notifications(
        status="pending", type="question", session_id=session_id, limit=1,
    )
    return rows[0] if rows else None


def interaction_question(pending: Any) -> dict:
    """An interaction that pauses the turn, as a question of a result."""
    text, was_cut = cut(
        json.dumps(pending.tool_input, ensure_ascii=False, default=str),
        QUESTION_MAX_CHARS,
    )
    return {
        "tool": pending.tool_name,
        "kind": pending.interaction_type,
        "text": text,
        "truncated": was_cut,
    }


def ask_user_question(row: dict) -> dict:
    """An open ``ask_user`` question, as a question of a result."""
    text = row.get("title") or ""
    if row.get("body"):
        text = f"{text}\n\n{row['body']}"
    text, was_cut = cut(text, QUESTION_MAX_CHARS)
    try:
        options = json.loads(row.get("options") or "[]")
    except (TypeError, ValueError):
        options = []
    return {"tool": "ask_user", "kind": "question", "text": text,
            "truncated": was_cut, "options": options if isinstance(options, list) else []}


async def open_question(db: Any, session_id: str) -> dict | None:
    """What waits for an answer in the session: an interaction that pauses the
    turn, else an open ``ask_user`` question, else ``None``."""
    hub = interactive.get_handler(session_id)
    waiting = hub.pending() if hub is not None else []
    if waiting:
        return interaction_question(waiting[0])
    row = await pending_question(db, session_id)
    return ask_user_question(row) if row is not None else None


async def failure(
    engine: "AgentEngine", row: dict, session_id: str, turn: dict | None,
) -> str | None:
    """The error of a turn of the session, or ``None``.

    The engine's record of the turn (``turn``), when the turn was interrupted
    or failed; else the error of the session's runtime."""
    from nerve.agent.engine import TurnOutcome

    if turn is not None and turn.get("status") in ("interrupted", "failed"):
        return TurnOutcome(turn["status"], turn.get("error")).describe()
    if row.get("status") == "error":
        for event in await engine.db.latest_session_events(
            session_id, event_type="error", limit=1,
        ):
            detail = event.get("details")
            if isinstance(detail, dict) and detail.get("error"):
                return str(detail["error"])
        return "The agent's runtime stopped with an error"
    return None

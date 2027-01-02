"""How each turn of a session ended: the turn records of the engine.

The engine writes the session event ``turn`` (:data:`TURN_EVENT`) for each run
of :meth:`~nerve.agent.engine.AgentEngine.run`: a message from the web chat,
the REST API, a channel or ``agent_send``, a cron job, a wakeup, a Compact,
with each backend. It also writes it for each turn that the runtime starts by
itself between two runs (its continuation after background work, which the
idle watcher drains). The event records the state of the runtime, so it has
no actor and no cause. A turn has two records:

* The start, with ``status`` ``running`` and ``message_id``. A turn that
  stores a user message starts when the message is stored, with the ID of
  that message. A turn that stores no message (an internal turn, a Compact)
  starts when it gets the session's run lock, with ``message_id`` ``null``.
  A turn that the runtime starts by itself starts when it shows its first
  main-chain content, with ``message_id`` ``null``; a turn that a run drains
  before its own message has no record of its own, because the run's
  record covers it.
* The end, with ``status`` (``completed``, ``interrupted`` or ``failed``),
  ``error``, ``message_id`` and ``turn``, the event ID of the start. A run
  that ends before it starts (its sender cancels it in the queue, Nerve
  refuses it) has only the end, without ``turn``.

Both records of the run of a message that a session tool delivered also
have ``delivery``: the event ID of the delivery (see
:mod:`nerve.agent.turn_delivery`), so the run of each message is found
exactly.

The ID of a turn is the event ID of its first record, so the latest turn of a
session (:func:`latest_turn`) is the run that started last or ended without a
start last. Records are read and compared by event ID, the order in which
they were written, never by their time. A message that waits in the queue, and that its sender cancels
there, is thus later than the turn in front of it, also when that turn ends
after the cancel. A repeated message (the same ``client_msg_id``) is not a
run and has no record.

A process that ends during a turn leaves a start without an end. At startup,
:func:`end_unfinished_turns` gives each such turn the end ``interrupted``,
with the error :data:`RESTARTED`. Each start that the process writes after
that check has ``checked_through``: the highest event ID when the check
ended. The check of the next startup reads only the records after the newest
such value.

A failure to write a record is logged, and the turn goes on.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from nerve.db import Database

logger = logging.getLogger(__name__)

TURN_EVENT = "turn"
RUNNING = "running"
RESTARTED = "the agent restarted during the turn"
# The session event for a turn that a clean shutdown cuts.
CUT_EVENT = "restart_cut"

# The newest records that latest_turn reads. A turn has at most two, and the
# runs of one session wait for each other.
_LATEST_READ = 50


class TurnRecord:
    """The records of one run of a session.

    A write never raises, and it goes on when its caller is cancelled: a
    later call waits for a write that is in progress and does not write the
    record again.
    """

    def __init__(
        self, db: "Database", session_id: str, *, checked_through: int | None = None,
        delivery: int | None = None,
    ) -> None:
        self._db = db
        self._session_id = session_id
        self._checked_through = checked_through
        self._delivery = delivery
        self.turn: int | None = None
        self.message_id: int | None = None
        self._starting: asyncio.Future | None = None
        self._ending: asyncio.Future | None = None
        self.ended = False

    async def start(self, message_id: int | None = None) -> None:
        """Write the start of the turn, once."""
        if self._starting is not None or self._ending is not None or self.ended:
            return
        self.message_id = message_id
        details: dict[str, Any] = {"status": RUNNING, "message_id": message_id}
        if self._checked_through is not None:
            details["checked_through"] = self._checked_through
        if self._delivery is not None:
            details["delivery"] = self._delivery
        self._starting = asyncio.ensure_future(self._write(details))
        self.turn = await asyncio.shield(self._starting)

    async def end(self, status: str, error: str | None = None) -> None:
        """Write how the run ended. :attr:`ended` is true once the end is
        stored; after a write that failed, a later call writes it again."""
        if self.ended:
            return
        if self._ending is None:
            if self._starting is not None:
                # The start of a caller that was cancelled while it wrote.
                self.turn = await asyncio.shield(self._starting)
            details: dict[str, Any] = {
                "status": status, "error": error, "message_id": self.message_id,
            }
            if self.turn is not None:
                details["turn"] = self.turn
            if self._delivery is not None:
                details["delivery"] = self._delivery
            self._ending = asyncio.ensure_future(self._write(details))
        ending = self._ending
        stored = await asyncio.shield(ending)
        if self._ending is ending:
            self._ending = None
            self.ended = stored is not None

    async def _write(self, details: dict) -> int | None:
        try:
            return await self._db.log_session_event(self._session_id, TURN_EVENT, details)
        except Exception:  # noqa: BLE001 - a record never fails the turn
            # A deleted session, for example, has no events.
            logger.warning(
                "No %s record for session %s", TURN_EVENT, self._session_id, exc_info=True,
            )
            return None


async def record_cut_turn(db: "Database", session_id: str) -> None:
    """Record that the stop of Nerve cut the session's turn. Never fails."""
    try:
        await db.log_session_event(session_id, CUT_EVENT)
    except Exception:  # noqa: BLE001 - the shutdown must go on
        logger.warning("No %s record for session %s", CUT_EVENT, session_id, exc_info=True)


def _turn_of(row: dict) -> int | None:
    """The ID of the turn of a record, or ``None`` for a record of another form."""
    details = row.get("details")
    if not isinstance(details, dict):
        return None
    turn = details.get("turn")
    return turn if isinstance(turn, int) else row.get("id")


def is_run_of_a_message(details: object) -> bool:
    """Whether a turn record is the first record of the run of a message: a
    start with the user message of its turn, or an end without a start (a run
    that ended before it started, for example a cancel in the queue). Not a
    turn that stores no message, such as a turn that the runtime starts by
    itself, a wakeup or a Compact."""
    if not isinstance(details, dict) or "turn" in details:
        return False
    if details.get("status") == RUNNING:
        return details.get("message_id") is not None
    return True


async def latest_turn(db: "Database", session_id: str) -> dict | None:
    """The newest record of the latest turn of a session, or ``None``.

    The details of the record: ``status`` (``running`` while the turn has no
    end), ``error``, ``message_id``, and ``turn``, the ID of the turn (the
    event ID of its first record).
    """
    rows = await db.latest_session_events(
        session_id, event_type=TURN_EVENT, limit=_LATEST_READ,
    )
    turns: dict[int, dict] = {}
    for row in sorted(rows, key=lambda r: r["id"]):
        turn = _turn_of(row)
        if turn is not None:
            turns[turn] = row["details"]
    if not turns:
        return None
    latest = max(turns)
    return {**turns[latest], "turn": latest}


async def end_unfinished_turns(db: "Database") -> int | None:
    """Give each turn that a process left without an end the end
    ``interrupted`` (:data:`RESTARTED`).

    Call it at startup, before the engine runs a turn. Reads the records after
    the newest ``checked_through`` of a start. Returns the highest event ID
    after the check, for the ``checked_through`` of the starts that follow, or
    ``None`` when the check failed.
    """
    try:
        after = await db.newest_session_event_detail(TURN_EVENT, "checked_through")
        rows = await db.session_events_after(
            after if isinstance(after, int) else 0, event_type=TURN_EVENT,
        )
        unfinished: dict[int, dict] = {}
        for row in rows:
            details = row.get("details")
            if not isinstance(details, dict):
                continue
            if details.get("status") == RUNNING and "turn" not in details:
                unfinished[row["id"]] = row
            elif isinstance(details.get("turn"), int):
                unfinished.pop(details["turn"], None)
        for turn, row in unfinished.items():
            record = TurnRecord(db, row["session_id"])
            record.turn, record.message_id = turn, row["details"].get("message_id")
            await record.end("interrupted", RESTARTED)
        if unfinished:
            logger.info(
                "%d turn(s) that the last process left running ended as interrupted",
                len(unfinished),
            )
        return await db.max_session_event_id()
    except Exception:  # noqa: BLE001 - never blocks startup
        logger.exception("The check of the unfinished turns failed")
        return None

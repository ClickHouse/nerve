"""The engine records how each turn of a session ended (``nerve.agent.turn_records``).

Each run of ``AgentEngine.run`` writes the session event ``turn``: a start
with the user message's ID (or none, for a turn that stores no message) and
an end with the outcome. A turn that the process leaves without an end gets
the end ``interrupted`` at the next startup. A failure to write a record
never fails the turn.
"""

from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest
import pytest_asyncio

from nerve.agent.engine import NotAcceptingTurnsError, TurnOutcome
from nerve.agent.streaming import broadcaster
from nerve.agent.turn_records import (
    RESTARTED,
    TURN_EVENT,
    TurnRecord,
    end_unfinished_turns,
    latest_turn,
)

from tests.actor_rows import ensure_system_principal
from nerve.agent.backends.events import TurnCompleted
from tests.test_turn_outcomes import (
    MAX_TURNS,
    MAX_TURNS_ERROR,
    _auto_batch,
    _drain_auto,
    _engine,
    _fail_assistant_write,
    _IdleClient,
    _session,
    _turn,
)

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def db(db):  # noqa: F811 - the conftest database, with an identity
    await ensure_system_principal(db)
    return db


async def _records(db, sid: str) -> list[dict]:
    """The turn records of a session, oldest first, with their event IDs."""
    rows = await db.get_session_events(sid, limit=100, event_type=TURN_EVENT)
    return [{"id": r["id"], **r["details"]} for r in sorted(rows, key=lambda r: r["id"])]


async def _user_message_id(db, sid: str) -> int:
    [message] = [m for m in await db.get_messages(sid) if m["role"] == "user"]
    return message["id"]


async def _gate(engine, sid: str) -> asyncio.Event:
    """Set when the run lock of the session is held."""
    for _ in range(500):
        lock = engine._session_locks.get(sid)
        if lock is not None and lock.locked():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the turn did not start")


async def test_a_completed_turn_has_a_start_with_its_message_and_an_end(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "all good"), ("result", "sdk-1")]])
    await _session(engine, "r1")

    result = await _turn(engine, "r1")

    assert result.outcome == TurnOutcome()
    message_id = await _user_message_id(db, "r1")
    start, end = await _records(db, "r1")
    assert start == {"id": start["id"], "status": "running", "message_id": message_id}
    assert end == {
        "id": end["id"], "status": "completed", "error": None,
        "message_id": message_id, "turn": start["id"],
    }
    assert await latest_turn(db, "r1") == {k: v for k, v in end.items() if k != "id"}
    # The event records the state of the runtime: no actor, no cause.
    events = await db.get_session_events("r1", event_type=TURN_EVENT)
    assert {(e["actor_id"], e["caused_by_actor_id"]) for e in events} == {(None, None)}


async def test_the_end_is_written_while_the_session_has_turn_work(db, tmp_path, monkeypatch):
    """A reader that finds no turn work finds the end of the turn too."""
    engine, _ = await _engine(db, tmp_path, [[("text", "all good"), ("result", "sdk-1")]])
    await _session(engine, "r1b")
    write = db.log_session_event
    seen: list[tuple[str, bool]] = []

    async def _watched(session_id, event_type, details=None, **kwargs):
        if event_type == TURN_EVENT:
            seen.append((details["status"], engine.sessions.has_turn_work(session_id)))
        return await write(session_id, event_type, details, **kwargs)

    monkeypatch.setattr(db, "log_session_event", _watched)

    await _turn(engine, "r1b")

    assert seen == [("running", True), ("completed", True)]


@pytest.mark.parametrize("ending", ["raises", "cancelled"])
async def test_an_end_by_an_exception_is_written_while_the_session_has_turn_work(
    db, tmp_path, monkeypatch, ending,
):
    """The turn cannot store its answer: the error, or a cancel while it
    stores it, ends the turn with the run lock still held."""
    engine, _ = await _engine(db, tmp_path, [[("text", "x"), ("result", "sdk-1")]])
    await _session(engine, "r1c")
    saving = asyncio.Event() if ending == "cancelled" else None
    _fail_assistant_write(engine, hang=saving)
    write = db.log_session_event
    seen: list[tuple[str, bool]] = []

    async def _watched(session_id, event_type, details=None, **kwargs):
        if event_type == TURN_EVENT:
            seen.append((details["status"], engine.sessions.has_turn_work(session_id)))
        return await write(session_id, event_type, details, **kwargs)

    monkeypatch.setattr(db, "log_session_event", _watched)

    task = asyncio.create_task(_turn(engine, "r1c"))
    if saving is not None:
        await asyncio.wait_for(saving.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        expected = ("interrupted", True)
    else:
        with pytest.raises(RuntimeError):
            await task
        expected = ("failed", True)

    assert seen == [("running", True), expected]


class _SlowEvents:
    """A database whose next turn event write waits for ``release``, or
    fails once with ``fail``."""

    def __init__(self, db, *, fail: bool = False) -> None:
        self._db = db
        self.release = asyncio.Event()
        self.writing = asyncio.Event()
        self._fail = fail

    async def log_session_event(self, session_id, event_type, details=None, **kwargs):
        if self._fail:
            self._fail = False
            raise RuntimeError("database is locked")
        self.writing.set()
        await self.release.wait()
        return await self._db.log_session_event(session_id, event_type, details, **kwargs)


async def test_an_end_goes_on_when_its_caller_is_cancelled(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "r1d")
    slow = _SlowEvents(db)
    slow.release.set()
    record = TurnRecord(slow, "r1d")
    await record.start()
    slow.release.clear()
    slow.writing.clear()

    caller = asyncio.create_task(record.end("failed", "boom"))
    await asyncio.wait_for(slow.writing.wait(), 5)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert not record.ended
    # A later call waits for the write in progress and writes no second end.
    later = asyncio.create_task(record.end("interrupted", "cancelled"))
    slow.release.set()
    await asyncio.wait_for(later, 5)

    assert record.ended
    start, end = await _records(db, "r1d")
    assert (end["status"], end["error"], end["turn"]) == ("failed", "boom", start["id"])


async def test_an_end_that_could_not_be_written_is_written_by_a_later_call(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "r1e")
    flaky = _SlowEvents(db)
    flaky.release.set()
    record = TurnRecord(flaky, "r1e")
    await record.start()
    flaky._fail = True

    await record.end("failed", "boom")
    assert not record.ended
    await record.end("failed", "boom")

    assert record.ended
    assert [r["status"] for r in await _records(db, "r1e")] == ["running", "failed"]


async def test_a_failed_turn_records_its_error(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "partial"), ("result", "sdk-1", MAX_TURNS)]])
    await _session(engine, "r2")

    await _turn(engine, "r2")

    turn = await latest_turn(db, "r2")
    assert (turn["status"], turn["error"]) == ("failed", MAX_TURNS_ERROR)


async def test_a_stopped_turn_is_interrupted(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "x"), ("hang",)]])
    await _session(engine, "r3")
    seen = asyncio.Event()

    async def _token(_sid, msg):
        if msg.get("type") == "token":
            seen.set()

    await broadcaster.register("r3", "turn-records-test", _token)
    try:
        task = asyncio.create_task(_turn(engine, "r3"))
        await asyncio.wait_for(seen.wait(), 5)
        task.cancel()
        await task
    finally:
        await broadcaster.unregister("r3", "turn-records-test")

    start, end = await _records(db, "r3")
    assert start["message_id"] == await _user_message_id(db, "r3")
    assert (end["status"], end["error"], end["turn"]) == (
        "interrupted", "stopped by user", start["id"],
    )


async def test_a_message_cancelled_in_the_queue_is_the_latest_turn(db, tmp_path):
    """Its sender cancels it while the turn in front of it runs; that turn
    ends later, but the cancelled message is the latest turn."""
    engine, _ = await _engine(db, tmp_path, [[("text", "x"), ("hang",)]])
    await _session(engine, "r4")
    first = asyncio.create_task(_turn(engine, "r4", "first"))
    await _gate(engine, "r4")
    # Only the sender of a queued message can cancel it.
    sender = db.system_actor
    second = asyncio.create_task(engine._run_turn("r4", "second", actor=sender))
    for _ in range(200):
        if engine.queue_view("r4"):
            break
        await asyncio.sleep(0.01)
    [queued] = engine.queue_view("r4")

    engine.cancel_queued_turn("r4", queued["queue_id"], actor=sender)
    cancelled = await asyncio.wait_for(second, 5)
    first.cancel()
    await first

    assert cancelled.outcome == TurnOutcome("interrupted", "cancelled while queued")
    records = await _records(db, "r4")
    assert [r["status"] for r in records] == ["running", "interrupted", "interrupted"]
    # The cancelled message never started: an end and no start.
    assert "turn" not in records[1]
    assert records[2]["turn"] == records[0]["id"]
    turn = await latest_turn(db, "r4")
    assert (turn["status"], turn["error"]) == ("interrupted", "cancelled while queued")


async def test_a_run_cancelled_while_it_waits_is_interrupted(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "x"), ("hang",)]])
    await _session(engine, "r5")
    first = asyncio.create_task(_turn(engine, "r5", "first"))
    await _gate(engine, "r5")
    second = asyncio.create_task(_turn(engine, "r5", "second"))
    for _ in range(200):
        if engine.queue_view("r5"):
            break
        await asyncio.sleep(0.01)

    second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second
    first.cancel()
    await first

    records = await _records(db, "r5")
    assert {"status": "interrupted", "error": "cancelled", "message_id": None} in [
        {k: v for k, v in r.items() if k != "id"} for r in records
    ]


async def test_a_turn_that_stores_no_message_starts_without_one(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "ok"), ("result", "sdk-1")]])
    await _session(engine, "r6")

    await engine._run_turn("r6", "continue", internal=True, actor=None)

    start, end = await _records(db, "r6")
    assert start["message_id"] is None and end["status"] == "completed"
    assert end["turn"] == start["id"]


async def test_a_refused_run_has_an_end(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "never"), ("result", "sdk-1")]])
    await _session(engine, "r7")
    engine.stop_accepting_turns()

    with pytest.raises(NotAcceptingTurnsError) as refused:
        await _turn(engine, "r7")

    [end] = await _records(db, "r7")
    assert (end["status"], end["error"]) == ("failed", str(refused.value))
    assert "turn" not in end


async def test_a_repeated_message_has_no_record(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "ok"), ("result", "sdk-1")]])
    await _session(engine, "r8")
    await engine._run_turn("r8", "hi", actor=None, client_msg_id="m-1")
    before = await _records(db, "r8")

    again = await engine._run_turn("r8", "hi", actor=None, client_msg_id="m-1")

    assert again.outcome.error == "dropped as a repeated message"
    assert await _records(db, "r8") == before


async def test_a_record_that_cannot_be_written_does_not_fail_the_turn(db, tmp_path, monkeypatch):
    engine, _ = await _engine(db, tmp_path, [[("text", "all good"), ("result", "sdk-1")]])
    await _session(engine, "r9")
    write = db.log_session_event

    async def _no_turn_records(session_id, event_type, *args, **kwargs):
        if event_type == TURN_EVENT:
            raise RuntimeError("disk full")
        return await write(session_id, event_type, *args, **kwargs)

    monkeypatch.setattr(db, "log_session_event", _no_turn_records)

    result = await _turn(engine, "r9")

    assert result.outcome == TurnOutcome()
    assert result.text == "all good"


async def test_the_latest_turn_is_the_one_whose_first_record_is_newest(db, tmp_path, monkeypatch):
    """Also when the start of an older turn is outside the records read."""
    from nerve.agent import turn_records

    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "r13")
    running = TurnRecord(db, "r13")
    await running.start()
    # A message behind it ends in the queue, then the running turn ends.
    await TurnRecord(db, "r13").end("interrupted", "cancelled while queued")
    await running.end("completed")
    monkeypatch.setattr(turn_records, "_LATEST_READ", 2)

    turn = await latest_turn(db, "r13")

    assert (turn["status"], turn["error"]) == ("interrupted", "cancelled while queued")


# --------------------------------------------------------------------------- #
#  A turn that the runtime starts by itself                                    #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(("then", "tail", "status", "error"), [
    ("none", [TurnCompleted()], "completed", None),
    ("none", [TurnCompleted(status="failed", error="API error (HTTP 529)")],
     "failed", "API error (HTTP 529)"),
    ("none", [], "failed", "agent stream ended mid-turn"),
], ids=["completed", "failed", "stream-end"])
async def test_an_autonomous_turn_has_a_start_and_an_end(db, tmp_path, then, tail, status, error):
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "a1")

    await _drain_auto(engine, "a1", _IdleClient(_auto_batch(*tail), then))

    start, end = await _records(db, "a1")
    assert (start["status"], start["message_id"]) == ("running", None)
    assert (end["status"], end["error"], end["turn"]) == (status, error, start["id"])


async def test_an_autonomous_turn_that_times_out_is_interrupted(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[]])
    engine.config.agent.cli_idle_timeout_seconds = 1
    await _session(engine, "a2")

    with pytest.raises(asyncio.TimeoutError):
        await _drain_auto(engine, "a2", _IdleClient(_auto_batch(), "timeout"))

    _start, end = await _records(db, "a2")
    assert (end["status"], end["error"]) == ("interrupted", "runtime went silent")


async def test_a_stopped_autonomous_turn_is_interrupted(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "a3")
    seen = asyncio.Event()

    async def _token(_sid, msg):
        if msg.get("type") == "token":
            seen.set()

    await broadcaster.register("a3", "turn-records-test", _token)
    try:
        task = asyncio.create_task(_drain_auto(engine, "a3", _IdleClient(_auto_batch(), "hang")))
        await asyncio.wait_for(seen.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        await broadcaster.unregister("a3", "turn-records-test")

    start, end = await _records(db, "a3")
    assert (end["status"], end["error"], end["turn"]) == (
        "interrupted", "stopped by user", start["id"],
    )


async def test_an_autonomous_turn_that_is_not_stored_is_failed(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "a4")
    _fail_assistant_write(engine)

    with pytest.raises(RuntimeError):
        await _drain_auto(engine, "a4", _IdleClient(_auto_batch(TurnCompleted())))

    _start, end = await _records(db, "a4")
    assert (end["status"], end["error"]) == ("failed", "turn not persisted: disk full")


async def test_an_autonomous_turn_that_raises_is_failed(db, tmp_path, monkeypatch):
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "a5")

    async def _broken(*args, **kwargs):
        raise RuntimeError("bad event")

    monkeypatch.setattr(engine, "_process_agent_event", _broken)

    with pytest.raises(RuntimeError):
        await _drain_auto(engine, "a5", _IdleClient(_auto_batch(TurnCompleted())))

    _start, end = await _records(db, "a5")
    assert (end["status"], end["error"]) == ("failed", "Agent error: bad event")


async def test_the_end_of_an_autonomous_turn_is_written_while_the_lock_is_held(
    db, tmp_path, monkeypatch,
):
    """The idle watcher drains with the run lock held: a reader finds turn
    work until the end is stored."""
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "a6")
    write = db.log_session_event
    seen: list[tuple[str, bool]] = []

    async def _watched(session_id, event_type, details=None, **kwargs):
        if event_type == TURN_EVENT:
            seen.append((details["status"], engine.sessions.has_turn_work(session_id)))
        return await write(session_id, event_type, details, **kwargs)

    monkeypatch.setattr(db, "log_session_event", _watched)
    lock = engine._session_locks.setdefault("a6", asyncio.Lock())

    async with engine._holding_run_lock("a6", lock):
        await _drain_auto(engine, "a6", _IdleClient(_auto_batch(TurnCompleted())))

    assert seen == [("running", True), ("completed", True)]


async def test_a_drain_inside_a_run_writes_no_record_of_its_own(db, tmp_path):
    """The run's own record covers it: its turn is the latest."""
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "a7")

    await engine._drain_pending_messages(
        "a7", _IdleClient(_auto_batch(TurnCompleted())), "web", None,
    )

    assert await _records(db, "a7") == []


async def test_an_autonomous_turn_left_running_ends_as_interrupted_at_startup(
    db, tmp_path, monkeypatch,
):
    """The process ends during an autonomous turn: its start has no end."""
    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "a8")
    seen = asyncio.Event()

    async def _token(_sid, msg):
        if msg.get("type") == "token":
            seen.set()

    async def _died(self, status, error=None):
        return None  # the process ended before it wrote the end

    await broadcaster.register("a8", "turn-records-test", _token)
    try:
        task = asyncio.create_task(_drain_auto(engine, "a8", _IdleClient(_auto_batch(), "hang")))
        await asyncio.wait_for(seen.wait(), 5)
        monkeypatch.setattr(TurnRecord, "end", _died)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        await broadcaster.unregister("a8", "turn-records-test")
    monkeypatch.undo()

    await end_unfinished_turns(db)

    start, end = await _records(db, "a8")
    assert (end["status"], end["error"], end["turn"]) == ("interrupted", RESTARTED, start["id"])


# --------------------------------------------------------------------------- #
#  A turn that the process left running                                        #
# --------------------------------------------------------------------------- #


async def test_a_turn_left_running_ends_as_interrupted_at_startup(db, tmp_path):
    engine, _ = await _engine(db, tmp_path, [[("text", "ok"), ("result", "sdk-1")]])
    await _session(engine, "r10")
    await _turn(engine, "r10")
    # A process that ended during the next turn: a start and no end.
    message_id = await db.add_message("r10", "user", "deploy", actor=None)
    await TurnRecord(db, "r10").start(message_id)

    checked = await end_unfinished_turns(db)

    records = await _records(db, "r10")
    assert [r["status"] for r in records] == ["running", "completed", "running", "interrupted"]
    assert records[3] == {
        "id": records[3]["id"], "status": "interrupted", "error": RESTARTED,
        "message_id": message_id, "turn": records[2]["id"],
    }
    assert checked == records[3]["id"]
    turn = await latest_turn(db, "r10")
    assert TurnOutcome(turn["status"], turn["error"]).describe() == (
        "turn interrupted: the agent restarted during the turn"
    )
    # A second check finds nothing more.
    assert await end_unfinished_turns(db) == checked
    assert len(await _records(db, "r10")) == 4


async def test_the_check_reads_only_the_records_after_the_last_check(db, tmp_path):
    """A start has the highest event ID of its process's startup check; the
    next check reads only the records after it."""
    engine, _ = await _engine(db, tmp_path, [[("text", "ok"), ("result", "sdk-1")]])
    await _session(engine, "r11")
    # A start that an earlier check covered (its end did not get written).
    await TurnRecord(db, "r11").start()
    engine._turns_checked_through = await db.max_session_event_id()
    await _turn(engine, "r11")
    # The process ends during its next turn.
    await TurnRecord(db, "r11", checked_through=engine._turns_checked_through).start()

    await end_unfinished_turns(db)

    records = await _records(db, "r11")
    assert records[1]["checked_through"] == records[0]["id"]
    assert [r["status"] for r in records] == [
        "running", "running", "completed", "running", "interrupted",
    ]
    assert records[4]["turn"] == records[3]["id"]


async def test_a_failed_check_does_not_block_startup(db, monkeypatch):
    async def _broken(*args, **kwargs):
        raise RuntimeError("database is locked")

    monkeypatch.setattr(db, "session_events_after", _broken)

    assert await end_unfinished_turns(db) is None


class _NoMemory:
    available = False

    def __init__(self, *args, **kwargs):
        pass

    async def initialize(self):
        return False

    async def aclose(self):
        pass


@pytest.mark.parametrize("reconcile", [True, False], ids=["gateway", "one-shot"])
async def test_initialize_ends_the_turns_left_running_when_it_reconciles(
    db, tmp_path, reconcile,
):
    """The gateway's engine checks at startup; a one-shot engine started
    while the gateway runs does not end the gateway's turns."""
    from nerve.agent.engine import AgentEngine

    engine, _ = await _engine(db, tmp_path, [[]])
    await _session(engine, "r12")
    await TurnRecord(db, "r12").start()
    started = AgentEngine(engine.config, db)
    with patch("nerve.memory.memu_bridge.MemUBridge", _NoMemory), \
         patch("nerve.memory.xmemory_bridge.XmemoryBridge", _NoMemory), \
         patch("nerve.config.load_claude_code_plugins"):
        await started.initialize(reconcile_agents=reconcile, report_library=False)
    try:
        statuses = [r["status"] for r in await _records(db, "r12")]
        if reconcile:
            assert statuses == ["running", "interrupted"]
            assert started._turns_checked_through == await db.max_session_event_id()
        else:
            assert statuses == ["running"]
            assert started._turns_checked_through is None
    finally:
        await started.shutdown()

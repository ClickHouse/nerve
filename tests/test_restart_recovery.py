"""The work that a restart ended continues by itself (``nerve.agent.restart_recovery``)."""

from __future__ import annotations

import asyncio
import os
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from claude_agent_sdk._errors import ProcessError

from nerve import notes, paths
from nerve.agent import restart_recovery as rr
from nerve.agent.agents.model import AgentRecord, iso_z, to_row
from nerve.agent.turn_records import RESTARTED, TURN_EVENT, TurnRecord, end_unfinished_turns
from nerve.config import NerveConfig, SessionsConfig
from tests.actor_rows import ensure_system_principal
from tests.test_turn_outcomes import _engine as _scripted_engine, _turn

pytestmark = pytest.mark.asyncio

ANSWER = [("text", "done"), ("result", "sdk-1")]


@pytest_asyncio.fixture
async def db(db):  # noqa: F811 - the conftest database, with an identity
    await ensure_system_principal(db)
    return db


@pytest_asyncio.fixture
async def engine(db, tmp_path):
    engine, _ = await _scripted_engine(db, tmp_path, [ANSWER])
    engine.config.gateway.public_url = "https://nerve.example"
    # The transcripts of the scripted runtime are not on disk.
    engine.native_history_missing = lambda session: False
    return engine


@pytest.fixture
def notifications():
    return SimpleNamespace(send_notification=AsyncMock())


async def _session(engine, sid: str, *, source: str = "web", sdk: str | None = "sdk-1", **fields):
    await engine.sessions.get_or_create(
        sid, title=f"Title of {sid}", source=source, backend="claude", actor=None,
    )
    await engine.db.update_session_fields(sid, {"sdk_session_id": sdk, **fields})


async def _agent(db, sid: str, *, ended: float | None = None, **fields):
    """A background record that a restart ended ``ended`` (default: now)."""
    row = to_row(AgentRecord(**{
        "id": f"ag_{sid}_{fields.get('kind', 'agent')}", "session_id": sid,
        "description": "check the build", "status": "interrupted",
        "end_reason": "gateway_restart", "created_at": iso_z(time.time() - 7200),
        "ended_at": iso_z(ended or time.time()), **fields,
    }), updated_at=iso_z(time.time()))
    await db.upsert_session_agents([row])


async def _kill_during_turn(db, sid: str):
    """A turn that the last process left open, closed by the startup."""
    await TurnRecord(db, sid).start(None)
    await end_unfinished_turns(db)


async def _decisions(db, sid: str) -> list[tuple]:
    rows = await db.latest_session_events(sid, event_type=rr.RECOVERY_EVENT)
    return [(r["details"]["decision"], r["details"].get("reason")) for r in reversed(rows)]


async def _continued(engine, notifications, *, stopped_ago: float | None = 0.0) -> list[str]:
    """Run the recovery and return the sessions that got a turn, in order.
    ``stopped_ago=None``: no process recorded when it was alive."""
    stopped = None if stopped_ago is None else time.time() - stopped_ago
    ran: list[str] = []
    real = engine.run

    async def _run(**kwargs):
        assert kwargs["user_message"] == notes.note("restarted")
        assert kwargs["internal"] and kwargs["chat_only"]
        ran.append(kwargs["session_id"])
        return await real(**kwargs)

    engine.run = _run
    try:
        await rr.recover(engine, notifications, stopped)
    finally:
        engine.run = real
    return ran


def _body(notifications) -> str:
    [call] = notifications.send_notification.await_args_list
    return call.kwargs["body"]


# --- Which sessions continue ------------------------------------------------ #


async def test_a_session_with_lost_background_work_continues(engine, db, notifications):
    await _session(engine, "s1")
    await _session(engine, "quiet")
    await _agent(db, "s1")
    await _agent(db, "s1", kind="shell")
    await _agent(db, "s1", kind="monitor", ambient=True)

    assert await _continued(engine, notifications) == ["s1"]

    assert _body(notifications) == (
        "These sessions continue by themselves. Their replies are in the web UI.\n"
        "- [Title of s1](https://nerve.example/chat/s1): 1 sub-agent, 1 background command"
    )
    assert await _decisions(db, "s1") == [("continued", None)]
    assert await _decisions(db, "quiet") == []


async def test_a_turn_that_a_kill_cut_continues(engine, db, notifications):
    await _session(engine, "s1")
    await _kill_during_turn(db, "s1")
    assert await _continued(engine, notifications) == ["s1"]
    assert "): its turn" in _body(notifications)


async def test_a_turn_that_a_clean_shutdown_cut_continues(engine, db, notifications):
    await _session(engine, "s1")
    await _session(engine, "idle")
    record = TurnRecord(db, "s1")
    await record.start(None)
    engine.sessions.mark_running("s1")
    await rr.record_cut_turns(engine)
    await record.end("interrupted", "gateway shutdown")
    engine.sessions.mark_not_running("s1")

    assert await _continued(engine, notifications) == ["s1"]


@pytest.mark.parametrize("stopping", [True, False])
async def test_a_turn_whose_runtime_got_the_stop_signal_too_continues(
    db, tmp_path, notifications, stopping,
):
    ended = ProcessError("the process ended", exit_code=143)
    engine, _ = await _scripted_engine(
        db, tmp_path, [[("text", "working"), ("raise", ended)], ANSWER],
    )
    engine.native_history_missing = lambda session: False
    await _session(engine, "s1")
    if stopping:
        engine.note_stop_signal()
    assert (await _turn(engine, "s1")).outcome.terminated
    assert await _continued(engine, notifications) == (["s1"] if stopping else [])


async def test_nothing_ended_and_nothing_is_sent(engine, db, notifications):
    await _session(engine, "s1")
    record = TurnRecord(db, "s1")
    await record.start(None)
    await record.end("completed")
    assert await _continued(engine, notifications) == []
    notifications.send_notification.assert_not_awaited()


async def test_a_session_that_went_on_after_the_cut_is_left_alone(engine, db, notifications):
    await _session(engine, "s1")
    await _kill_during_turn(db, "s1")
    record = TurnRecord(db, "s1")
    await record.start(None)
    await record.end("interrupted", "stopped by user")
    assert await _continued(engine, notifications) == []


async def test_a_turn_that_ends_well_during_the_shutdown_is_left_alone(engine, db, notifications):
    await _session(engine, "s1")
    record = TurnRecord(db, "s1")
    await record.start(None)
    engine.sessions.mark_running("s1")
    await rr.record_cut_turns(engine)
    await record.end("completed")
    engine.sessions.mark_not_running("s1")
    assert await _continued(engine, notifications) == []


async def test_work_that_a_turn_reported_is_not_looked_at(engine, db, notifications):
    await _session(engine, "s1")
    await _agent(db, "s1", orchestrator_notified_at=iso_z(time.time()))
    assert await _continued(engine, notifications) == []


@pytest.mark.parametrize(("fields", "reason"), [
    ({"source": "cron"}, rr.SCHEDULED),
    ({"source": "hook"}, rr.SCHEDULED),
    ({"source": "agent"}, rr.SPAWNED),
    ({"sdk": None}, rr.NOT_RESUMABLE),
])
async def test_sessions_that_are_only_named(engine, db, notifications, fields, reason):
    await _session(engine, "s1", **fields)
    await _agent(db, "s1")
    assert await _continued(engine, notifications) == []
    assert _body(notifications) == (
        "These sessions do not continue. To continue one, write to it.\n"
        f"- [Title of s1](https://nerve.example/chat/s1): 1 sub-agent ({reason})"
    )
    assert await _decisions(db, "s1") == [("skipped", reason)]


@pytest.mark.parametrize("fields", [
    {"source": "workflow"}, {"source": "external"}, {"status": "archived"},
])
async def test_sessions_that_are_left_out(engine, db, notifications, fields):
    await _session(engine, "s1", **fields)
    await _agent(db, "s1")
    assert await _continued(engine, notifications) == []
    notifications.send_notification.assert_not_awaited()


async def test_a_session_that_runs_a_turn_already_is_left_alone(engine, db, notifications):
    await _session(engine, "s1")
    await _agent(db, "s1")
    engine.sessions.mark_running("s1")
    assert await _continued(engine, notifications) == []
    notifications.send_notification.assert_not_awaited()


# --- Time -------------------------------------------------------------------- #


@pytest.mark.parametrize("cut", ["agent", "turn"])
async def test_after_a_long_stop_the_work_is_only_named(engine, db, notifications, cut):
    """After a kill, the records have the time of the start. The time at which
    the last process was alive decides."""
    await _session(engine, "s1")
    if cut == "agent":
        await _agent(db, "s1")
    else:
        await _kill_during_turn(db, "s1")
    assert await _continued(engine, notifications, stopped_ago=3700) == []
    assert await _decisions(db, "s1") == [("skipped", rr.TOO_OLD)]


@pytest.mark.parametrize("cut", ["agent", "turn"])
async def test_without_the_time_of_the_stop_the_work_is_only_named(
    engine, db, notifications, cut,
):
    """A restored backup: its work can be of any age."""
    await _session(engine, "s1")
    if cut == "agent":
        await _agent(db, "s1")
    else:
        await _kill_during_turn(db, "s1")
    assert await _continued(engine, notifications, stopped_ago=None) == []
    assert rr.NO_TIME in _body(notifications)
    assert await _decisions(db, "s1") == [("skipped", rr.NO_TIME)]


async def test_old_work_that_no_turn_reported_is_not_looked_at(engine, db, notifications):
    await _session(engine, "s1")
    await _agent(db, "s1", ended=time.time() - 7200)
    assert await _continued(engine, notifications) == []
    notifications.send_notification.assert_not_awaited()


async def test_a_second_restart_within_the_hour_only_names_the_session(engine, db, notifications):
    await _session(engine, "s1")
    await _agent(db, "s1")
    assert await _continued(engine, notifications) == ["s1"]

    notifications.send_notification.reset_mock()
    await _kill_during_turn(db, "s1")
    assert await _continued(engine, notifications) == []
    assert rr.AGAIN in _body(notifications)

    # The decision covers that work: a third start does not name it again.
    notifications.send_notification.reset_mock()
    assert await _continued(engine, notifications) == []
    notifications.send_notification.assert_not_awaited()


async def test_background_work_is_named_once(engine, db, notifications):
    await _session(engine, "s1", source="cron")
    await _agent(db, "s1")
    await rr.recover(engine, notifications, None)
    await rr.recover(engine, notifications, None)
    notifications.send_notification.assert_awaited_once()


async def test_an_hour_after_the_automatic_turn_the_session_continues_again(
    engine, db, notifications,
):
    await _session(engine, "s1")
    await db.log_session_event("s1", rr.RECOVERY_EVENT, {
        "decision": rr.CONTINUED, "at": iso_z(time.time() - 3700),
    })
    await _agent(db, "s1")
    assert await _continued(engine, notifications) == ["s1"]


async def test_the_alive_time_is_the_time_of_the_last_mark():
    paths.ensure_nerve_home()
    assert rr.last_alive() is None
    task = asyncio.create_task(rr.mark_alive())
    await asyncio.sleep(0)
    task.cancel()
    assert abs(rr.last_alive() - time.time()) < 5
    os.utime(paths.nerve_path("last-alive"), (1000, 1000))
    assert rr.last_alive() == 1000


# --- Order ------------------------------------------------------------------- #


async def test_an_enrolled_session_gets_one_turn(engine, db, notifications, tmp_path, monkeypatch):
    queue = tmp_path / "resume-after-restart"
    queue.write_text("s1\nmissing\n")
    monkeypatch.setattr("nerve.agent.engine.RESUME_QUEUE_FILE", queue)
    await _session(engine, "s1")
    await _session(engine, "s2")
    for sid in ("s1", "s2"):
        await _kill_during_turn(db, sid)

    assert sorted(await _continued(engine, notifications)) == ["s1", "s2"]
    assert "chat/s1" not in _body(notifications)
    assert await _decisions(db, "s1") == [("resumed", None)]


async def test_switched_off_only_enrolled_sessions_continue(
    engine, db, notifications, tmp_path, monkeypatch,
):
    queue = tmp_path / "resume-after-restart"
    queue.write_text("s1\n")
    monkeypatch.setattr("nerve.agent.engine.RESUME_QUEUE_FILE", queue)
    engine.config.sessions.continue_after_restart = False
    for sid in ("s1", "s2"):
        await _session(engine, sid)
        await _agent(db, sid)
    assert await _continued(engine, notifications) == ["s1"]
    notifications.send_notification.assert_not_awaited()


async def test_an_enrolled_session_continues_when_the_search_fails(
    engine, db, notifications, tmp_path, monkeypatch,
):
    queue = tmp_path / "resume-after-restart"
    queue.write_text("s1\n")
    monkeypatch.setattr("nerve.agent.engine.RESUME_QUEUE_FILE", queue)
    monkeypatch.setattr(rr, "_find", AsyncMock(side_effect=RuntimeError("database is locked")))
    await _session(engine, "s1")
    assert await _continued(engine, notifications) == ["s1"]


async def _held(engine, notifications, count: int):
    """Start the recovery of ``count`` sessions whose turns wait for ``go``."""
    started: list[str] = []
    go = asyncio.Event()

    async def _run(**kwargs):
        started.append(kwargs["session_id"])
        await go.wait()

    engine.run = _run
    for n in range(count):
        await _session(engine, f"s{n}")
        await _agent(engine.db, f"s{n}", ended=time.time() + n / 1000)
    task = asyncio.create_task(rr.recover(engine, notifications, time.time()))
    async with asyncio.timeout(10):
        while len(started) < rr.MAX_PARALLEL:
            await asyncio.sleep(0.01)
    await asyncio.sleep(0.05)
    assert len(started) == rr.MAX_PARALLEL
    # Sent before the turns end.
    notifications.send_notification.assert_awaited_once()
    return task, started, go


async def test_three_turns_at_the_same_time_and_none_where_a_person_wrote(engine, db, notifications):
    task, started, go = await _held(engine, notifications, 5)
    [wrote, waits] = [f"s{n}" for n in range(5) if f"s{n}" not in started]
    record = TurnRecord(db, wrote)
    await record.start(None)
    await record.end("completed")
    go.set()
    await task
    assert len(started) == 4 and waits in started
    assert await _decisions(db, wrote) == []


async def test_an_enrolled_session_counts_for_the_limit(
    engine, db, notifications, tmp_path, monkeypatch,
):
    queue = tmp_path / "resume-after-restart"
    queue.write_text("enrolled\n")
    monkeypatch.setattr("nerve.agent.engine.RESUME_QUEUE_FILE", queue)
    await _session(engine, "enrolled")
    task, started, go = await _held(engine, notifications, 3)
    assert started[0] == "enrolled"
    go.set()
    await task
    assert sorted(started) == ["enrolled", "s0", "s1", "s2"]


async def test_a_shutdown_leaves_the_waiting_sessions_to_the_next_start(
    engine, db, notifications,
):
    task, started, go = await _held(engine, notifications, 4)
    [waits] = [f"s{n}" for n in range(4) if f"s{n}" not in started]
    engine.stop_accepting_turns()
    go.set()
    await task
    assert waits not in started
    assert await _decisions(db, waits) == []


async def test_a_restart_in_an_enrolled_turn_leaves_the_others_to_the_next_start(
    engine, db, notifications, tmp_path, monkeypatch,
):
    queue = tmp_path / "resume-after-restart"
    queue.write_text("s1\ns2\n")
    monkeypatch.setattr("nerve.agent.engine.RESUME_QUEUE_FILE", queue)
    for sid in ("s1", "s2"):
        await _session(engine, sid)
        await _kill_during_turn(db, sid)
    real = engine.run

    async def _stop(**kwargs):
        engine.stop_accepting_turns()

    engine.run = _stop
    await rr.recover(engine, notifications, time.time())
    assert await _decisions(db, "s1") == [("resumed", None)]
    assert await _decisions(db, "s2") == []

    engine.run, engine._accepting_turns = real, True
    assert await _continued(engine, notifications) == ["s2"]


async def test_a_long_list_is_cut(engine, db, notifications):
    for n in range(rr.MAX_LISTED + 2):
        await _session(engine, f"s{n}", source="cron")
        await _agent(db, f"s{n}")
    await rr.recover(engine, notifications, None)
    assert _body(notifications).count("\n- ") == rr.MAX_LISTED + 1
    assert _body(notifications).endswith("- and 2 more")


# --- The engine and the settings --------------------------------------------- #


async def test_the_turn_tells_the_agent_what_ended(engine, db, notifications):
    await _session(engine, "s1")
    await _agent(db, "s1", task_id="a1b2")
    assert await _continued(engine, notifications) == ["s1"]
    [row] = await db.list_session_agents("s1")
    assert row["orchestrator_notified_at"]
    [end] = [
        r for r in await db.latest_session_events("s1", event_type=TURN_EVENT)
        if "turn" in r["details"]
    ]
    assert end["details"]["status"] == "completed" and end["details"]["error"] != RESTARTED


async def test_a_session_without_its_transcript_is_only_named(engine, db, notifications):
    await _session(engine, "s1")
    await _agent(db, "s1")
    engine.native_history_missing = lambda session: session["id"] == "s1"
    assert await _continued(engine, notifications) == []
    assert await _decisions(db, "s1") == [("skipped", rr.NOT_RESUMABLE)]


async def test_a_first_turn_can_be_resumed_before_it_ends(db, tmp_path):
    engine, _ = await _scripted_engine(db, tmp_path, [[("text", "working"), ("hang",)]])
    await _session(engine, "s1", sdk=None)
    turn = asyncio.create_task(_turn(engine, "s1"))
    async with asyncio.timeout(10):
        while (await db.get_session("s1"))["sdk_session_id"] is None:
            await asyncio.sleep(0.01)
    assert not turn.done()
    assert (await db.get_session("s1"))["sdk_session_id"] == "native-c0"
    turn.cancel()
    await asyncio.gather(turn, return_exceptions=True)


async def test_the_id_of_a_resumed_conversation_stays(engine, db):
    await _session(engine, "s1", sdk="sdk-1")
    await engine._store_new_native_id("s1", SimpleNamespace(native_session_id="native-c0"))
    assert (await db.get_session("s1"))["sdk_session_id"] == "sdk-1"


async def test_the_setting_is_on_by_default():
    assert SessionsConfig().continue_after_restart is True
    assert SessionsConfig.from_dict({}).continue_after_restart is True
    off = NerveConfig.from_dict({"sessions": {"continue_after_restart": False}})
    assert off.sessions.continue_after_restart is False

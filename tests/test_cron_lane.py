"""Tests for the cron lane: the run cap, the interactive pause, deferral,
preemption, and the config keys behind them."""

from __future__ import annotations

import asyncio
import contextlib
import time
from unittest.mock import ANY, AsyncMock, MagicMock

import pytest

from nerve.agent.engine import TurnOutcome, TurnResult
from nerve.config import CronConfig
from nerve.cron import service as service_module
from nerve.cron.jobs import CronJob, load_jobs, save_jobs
from nerve.cron.service import CronService, _CronLane
from tests.test_cron import _make_cron_service, _make_job


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _lane_service(
    *, pause: bool = True, grace_minutes: int = 0, limit: int = 4,
) -> CronService:
    """The stock mocked service with plain values in the cron-lane settings
    (the stock MagicMock answers would read as defaults, not as choices)."""
    svc = _make_cron_service()
    svc.config.cron.max_concurrent = limit
    svc.config.cron.pause_when_interactive_busy = pause
    svc.config.cron.interactive_grace_minutes = grace_minutes
    svc.engine.stop_turn = AsyncMock(return_value={"turn": "stopped"})
    svc.engine.sessions.get_running_ids = MagicMock(return_value=set())
    return svc


async def _eventually(predicate, *, timeout: float = 2.0, message: str = "") -> None:
    """Wait for a condition the event loop reaches through tasks of its own."""
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            pytest.fail(message or "condition not reached in time")
        await asyncio.sleep(0.02)


def _blocking_runs(svc: CronService) -> list[asyncio.Event]:
    """Make engine.run_cron block per call until that call's release event is
    set; returns one start event per call, created up front."""
    starts = [asyncio.Event(), asyncio.Event()]
    releases = [asyncio.Event(), asyncio.Event()]
    calls = iter(range(2))

    async def _blocker(**_kwargs):
        i = next(calls)
        starts[i].set()
        await releases[i].wait()
        return TurnResult("done", TurnOutcome())

    svc.engine.run_cron = AsyncMock(side_effect=_blocker)
    return releases


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

class TestCronLaneConfig:
    def test_defaults(self):
        c = CronConfig.from_dict({})
        assert c.max_concurrent == 4
        assert c.pause_when_interactive_busy is False
        assert c.interactive_grace_minutes == 5

    def test_values_pass_through(self):
        c = CronConfig.from_dict({
            "max_concurrent": 1,
            "pause_when_interactive_busy": True,
            "interactive_grace_minutes": 10,
        })
        assert c.max_concurrent == 1
        assert c.pause_when_interactive_busy is True
        assert c.interactive_grace_minutes == 10

    def test_negatives_floor_at_zero_and_strings_survive(self):
        # The config stores what was written (floored at 0); the cron service
        # holds the ceilings at every lane decision, and `nerve config
        # validate` warns above them.
        assert CronConfig.from_dict({"max_concurrent": -1}).max_concurrent == 0
        assert CronConfig.from_dict(
            {"interactive_grace_minutes": -2},
        ).interactive_grace_minutes == 0
        assert CronConfig.from_dict({"max_concurrent": "2"}).max_concurrent == 2

    def test_string_bool_spellings_coerce(self):
        assert CronConfig.from_dict(
            {"pause_when_interactive_busy": "false"},
        ).pause_when_interactive_busy is False
        assert CronConfig.from_dict(
            {"pause_when_interactive_busy": "true"},
        ).pause_when_interactive_busy is True

    def test_garbage_reads_the_default(self):
        c = CronConfig.from_dict({
            "max_concurrent": "lots", "interactive_grace_minutes": "soon",
        })
        assert c.max_concurrent == 4
        assert c.interactive_grace_minutes == 5

    def test_service_holds_the_ceiling(self):
        svc = _lane_service()
        svc.config.cron.max_concurrent = 100
        assert svc._lane_limit() == 64
        svc.config.cron.max_concurrent = 1
        assert svc._lane_limit() == 1
        svc.config.cron.interactive_grace_minutes = 9999
        assert svc._grace_seconds() == 240 * 60.0
        svc.config.cron.interactive_grace_minutes = 5
        assert svc._grace_seconds() == 300.0


class TestLaneValidate:
    def test_ceiling_warnings(self):
        from types import SimpleNamespace

        from nerve.config_validate import (
            _validate_cron_lane_limit,
            _validate_interactive_grace,
        )

        cfg = SimpleNamespace(cron=SimpleNamespace(
            max_concurrent=100, interactive_grace_minutes=9999,
        ))
        res = SimpleNamespace(warnings=[])
        _validate_cron_lane_limit(cfg, res)
        _validate_interactive_grace(cfg, res)
        assert [w.split(":")[0] for w in res.warnings] == [
            "cron.max_concurrent", "cron.interactive_grace_minutes",
        ]

    def test_values_within_the_ceiling_pass_silently(self):
        from types import SimpleNamespace

        from nerve.config_validate import (
            _validate_cron_lane_limit,
            _validate_interactive_grace,
        )

        cfg = SimpleNamespace(cron=SimpleNamespace(
            max_concurrent=64, interactive_grace_minutes=240,
        ))
        res = SimpleNamespace(warnings=[])
        _validate_cron_lane_limit(cfg, res)
        _validate_interactive_grace(cfg, res)
        assert res.warnings == []


# ---------------------------------------------------------------------------
# CronJob.on_busy
# ---------------------------------------------------------------------------

class TestOnBusy:
    def test_default_is_queue(self):
        assert _make_job().on_busy == "queue"
        assert CronJob.from_dict(
            {"id": "x", "schedule": "1h", "prompt": "p"},
        ).on_busy == "queue"

    def test_unknown_mode_refused(self):
        with pytest.raises(ValueError, match="on_busy"):
            _make_job(on_busy="whenever")

    def test_round_trips_through_yaml(self, tmp_path):
        job = _make_job(on_busy="protect")
        out = tmp_path / "jobs.yaml"
        save_jobs([job], out)
        assert load_jobs(out)[0].on_busy == "protect"


# ---------------------------------------------------------------------------
# The lane itself
# ---------------------------------------------------------------------------

class TestCronLane:
    @pytest.mark.asyncio
    async def test_serializes_at_one(self):
        lane = _CronLane(lambda: 1)
        assert lane.admits_now()
        await lane.acquire()
        assert not lane.admits_now()
        second = asyncio.create_task(lane.acquire())
        await asyncio.sleep(0.02)
        assert not second.done()
        await lane.release()
        await asyncio.wait_for(second, 1)
        assert lane.active == 1
        await lane.release()
        assert lane.active == 0

    @pytest.mark.asyncio
    async def test_zero_is_uncapped(self):
        lane = _CronLane(lambda: 0)
        await lane.acquire()
        await lane.acquire()
        assert lane.active == 2
        assert lane.admits_now()

    @pytest.mark.asyncio
    async def test_limit_is_read_at_every_decision(self):
        limit = 1
        lane = _CronLane(lambda: limit)
        await lane.acquire()
        waiter = asyncio.create_task(lane.acquire())
        await asyncio.sleep(0.02)
        assert not waiter.done()
        limit = 2  # a reload handed over a new config
        await lane.release()  # the wake-up re-reads the limit…
        await asyncio.wait_for(waiter, 1)  # …and admits on the spot
        await lane.release()


# ---------------------------------------------------------------------------
# The busy check
# ---------------------------------------------------------------------------

class TestInteractiveBusy:
    def test_pause_off_is_never_busy(self):
        svc = _lane_service(pause=False)
        svc._interactive_running.add("some-chat")
        assert not svc._interactive_busy()

    def test_running_turn_is_busy(self):
        svc = _lane_service()
        assert not svc._interactive_busy()
        svc._on_session_running("some-chat", True)
        assert svc._interactive_busy()
        assert svc._last_interactive_end is None  # the turn has not ended

    def test_turn_end_opens_the_grace_and_it_closes(self):
        svc = _lane_service(grace_minutes=5)
        svc._on_session_running("some-chat", True)
        svc._on_session_running("some-chat", False)
        assert svc._interactive_busy()  # inside the grace
        svc._last_interactive_end = time.monotonic() - 3600
        assert not svc._interactive_busy()

    def test_cron_and_workflow_sessions_are_never_interactive(self):
        svc = _lane_service()
        svc._on_session_running("cron:job:20261204-abcdef01-12345678", True)
        svc._on_session_running("workflow:wfr-00000001", True)
        assert not svc._interactive_busy()
        assert svc._lane_sessions == {}


# ---------------------------------------------------------------------------
# Deferral and resume
# ---------------------------------------------------------------------------

class TestPauseBehaviour:
    @pytest.mark.asyncio
    async def test_queue_defers_then_runs_when_the_lane_quiets(
        self, monkeypatch,
    ):
        monkeypatch.setattr(service_module, "_DEFERRED_SCAN_SECONDS", 0.05)
        svc = _lane_service(grace_minutes=0)
        job = _make_job(id="queue-job")
        svc._jobs = [job]

        svc._on_session_running("some-chat", True)  # the person holds the model
        await asyncio.wait_for(svc._run_job_wrapper(job), 2)

        svc.engine.run_cron.assert_not_awaited()
        assert job.id in svc._deferred
        # Deferred ahead of the gates and the log row: nothing was recorded.
        svc.db.log_cron_start.assert_not_awaited()

        svc._on_session_running("some-chat", False)  # turn ends; grace is 0
        await _eventually(
            lambda: svc.engine.run_cron.await_count == 1,
            message="the deferred run did not start after the lane quieted",
        )
        assert job.id not in svc._deferred
        assert svc.db.log_cron_start.await_count == 1

    @pytest.mark.asyncio
    async def test_skip_waits_for_its_next_fire(self):
        svc = _lane_service(grace_minutes=0)
        job = _make_job(id="skip-job", on_busy="skip")
        svc._jobs = [job]

        svc._on_session_running("some-chat", True)
        await asyncio.wait_for(svc._run_job_wrapper(job), 2)

        svc.engine.run_cron.assert_not_awaited()
        assert svc._deferred == {}  # not queued: the next fire decides

    @pytest.mark.asyncio
    async def test_protect_runs_despite_the_pause(self):
        svc = _lane_service(grace_minutes=0)
        job = _make_job(id="protect-job", on_busy="protect")
        svc._jobs = [job]

        svc._on_session_running("some-chat", True)
        await asyncio.wait_for(svc._run_job_wrapper(job), 2)

        assert svc.engine.run_cron.await_count == 1

    @pytest.mark.asyncio
    async def test_a_manual_run_never_waits(self):
        svc = _lane_service(grace_minutes=5)
        job = _make_job(id="manual-job")
        svc._jobs = [job]

        svc._on_session_running("some-chat", True)
        await asyncio.wait_for(
            svc._run_job_wrapper(job, origin="manual"), 2,
        )

        assert svc.engine.run_cron.await_count == 1

    @pytest.mark.asyncio
    async def test_a_repeated_fire_still_defers_to_one_queued_run(self):
        svc = _lane_service(grace_minutes=5)
        job = _make_job(id="queue-job")
        svc._jobs = [job]

        svc._on_session_running("some-chat", True)
        await asyncio.wait_for(svc._run_job_wrapper(job), 2)
        assert job.id in svc._deferred

        # The pause still holds, so the second fire defers too — but one
        # queued entry is all a job ever has: a resume runs it once.
        await asyncio.wait_for(svc._run_job_wrapper(job), 2)
        assert list(svc._deferred) == ["queue-job"]

    @pytest.mark.asyncio
    async def test_a_refused_start_keeps_the_queued_entry(self):
        svc = _lane_service(grace_minutes=5)
        job = _make_job(id="queued")
        svc._jobs = [job]
        svc._on_session_running("some-chat", True)
        await asyncio.wait_for(svc._run_job_wrapper(job), 2)
        assert job.id in svc._deferred

        # A fire that never starts — _may_start refuses it while a run of
        # the job is going — says nothing about the deferred run, so the
        # queue entry must survive the refusal.
        with svc._runs.track(job.id, "delivery"):
            await asyncio.wait_for(svc._run_job_wrapper(job), 2)
        assert job.id in svc._deferred
        svc.db.log_cron_start.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_scan_survives_a_cancelled_deferred_leg(self, monkeypatch):
        """A deferred run killed with its runtime must not take the queue down.

        The engine's hard stop cancels the run's task, and the deferred
        call runs inline in the scan — a scan that let that through would
        die with the leg and silently orphan whatever else was queued."""
        monkeypatch.setattr(service_module, "_DEFERRED_SCAN_SECONDS", 0.05)
        svc = _lane_service(grace_minutes=0)
        dies = _make_job(id="dies")
        goes = _make_job(id="goes")
        svc._jobs = [dies, goes]
        svc.engine.run_cron = AsyncMock(
            side_effect=[
                asyncio.CancelledError(),
                TurnResult("done", TurnOutcome()),
            ],
        )

        svc._on_session_running("some-chat", True)
        await asyncio.wait_for(svc._run_job_wrapper(dies), 2)
        await asyncio.wait_for(svc._run_job_wrapper(goes), 2)
        assert list(svc._deferred) == ["dies", "goes"]

        svc._on_session_running("some-chat", False)  # the lane quiets
        await _eventually(
            lambda: svc.engine.run_cron.await_count == 2,
            message="the queue died with its first cancelled leg",
        )
        assert svc._deferred == {}
        # Each leg closed its row: the cancelled one missed (it produced
        # nothing), the completed one success.
        assert [c.args[1] for c in svc.db.log_cron_finish.await_args_list] == [
            "missed", "success",
        ]


# ---------------------------------------------------------------------------
# Preemption
# ---------------------------------------------------------------------------

class TestPreemption:
    @pytest.mark.asyncio
    async def test_an_interactive_turn_stops_a_running_cron(self):
        svc = _lane_service(grace_minutes=0)
        releases = _blocking_runs(svc)
        svc.engine.sessions.get_running_ids = MagicMock(
            side_effect=lambda: set(svc._lane_sessions),
        )
        job = _make_job(id="yields")
        svc._jobs = [job]

        run = asyncio.create_task(svc._run_job_wrapper(job))
        await _eventually(lambda: svc._lane_sessions, message="run not registered")
        session_id = next(iter(svc._lane_sessions))

        svc._on_session_running("some-chat", True)
        await _eventually(
            lambda: svc._preempted, message="the run was not marked preempted",
        )
        svc.engine.stop_turn.assert_awaited_with(session_id, attribution=ANY)

        releases[0].set()
        await asyncio.wait_for(run, 2)

        # The yielded run closed as missed: the work was not done, nothing
        # broke, and the lane has forgotten the session.
        last = svc.db.log_cron_finish.await_args_list[-1]
        assert last.args[1] == "missed"
        assert "yielded to an interactive turn" in last.kwargs["error"]
        assert svc._lane_sessions == {}
        assert svc._preempted == set()
        assert svc._lane.active == 0

    @pytest.mark.asyncio
    async def test_a_stop_that_waits_for_the_run_still_marks_the_yield(self):
        """The engine's soft stop returns only after the run has ended.

        For a cron session the turn task *is* the run's whole task, so a
        real stop_turn writes its answer after the wrapper finished — the
        run read its mark long before. A mark raised only when the stop
        reports back arrives too late, and the run would record whatever
        the interrupted turn happened to return.
        """
        svc = _lane_service(grace_minutes=0)
        releases = _blocking_runs(svc)
        svc.engine.sessions.get_running_ids = MagicMock(
            side_effect=lambda: set(svc._lane_sessions),
        )
        job = _make_job(id="yields-deep")
        svc._jobs = [job]

        run = asyncio.create_task(svc._run_job_wrapper(job))
        await _eventually(lambda: svc._lane_sessions, message="run not registered")

        async def _stop_like_the_engine(_session_id, *, attribution=None, **_kw):
            releases[0].set()  # the interrupt lands; the run winds down for real
            await run  # the engine's stop waits on the run's own task
            return {"turn": "stopped"}

        svc.engine.stop_turn = AsyncMock(side_effect=_stop_like_the_engine)

        svc._on_session_running("some-chat", True)
        await asyncio.wait_for(run, 2)

        last = svc.db.log_cron_finish.await_args_list[-1]
        assert last.args[1] == "missed"
        assert "yielded to an interactive turn" in last.kwargs["error"]

    @pytest.mark.asyncio
    async def test_a_run_killed_by_the_hand_over_closes_its_row(self):
        """The hard hand-over: cancel the run's task, answer killed.

        A cancelled coroutine writes nothing by itself — the run has to
        close its row from inside the cancellation, as missed with the
        yield reason, before the cancellation travels on.
        """
        svc = _lane_service(grace_minutes=0)
        _releases = _blocking_runs(svc)
        svc.engine.sessions.get_running_ids = MagicMock(
            side_effect=lambda: set(svc._lane_sessions),
        )
        job = _make_job(id="killed")
        svc._jobs = [job]

        run = asyncio.create_task(svc._run_job_wrapper(job))
        await _eventually(lambda: svc._lane_sessions, message="run not registered")

        async def _kill(_session_id, *, attribution=None, **_kw):
            run.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await run
            return {"turn": "killed"}

        svc.engine.stop_turn = AsyncMock(side_effect=_kill)

        svc._on_session_running("some-chat", True)
        await _eventually(
            lambda: svc.db.log_cron_finish.await_count >= 1,
            message="the killed run left its log row open",
        )

        last = svc.db.log_cron_finish.await_args_list[-1]
        assert last.args[1] == "missed"
        assert "yielded to an interactive turn" in last.kwargs["error"]
        assert svc._lane_sessions == {}
        assert svc._lane.active == 0

    @pytest.mark.asyncio
    async def test_a_cron_turn_starting_into_a_busy_lane_is_stopped(self):
        """The hand-over ran before this run had a turn to stop.

        A cron run queues on the engine's own semaphore before its turn
        registers as running, so the sweep scheduled on the interactive
        start finds nothing to stop. The turn's own start event closes the
        gap: it is stopped the moment it starts."""
        svc = _lane_service(grace_minutes=5)
        running: set[str] = set()
        svc.engine.sessions.get_running_ids = MagicMock(
            side_effect=lambda: set(running),
        )
        late = "cron:late-job:20261204-abcdef01-12345678"
        guarded = "cron:kept-job:20261204-abcdef02-12345678"
        svc._lane_sessions[late] = ("late-job", "queue")
        svc._lane_sessions[guarded] = ("kept-job", "protect")

        svc._on_session_running("some-chat", True)  # the person holds the model
        await asyncio.sleep(0.05)  # the sweep found no running turn to stop
        svc.engine.stop_turn.assert_not_awaited()

        running.add(late)
        svc._on_session_running(late, True)  # the queued turn starts now
        await _eventually(
            lambda: svc.engine.stop_turn.await_count == 1,
            message="the late cron turn was not preempted",
        )
        svc.engine.stop_turn.assert_awaited_with(late, attribution=ANY)

        svc._on_session_running(guarded, True)  # a protect run keeps its time
        await asyncio.sleep(0.05)
        assert svc.engine.stop_turn.await_count == 1

    @pytest.mark.asyncio
    async def test_a_turn_starting_in_the_grace_leaves_cron_alone(self):
        """The grace means nobody is at the keyboard: a cron turn that
        starts then has the model to itself — killing it would waste work
        for no waiting person."""
        svc = _lane_service(grace_minutes=5)
        svc._last_interactive_end = time.monotonic()  # grace open, none running
        svc.engine.sessions.get_running_ids = MagicMock(
            side_effect=lambda: set(svc._lane_sessions),
        )
        late = "cron:late-job:20261204-abcdef03-12345678"
        svc._lane_sessions[late] = ("late-job", "queue")

        svc._on_session_running(late, True)
        await asyncio.sleep(0.05)
        svc.engine.stop_turn.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_protect_run_is_not_stopped(self):
        svc = _lane_service(grace_minutes=0)
        releases = _blocking_runs(svc)
        svc.engine.sessions.get_running_ids = MagicMock(
            side_effect=lambda: set(svc._lane_sessions),
        )
        job = _make_job(id="keeps-going", on_busy="protect")
        svc._jobs = [job]

        run = asyncio.create_task(svc._run_job_wrapper(job))
        await _eventually(lambda: svc._lane_sessions, message="run not registered")

        svc._on_session_running("some-chat", True)
        await asyncio.sleep(0.1)  # the preemption task had its chance
        svc.engine.stop_turn.assert_not_awaited()

        releases[0].set()
        await asyncio.wait_for(run, 2)
        assert svc._preempted == set()


# ---------------------------------------------------------------------------
# The cap in the run path
# ---------------------------------------------------------------------------

class TestLaneInRunPath:
    @pytest.mark.asyncio
    async def test_two_jobs_serialize_at_max_concurrent_one(self):
        svc = _lane_service(limit=1)
        releases = _blocking_runs(svc)
        first, second = _make_job(id="a"), _make_job(id="b")
        svc._jobs = [first, second]

        r1 = asyncio.create_task(svc._run_job_wrapper(first))
        await _eventually(
            lambda: svc.engine.run_cron.await_count == 1, message="first run late",
        )
        r2 = asyncio.create_task(svc._run_job_wrapper(second))
        await asyncio.sleep(0.05)
        assert svc.engine.run_cron.await_count == 1  # second waits for the slot
        # …and waits as an open run-log row, not as a fire that went missing.
        assert svc.db.log_cron_start.await_count == 2

        releases[0].set()
        await asyncio.wait_for(r1, 2)
        await _eventually(
            lambda: svc.engine.run_cron.await_count == 2, message="second run late",
        )
        releases[1].set()
        await asyncio.wait_for(r2, 2)
        assert svc._lane.active == 0

    @pytest.mark.asyncio
    async def test_a_slot_waiter_defers_when_a_turn_starts(self):
        """The fire found the lane quiet; the turn started while it queued.

        The first job runs as `protect` so the arriving turn leaves it alone
        (its yielding is the preemption tests' subject): what is under test
        here is the waiter's re-check when it finally gets the slot."""
        svc = _lane_service(limit=1, grace_minutes=0)
        releases = _blocking_runs(svc)
        first = _make_job(id="a", on_busy="protect")
        second = _make_job(id="b")
        svc._jobs = [first, second]

        r1 = asyncio.create_task(svc._run_job_wrapper(first))
        await _eventually(
            lambda: svc.engine.run_cron.await_count == 1, message="first run late",
        )
        r2 = asyncio.create_task(svc._run_job_wrapper(second))
        await asyncio.sleep(0.05)  # second is now waiting on the lane

        svc._on_session_running("some-chat", True)  # the person arrives
        releases[0].set()
        await asyncio.wait_for(r1, 2)
        await asyncio.wait_for(r2, 2)

        # The second run got the slot and gave it back at the re-check:
        # deferred, with its already-open log row closed as missed — the
        # fire produced nothing, and success would count the work as done.
        assert svc.engine.run_cron.await_count == 1
        assert second.id in svc._deferred
        last = svc.db.log_cron_finish.await_args_list[-1]
        assert last.args[1] == "missed"
        assert "deferred" in last.kwargs["error"]
        assert svc._lane.active == 0

    @pytest.mark.asyncio
    async def test_a_run_cancelled_behind_the_cap_closes_its_row(self):
        """Shutdown with a run queued behind the cap.

        The waiter holds an open log row while it waits for a slot, and a
        cancelled coroutine writes nothing by itself: the row has to be
        closed from inside the cancellation, or it reads as a run still
        going forever and holds the restart's catch-up off the job."""
        svc = _lane_service(limit=1)
        releases = _blocking_runs(svc)
        holder = _make_job(id="holder", on_busy="protect")
        waiter = _make_job(id="waiter")
        svc._jobs = [holder, waiter]

        r1 = asyncio.create_task(svc._run_job_wrapper(holder))
        await _eventually(
            lambda: svc.engine.run_cron.await_count == 1, message="holder late",
        )
        r2 = asyncio.create_task(svc._run_job_wrapper(waiter))
        await _eventually(
            lambda: svc.db.log_cron_start.await_count == 2,
            message="the waiter never opened its row",
        )

        r2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await r2

        last = svc.db.log_cron_finish.await_args_list[-1]
        assert last.args[1] == "missed"
        assert "waiting for a slot" in last.kwargs["error"]

        releases[0].set()
        await asyncio.wait_for(r1, 2)
        assert svc._lane.active == 0


# ---------------------------------------------------------------------------
# Wiring
# ---------------------------------------------------------------------------

class TestWiring:
    @pytest.mark.asyncio
    async def test_start_installs_the_listener_and_stop_takes_it_back(
        self, monkeypatch,
    ):
        svc = _lane_service()
        monkeypatch.setattr(
            "nerve.cron.gate_plugins.load_gate_plugins", lambda *a, **k: None,
        )
        svc._rewrite_system_file = lambda: None
        svc._load_merged_jobs = lambda: []
        svc._register_source_runners = lambda: None
        svc._catchup_missed_jobs = AsyncMock()
        added, removed = [], []
        svc.engine.sessions.add_running_listener = MagicMock(
            side_effect=lambda listener: added.append(listener),
        )
        svc.engine.sessions.remove_running_listener = MagicMock(
            side_effect=lambda listener: removed.append(listener),
        )

        await svc.start()
        assert svc._running_listener is not None
        assert added == [svc._running_listener]  # the same object, once

        await svc.stop()
        assert removed == [svc._on_session_running]
        assert svc._running_listener is None

    @pytest.mark.asyncio
    async def test_stop_clears_the_deferred_queue(self):
        from datetime import UTC, datetime
        svc = _lane_service(grace_minutes=5)
        svc._deferred["gone"] = datetime.now(UTC)
        await svc.stop()
        assert svc._deferred == {}

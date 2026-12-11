"""CronService.on_source_delivered: drain at once, then run the gated jobs.

The scheduler runs paused, so nothing fires on its own; source runners are
stand-ins with the runner's lock semantics, and each job run is recorded
instead of reaching an agent.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from apscheduler.triggers.cron import CronTrigger

from nerve.config import NerveConfig
from nerve.cron.jobs import CronJob
from nerve.cron.service import CronService, _Forecast, _parse_timestamp
from nerve.identity import attribution_for
from nerve.platform.activity import LEASE_DELIVERY, held_leases
from nerve.sources.github import GitHubSource
from nerve.sources.github_hosted import HostedGitHubSource
from nerve.sources.github_repos import GitHubReposSource
from nerve.sources.base import Source
from nerve.sources.models import FetchResult, IngestResult
from nerve.sources.runner import SourceRunner
from tests.actor_rows import FAKE_SYSTEM_ACTOR, mock_system_principal
from tests.test_cron_gates import _expiry, _message, _read_up_to_date
from tests.test_source_runner_persistence import SOURCE_NAME, _FixedSource, _record

pytestmark = pytest.mark.asyncio

NEVER = "0 0 1 1 *"


class FakeRunner:
    """A source runner: one run at a time, and a run while busy returns at once."""

    def __init__(self, name: str = "github") -> None:
        self.source = SimpleNamespace(source_name=name)
        self.job_id = f"source:{name}"
        self.runs = 0
        self.hold: asyncio.Event | None = None
        self.started = asyncio.Event()
        self._lock = asyncio.Lock()

    async def run(self) -> IngestResult:
        if self._lock.locked():
            return IngestResult(records_ingested=0)
        async with self._lock:
            self.runs += 1
            self.started.set()
            if self.hold is not None:
                await self.hold.wait()
        return IngestResult(records_ingested=1)

    async def wait_until_idle(self) -> None:
        if self._lock.locked():
            async with self._lock:
                pass


class Runs:
    """Records job runs; a job id in ``hold`` blocks its runs until released."""

    def __init__(self) -> None:
        self.started: list[tuple[str, Any]] = []
        self.finished: list[str] = []
        self.hold: dict[str, asyncio.Event] = {}
        self.changed = asyncio.Event()

    async def __call__(self, job: CronJob, attribution: Any = None, **_origin: Any) -> None:
        self.started.append((job.id, attribution))
        self.changed.set()
        gate = self.hold.get(job.id)
        if gate is not None:
            await gate.wait()
        self.finished.append(job.id)
        self.changed.set()

    def ids(self) -> list[str]:
        return [job_id for job_id, _ in self.started]


async def eventually(predicate, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("timed out waiting for the condition")
        await asyncio.sleep(0.005)


def job(job_id: str, *, sources: list[str] | None = None, gated: bool = True, **fields: Any) -> CronJob:
    run_if = [{"type": "messages", **({"sources": sources} if sources is not None else {})}] if gated else []
    return CronJob(id=job_id, schedule=NEVER, prompt="do it", run_if=run_if, **fields)


@pytest_asyncio.fixture
async def svc(monkeypatch):
    config = MagicMock()
    config.timezone = "UTC"
    config.cron.delivery_debounce_seconds = 0
    config.cron.delivery_min_interval_seconds = 0
    db = AsyncMock()
    mock_system_principal(db)
    service = CronService(config, AsyncMock(), db)
    runs = Runs()
    monkeypatch.setattr(service, "_run_job_inner", runs)
    service.scheduler.start(paused=True)
    service.runs = runs
    try:
        yield service
    finally:
        if service.scheduler.running:
            await service.stop()


def install(service: CronService, *jobs: CronJob, runners: list[FakeRunner] | None = None) -> None:
    service._jobs = list(jobs)
    for item in jobs:
        if item.enabled:
            service.scheduler.add_job(
                service._run_job_wrapper, CronTrigger.from_crontab(NEVER), args=[item], id=item.id,
            )
    service._source_runners = runners if runners is not None else [FakeRunner()]


class TestDrain:
    async def test_the_runner_drains_at_once(self, svc):
        runner = FakeRunner()
        install(svc, runners=[runner])

        await svc.on_source_delivered("github")

        assert runner.runs == 1
        svc.db.log_cron_start.assert_awaited()
        assert svc.db.log_cron_start.await_args.args[0] == "source:github"

    async def test_deliveries_during_a_drain_make_it_run_once_more(self, svc):
        runner = FakeRunner()
        runner.hold = asyncio.Event()
        install(svc, runners=[runner])

        first = asyncio.create_task(svc.on_source_delivered("github"))
        await runner.started.wait()
        for _ in range(3):
            await svc.on_source_delivered("github")  # returns at once
        runner.hold.set()
        await first

        assert runner.runs == 2

    async def test_a_run_in_progress_is_waited_for(self, svc):
        runner = FakeRunner()
        runner.hold = asyncio.Event()
        install(svc, runners=[runner])
        scheduled = asyncio.create_task(runner.run())
        await runner.started.wait()

        delivered = asyncio.create_task(svc.on_source_delivered("github"))
        await asyncio.sleep(0.05)
        assert not delivered.done()
        runner.hold.set()
        await asyncio.gather(scheduled, delivered)

        assert runner.runs == 2

    async def test_the_jobs_wait_for_a_run_that_took_the_runner_first(self, svc):
        """The delivery's run logs its start before it runs. A scheduled fire
        or a manual sync that takes the runner meanwhile leaves the delivery's
        run nothing to do, and the records are in only once that run ends."""
        runner = FakeRunner()
        runner.hold = asyncio.Event()
        install(svc, job("pr-monitor", sources=["github"]), runners=[runner])
        others: list[asyncio.Task] = []

        async def log_cron_start(job_id, **kwargs):
            if job_id == "source:github" and not others:
                others.append(asyncio.create_task(runner.run()))
                await runner.started.wait()
            return 1

        svc.db.log_cron_start = log_cron_start
        delivered = asyncio.create_task(svc.on_source_delivered("github"))
        await runner.started.wait()
        await asyncio.sleep(0.05)

        assert svc.runs.started == []
        assert not delivered.done()
        runner.hold.set()
        await asyncio.gather(delivered, *others)
        await eventually(lambda: svc.runs.finished == ["pr-monitor"])
        assert runner.runs == 1

    async def test_a_scheduled_fire_of_the_runner_is_skipped_while_it_drains(self, svc):
        """The drain is a run of the source runner for delivered records, so
        the runner's own fire meanwhile is skipped like that of a job."""
        runner = FakeRunner()
        runner.hold = asyncio.Event()
        install(svc, runners=[runner])
        drained = asyncio.create_task(svc.on_source_delivered("github"))
        await runner.started.wait()

        await svc._run_source_wrapper(runner)

        assert svc.db.log_cron_start.await_count == 1
        runner.hold.set()
        await drained
        assert runner.runs == 1

    async def test_a_source_without_a_runner_runs_nothing(self, svc):
        install(svc, job("pr-monitor", sources=["github"]), runners=[FakeRunner("gmail:me@example.net")])

        await svc.on_source_delivered("github")
        await asyncio.sleep(0.05)

        assert svc.runs.started == []
        assert svc._delivery_tasks == {}

    async def test_a_stopped_service_runs_nothing(self, svc):
        runner = FakeRunner()
        install(svc, job("pr-monitor", sources=["github"]), runners=[runner])
        await svc.stop()
        await asyncio.sleep(0)  # the scheduler applies its shutdown on the loop

        await svc.on_source_delivered("github")

        assert runner.runs == 0


class TestJobs:
    async def test_only_jobs_gated_on_the_source_or_on_any_source_run(self, svc):
        unscheduled = job("broken-schedule", sources=["github"])
        install(
            svc,
            job("pr-monitor", sources=["github", "gmail"]),
            job("inbox", sources=None),
            job("mail", sources=["gmail"]),
            job("briefing", gated=False),
            job("paused", sources=["github"], enabled=False),
        )
        svc._jobs.append(unscheduled)

        await svc.on_source_delivered("github")

        await eventually(lambda: len(svc.runs.finished) == 2)
        await asyncio.sleep(0.05)
        assert sorted(svc.runs.ids()) == ["inbox", "pr-monitor"]
        assert all(attribution is None for _, attribution in svc.runs.started)

    async def test_a_burst_within_the_debounce_window_is_one_run(self, svc):
        svc.config.cron.delivery_debounce_seconds = 1
        install(svc, job("pr-monitor", sources=["github"]))

        for _ in range(3):
            await svc.on_source_delivered("github")
            await asyncio.sleep(0.1)
        assert svc.runs.started == []

        await eventually(lambda: svc.runs.finished == ["pr-monitor"])
        await asyncio.sleep(0.2)
        assert svc.runs.ids() == ["pr-monitor"]

    async def test_a_delivery_after_the_run_started_gets_a_run_of_its_own(self, svc):
        install(svc, job("pr-monitor", sources=["github"]))
        svc.runs.hold["pr-monitor"] = asyncio.Event()

        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])
        await svc.on_source_delivered("github")
        assert "pr-monitor" in svc._delivery_tasks
        svc.runs.hold["pr-monitor"].set()

        await eventually(lambda: svc.runs.finished == ["pr-monitor", "pr-monitor"])

    async def test_the_delivery_run_waits_for_a_run_in_flight(self, svc):
        monitor = job("pr-monitor", sources=["github"])
        install(svc, monitor)
        svc.runs.hold["pr-monitor"] = asyncio.Event()
        scheduled = asyncio.create_task(svc._run_job_wrapper(monitor))
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])

        await svc.on_source_delivered("github")
        await asyncio.sleep(0.05)
        assert len(svc.runs.started) == 1
        svc.runs.hold["pr-monitor"].set()
        await scheduled

        await eventually(lambda: svc.runs.finished == ["pr-monitor", "pr-monitor"])

    async def test_a_fire_of_its_own_is_skipped_while_a_delivery_run_goes_on(self, svc):
        monitor = job("pr-monitor", sources=["github"])
        install(svc, monitor)
        svc.runs.hold["pr-monitor"] = asyncio.Event()
        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])

        await asyncio.wait_for(svc._run_job_wrapper(monitor), timeout=1)
        assert svc.runs.ids() == ["pr-monitor"]

        person = attribution_for(FAKE_SYSTEM_ACTOR)
        manual = asyncio.create_task(svc.run_job("pr-monitor", attribution=person))
        await eventually(lambda: len(svc.runs.started) == 2)
        svc.runs.hold["pr-monitor"].set()
        await manual
        await eventually(lambda: len(svc.runs.finished) == 2)
        assert svc.runs.started[1] == ("pr-monitor", person)

    async def test_a_run_by_hand_starts_while_a_delivery_run_goes_on(self, svc):
        """How a run was started decides, not who started it: a run by hand
        always starts, also one without a person's attribution."""
        install(svc, job("pr-monitor", sources=["github"]))
        svc.runs.hold["pr-monitor"] = asyncio.Event()
        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])

        by_hand = asyncio.create_task(svc.run_job("pr-monitor"))
        await eventually(lambda: len(svc.runs.started) == 2)
        svc.runs.hold["pr-monitor"].set()
        await by_hand

        assert svc.runs.started[1] == ("pr-monitor", None)

    async def test_a_catch_up_is_skipped_while_a_delivery_run_goes_on(self, svc):
        """A catch-up stands in for a fire that was missed, so it does not
        start on top of any run of its job, a delivery run included, and
        whether or not the job has ``lock``."""
        monitor = job("pr-monitor", sources=["github"], lock=True)
        install(svc, monitor)
        svc.runs.hold["pr-monitor"] = asyncio.Event()
        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])

        await asyncio.wait_for(svc._run_job_wrapper(monitor, origin="catchup"), timeout=1)

        assert svc.runs.ids() == ["pr-monitor"]
        svc.runs.hold["pr-monitor"].set()
        await eventually(lambda: svc.runs.finished == ["pr-monitor"])

    async def test_a_delivery_run_counts_for_a_catch_up_queued_before_it(self, svc):
        """A catch-up does not run a job that has run since it was queued."""
        install(svc, job("pr-monitor", sources=["github"]))
        queued = svc._runs.started("pr-monitor")

        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.finished == ["pr-monitor"])

        assert svc._catch_up_run("pr-monitor", queued) is None

    async def test_a_locked_job_waits_for_the_delivery_run_instead(self, svc):
        monitor = job("pr-monitor", sources=["github"], lock=True)
        install(svc, monitor)
        svc.runs.hold["pr-monitor"] = asyncio.Event()
        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])

        scheduled = asyncio.create_task(svc._run_job_wrapper(monitor))
        await asyncio.sleep(0.05)
        assert len(svc.runs.started) == 1
        svc.runs.hold["pr-monitor"].set()
        await scheduled

        assert svc.runs.finished == ["pr-monitor", "pr-monitor"]

    @pytest.mark.parametrize(("started_ago", "scheduled_in", "runs"), [
        (10 * 60, 5 * 60, False),   # the schedule runs the job within the interval
        (10 * 60, 25 * 60, True),   # its next run comes after the interval ends
        (10 * 60, None, True),      # no scheduled run is forecast to happen
        (31 * 60, 5 * 60, True),    # the interval has passed
        (None, 5 * 60, True),       # the job never ran
        (-10 * 60, 5 * 60, True),   # the last run lies in the future: the clock was set back
        # A schedule that fires every interval, at a fraction of a second: the
        # run log keeps the start of the last run in whole seconds.
        (10 * 60, 20 * 60 + 0.5, False),
    ])
    async def test_a_delivery_is_left_to_a_scheduled_run_within_the_minimum_interval(
        self, svc, monkeypatch, started_ago, scheduled_in, runs,
    ):
        svc.config.cron.delivery_min_interval_seconds = 30 * 60
        now = datetime.now(UTC).replace(microsecond=0)
        started_at = None
        if started_ago is not None:
            started_at = (now - timedelta(seconds=started_ago)).strftime("%Y-%m-%d %H:%M:%S")
        svc.db.get_last_cron_start = AsyncMock(return_value=started_at)
        runs_at = None if scheduled_in is None else now + timedelta(seconds=scheduled_in)
        forecast = _Forecast("cron", runs_at, runs=runs_at is not None, runs_at=runs_at)
        monkeypatch.setattr(svc, "_forecast_job", AsyncMock(return_value=forecast))
        install(svc, job("pr-monitor", sources=["github"]))

        await svc.on_source_delivered("github")
        await eventually(lambda: not svc._delivery_tasks and not svc._delivery_started)

        assert svc.runs.ids() == (["pr-monitor"] if runs else [])

    async def test_a_run_that_starts_while_the_run_log_is_read_is_waited_for(self, svc):
        """Reading the run log takes a moment. The delivery does not run on
        top of a scheduled run that starts in it: it waits for that run and
        reads the log again."""
        svc.config.cron.delivery_min_interval_seconds = 30 * 60
        monitor = job("pr-monitor", sources=["github"])
        install(svc, monitor)
        svc.runs.hold["pr-monitor"] = asyncio.Event()
        scheduled: list[asyncio.Task] = []

        async def get_last_cron_start(job_id):
            if not scheduled:
                scheduled.append(asyncio.create_task(svc._run_job_wrapper(monitor)))
                await eventually(lambda: svc.runs.ids() == ["pr-monitor"])
            return None

        svc.db.get_last_cron_start = get_last_cron_start
        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])
        await asyncio.sleep(0.05)
        assert len(svc.runs.started) == 1
        svc.runs.hold["pr-monitor"].set()

        await eventually(lambda: svc.runs.finished == ["pr-monitor", "pr-monitor"])

    async def test_a_job_removed_by_a_reload_before_its_run_is_not_run(self, svc):
        svc.config.cron.delivery_debounce_seconds = 1
        install(svc, job("pr-monitor", sources=["github"]))
        await svc.on_source_delivered("github")

        svc._jobs = []
        await asyncio.sleep(1.2)

        assert svc.runs.started == []
        assert svc._delivery_tasks == {}

    async def test_stop_cancels_the_pending_runs(self, svc):
        svc.config.cron.delivery_debounce_seconds = 600
        install(svc, job("pr-monitor", sources=["github"]))
        await svc.on_source_delivered("github")
        task = svc._delivery_tasks["pr-monitor"]

        await svc.stop()
        await asyncio.sleep(0)

        assert task.cancelled()
        assert svc.runs.started == []

    async def test_stop_cancels_a_run_that_has_started(self, svc):
        install(svc, job("pr-monitor", sources=["github"]))
        svc.runs.hold["pr-monitor"] = asyncio.Event()
        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])
        assert svc._delivery_tasks == {}

        await svc.stop()
        svc.runs.hold["pr-monitor"].set()
        await asyncio.sleep(0.05)

        assert svc.runs.finished == []
        assert svc._delivery_started == set()

    async def test_a_drain_that_ends_while_stop_winds_down_starts_no_run(self, svc, monkeypatch):
        """stop() waits for the runs it cancels, with the scheduler still up.
        A drain that ends meanwhile must not start another run."""
        runner = FakeRunner()
        install(svc, job("pr-monitor", sources=["github"]), runners=[runner])
        started: list[str] = []

        async def winding_down(job: CronJob, attribution: Any = None, **_origin: Any) -> None:
            started.append(job.id)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                runner.hold.set()  # the next delivery's drain ends now
                await asyncio.sleep(0.05)
                raise

        monkeypatch.setattr(svc, "_run_job_inner", winding_down)
        await svc.on_source_delivered("github")
        await eventually(lambda: started == ["pr-monitor"])
        runner.hold = asyncio.Event()
        runner.started.clear()
        delivered = asyncio.create_task(svc.on_source_delivered("github"))
        await runner.started.wait()

        await svc.stop()
        await asyncio.wait_for(delivered, timeout=5)
        await asyncio.sleep(0.05)

        assert started == ["pr-monitor"]
        assert svc._delivery_tasks == {}

    async def test_schedule_listeners_hear_of_the_drain_and_the_run(self, svc):
        install(svc, job("pr-monitor", sources=["github"]))
        heard: list[int] = []
        svc.add_schedule_listener(lambda: heard.append(1))

        await svc.on_source_delivered("github")
        await eventually(lambda: svc.runs.finished == ["pr-monitor"])

        assert len(heard) >= 2

    @pytest.mark.parametrize(("value", "expected"), [
        ("soon", 60.0), (None, 60.0), (True, 60.0), (900, 600.0), (-1, 0.0), (5, 5.0),
    ])
    async def test_the_debounce_is_held_within_its_range(self, svc, value, expected):
        svc.config.cron.delivery_debounce_seconds = value

        assert svc._delivery_debounce() == expected

    @pytest.mark.parametrize(("value", "expected"), [
        ("soon", 1800.0), (None, 1800.0), (True, 1800.0), (-1, 0.0), (0, 0.0), (7200, 7200.0),
        (90000, 21600.0),
    ])
    async def test_the_minimum_interval_is_held_within_its_range(self, svc, value, expected):
        svc.config.cron.delivery_min_interval_seconds = value

        assert svc._delivery_min_interval() == expected


async def test_source_reloads_keep_the_github_mode_the_service_started_with():
    """The repository watch keeps it too: GitHub is hosted as a whole."""
    config = NerveConfig()
    config.sync.github.mode = "hosted"
    config.sync.github_repos.enabled = True
    config.sync.github_repos.repos = ["acme/widgets"]
    service = CronService(config, AsyncMock(), MagicMock())
    service.scheduler.start(paused=True)
    try:
        service._register_source_runners()
        config.sync.github.mode = "poll"

        await service.reload_sources()

        (runner,) = [r for r in service._source_runners if r.job_id == "source:github"]
        assert isinstance(runner.source, HostedGitHubSource)
        (watch,) = [r for r in service._source_runners if r.job_id == "source:github_repos"]
        assert isinstance(watch.source, HostedGitHubSource)
        assert watch.source.source_name == "github_repos"
    finally:
        await service.stop()


async def test_a_service_started_in_poll_mode_keeps_polling():
    config = NerveConfig()
    config.sync.github_repos.enabled = True
    config.sync.github_repos.repos = ["acme/widgets"]
    service = CronService(config, AsyncMock(), MagicMock())
    service.scheduler.start(paused=True)
    try:
        config.sync.github.mode = "hosted"

        await service.reload_sources()

        (runner,) = [r for r in service._source_runners if r.job_id == "source:github"]
        assert isinstance(runner.source, GitHubSource)
        (watch,) = [r for r in service._source_runners if r.job_id == "source:github_repos"]
        assert isinstance(watch.source, GitHubReposSource)
    finally:
        await service.stop()


@pytest.mark.parametrize(("scheduled_in", "cursor_expires_in", "left"), [
    (timedelta(minutes=10), timedelta(days=1), True),
    (timedelta(hours=12), timedelta(days=1), False),  # the schedule comes after the interval
    (timedelta(minutes=10), timedelta(minutes=5), False),  # that run would find nothing
])
async def test_records_are_left_only_to_a_scheduled_run_that_will_read_them(
    db, scheduled_in, cursor_expires_in, left,
):
    """The run log, the gates' forecast and the scheduler as they are. A job
    that ran a moment ago has an unread record. The record is left to the
    job's schedule only when that runs the job within the interval and the
    consumer's cursor is still live then: an expired cursor starts again at
    the newest message, so that run would not see the record."""
    service = CronService(NerveConfig(), AsyncMock(), db)
    service.scheduler.start(paused=True)
    try:
        # A crontab from the clock: every hour at the minute that is ten
        # minutes away, or every day at the time that is twelve hours away.
        at = datetime.now(service.timezone) + scheduled_in
        hour = "*" if scheduled_in < timedelta(hours=1) else at.hour
        schedule = f"{at.minute} {hour} * * *"
        monitor = job("pr-monitor", sources=["github"])
        service._jobs = [monitor]
        service.scheduler.add_job(
            service._run_job_wrapper, CronTrigger.from_crontab(schedule, timezone=service.timezone),
            args=[monitor], id=monitor.id,
        )
        await _read_up_to_date(db, "inbox", "github", cursor_expires_in)
        await db.insert_source_messages([_message("1")], "github")
        await db.log_cron_start("pr-monitor")

        assert (await service._left_to_schedule("pr-monitor") is not None) is left
    finally:
        await service.stop()


async def test_the_last_start_of_a_job_is_its_latest_run_that_started(db):
    """A run that is still going counts, a missed run never started, and the
    time reads as the wall clock time of the start."""
    assert await db.get_last_cron_start("pr-monitor") is None

    await db.log_cron_start("pr-monitor")
    await db.log_cron_missed("pr-monitor", "2099-01-01 00:00:00")
    await db.log_cron_start("mail-triage")
    started_at = await db.get_last_cron_start("pr-monitor")

    assert abs((datetime.now(UTC) - _parse_timestamp(started_at)).total_seconds()) < 60


class TestKeepsTheMachineAwake:
    """The window before a delivery run is not on the schedule, so a platform
    that parks an idle machine is told to keep it up: by a keep-awake lease."""

    async def test_the_lease_is_held_from_the_delivery_to_the_end_of_the_run(self, svc):
        svc.config.cron.delivery_debounce_seconds = 1
        install(svc, job("pr-monitor", sources=["github"]))
        release = svc.runs.hold["pr-monitor"] = asyncio.Event()

        await svc.on_source_delivered("github")

        await eventually(lambda: LEASE_DELIVERY in held_leases())
        assert svc.runs.ids() == []  # still in the window
        await eventually(lambda: svc.runs.ids() == ["pr-monitor"])
        assert LEASE_DELIVERY in held_leases()  # and while the job runs
        release.set()
        await eventually(lambda: LEASE_DELIVERY not in held_leases())

    async def test_a_run_that_never_starts_gives_the_lease_back(self, svc):
        svc.config.cron.delivery_debounce_seconds = 600
        install(svc, job("pr-monitor", sources=["github"]))

        await svc.on_source_delivered("github")
        await eventually(lambda: LEASE_DELIVERY in held_leases())
        await svc.stop()

        assert LEASE_DELIVERY not in held_leases()
        assert svc.runs.ids() == []


@pytest_asyncio.fixture
async def real(db):
    """A service on the real database with its scheduler paused, and a real
    runner of one source, wired as a start or a sources reload wires it."""
    service = CronService(NerveConfig(), AsyncMock(), db)
    service.scheduler.start(paused=True)
    service.source = _FixedSource([])
    service.runner = SourceRunner(service.source, db)
    service._source_runners = [service.runner]
    service._wire_source_runners(service._source_runners)
    try:
        yield service
    finally:
        await service.stop()


def schedule(service: CronService, job_id: str, *, enabled: bool = True) -> CronJob:
    """Put a job on the schedule whose gate names the source, as a start, a
    reload or the switch in the web UI does."""
    item = CronJob(
        id=job_id, schedule=NEVER, prompt="do it", enabled=enabled,
        run_if=[{"type": "messages", "sources": [SOURCE_NAME], "consumer": job_id}],
    )
    service._jobs = [*service._jobs, item]
    if enabled:
        service.scheduler.add_job(
            service._run_job_wrapper, CronTrigger.from_crontab(NEVER), args=[item], id=item.id,
        )
    return item


async def store(service: CronService, record_id: str) -> int:
    """A run of the source that stores one record; the newest rowid after it."""
    service.source.records = [_record(record_id)]
    result = await service.runner.run()
    assert result.error is None and result.records_ingested == 1
    return await service.db.get_source_max_rowid(SOURCE_NAME)


async def unread(service: CronService, item: CronJob) -> bool:
    """What the check of the run that a delivery starts answers."""
    return await item.gates[0].is_satisfied(service._gate_context(item))


async def test_a_job_on_the_schedule_hears_of_the_first_record(real):
    """The check of the run that a record's delivery starts comes after the
    record, and a check starts a missing cursor at the newest record. The
    cursor of a job on the schedule is started before the source stores the
    record. A job that is not on the schedule gets none."""
    monitor = schedule(real, "ci-failures")
    off = schedule(real, "off", enabled=False)

    await store(real, "a")

    assert await unread(real, monitor) is True
    assert await unread(real, off) is False


async def test_a_job_switched_on_later_hears_of_the_next_record(real):
    """However it came onto the schedule: the jobs are read when the source
    runs. What the source stored before stays read."""
    first = await store(real, "a")
    late = schedule(real, "late")

    await store(real, "b")

    assert await real.db.peek_consumer_cursor("late", SOURCE_NAME) == first
    assert await unread(real, late) is True


class _TwoBatches(Source):
    """One run, two batches; ``between`` is called before the second is fetched."""

    source_name = SOURCE_NAME

    def __init__(self, between) -> None:
        self.between = between
        self.fetches = 0

    async def fetch(self, cursor: str | None, limit: int = 100) -> FetchResult:
        self.fetches += 1
        if self.fetches == 1:
            return FetchResult(records=[_record("a")], next_cursor="1", has_more=True)
        self.between()
        return FetchResult(records=[_record("b")], next_cursor="2")


async def test_a_job_switched_on_during_a_run_hears_of_what_is_stored_after_it(real):
    """A long drain stores batch after batch. The cursors are made live before
    each batch, not once before the run."""
    late: list[CronJob] = []
    real.runner.source = _TwoBatches(lambda: late.append(schedule(real, "late")))

    result = await real.runner.run()

    assert result.error is None and result.records_ingested == 2
    newest = await real.db.get_source_max_rowid(SOURCE_NAME)
    assert await real.db.peek_consumer_cursor("late", SOURCE_NAME) == newest - 1
    assert await unread(real, late[0]) is True


async def test_a_cursor_that_expired_in_a_quiet_spell_starts_again_before_the_next_record(real):
    """Nothing checks the gate of a job whose runs are forecast to be skipped
    on a machine that is parked while idle, so its cursor expires in a quiet
    spell longer than the TTL. The check after the next record would start
    the cursor past that record."""
    monitor = schedule(real, "ci-failures")
    first = await store(real, "a")
    await _read_up_to_date(real.db, "ci-failures", SOURCE_NAME, timedelta(hours=-1))

    await store(real, "b")

    assert await real.db.peek_consumer_cursor("ci-failures", SOURCE_NAME) == first
    assert await unread(real, monitor) is True


async def test_a_started_cursor_lives_as_long_as_the_setting_says(real, monkeypatch):
    monkeypatch.setattr("nerve.cron.gates._consumer_cursor_ttl_days", lambda: 3)
    schedule(real, "ci-failures")

    await store(real, "a")

    left = await _expiry(real.db, "ci-failures", SOURCE_NAME) - datetime.now(UTC)
    assert timedelta(days=2, hours=23) < left <= timedelta(days=3)


async def test_a_live_cursor_is_renewed_and_keeps_its_place(real):
    """So it cannot expire between the source's run and the check of the run
    that the delivery starts."""
    monitor = schedule(real, "ci-failures")
    first = await store(real, "a")
    await _read_up_to_date(real.db, "ci-failures", SOURCE_NAME, timedelta(minutes=1))

    await store(real, "b")

    assert await real.db.peek_consumer_cursor("ci-failures", SOURCE_NAME) == first
    assert await _expiry(real.db, "ci-failures", SOURCE_NAME) > datetime.now(UTC) + timedelta(days=1)
    assert await unread(real, monitor) is True

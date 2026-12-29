"""The activity reporter and the platform's local activity socket.

A fake socket — an HTTP/1.1 server on a Unix socket, in the test's event loop —
answers like the real one and records every request, so each test reads exactly
what the reporter sent.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import os
import re
import shutil
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
import pytest_asyncio

import nerve.config
from nerve.agent.sessions import SessionManager
from nerve.config import NerveConfig, PlatformConfig
from nerve.cron.service import (
    FailingJob,
    FinishedRun,
    JobHealth,
    ScheduledJob,
    ScheduledTick,
)
from nerve.platform import activity
from nerve.platform.activity import (
    LEASE_BACKGROUND,
    LEASE_BACKUP,
    LEASE_CONFIG_SYNC,
    LEASE_MEMORIZE,
    MAX_FAILING_JOBS,
    MAX_JOB_RUNS,
    MAX_LISTED_JOBS,
    ActivityReporter,
    activity_socket_present,
    keep_awake,
    next_task_name,
    scheduled_jobs_summary,
)

# --------------------------------------------------------------------------- #
#  The fake socket                                                            #
# --------------------------------------------------------------------------- #


# What the socket takes as the next task's name; anything else refuses the report.
_TASK_NAME = re.compile(r"[A-Za-z0-9._:-]{0,64}")


@dataclass
class Recorded:
    method: str
    path: str
    body: Any
    at: float


class FakeActivitySocket:
    """Answers like the platform's local activity socket; records requests."""

    def __init__(self, path: str) -> None:
        self.path = path
        self.requests: list[Recorded] = []
        # "METHOD /path" -> status to answer instead of 200.
        self.status: dict[str, int] = {}
        # Body keys answered with 400, as a socket that predates them does.
        self.unknown_fields: set[str] = set()
        # "METHOD /path" -> seconds to wait before answering.
        self.delays: dict[str, float] = {}
        self._server: asyncio.AbstractServer | None = None
        self._connections: set[asyncio.StreamWriter] = set()
        # Set whenever a request arrives (see wait_for_request).
        self._arrived = asyncio.Event()

    async def start(self) -> None:
        self._server = await asyncio.start_unix_server(self._serve, path=self.path)

    async def close(self) -> None:
        """Stop listening and drop open connections, as a restarting socket does."""
        if self._server is not None:
            self._server.close()
            for writer in list(self._connections):
                writer.close()
            await self._server.wait_closed()
            self._server = None
        if os.path.exists(self.path):
            os.unlink(self.path)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        loop = asyncio.get_running_loop()
        self._connections.add(writer)
        try:
            while True:
                line = await reader.readline()
                if not line:
                    return
                method, target, _version = line.decode("latin-1").split(" ", 2)
                headers: dict[str, str] = {}
                while True:
                    header = await reader.readline()
                    if header in (b"\r\n", b"\n", b""):
                        break
                    name, _, value = header.decode("latin-1").partition(":")
                    headers[name.strip().lower()] = value.strip()
                length = int(headers.get("content-length") or 0)
                raw = await reader.readexactly(length) if length else b""
                body = json.loads(raw) if raw else None
                self.requests.append(Recorded(method, target, body, loop.time()))
                self._arrived.set()
                delay = self.delays.get(f"{method} {target}")
                if delay:
                    await asyncio.sleep(delay)
                status, payload = self._answer(method, target, body)
                data = json.dumps(payload).encode()
                writer.write(
                    f"HTTP/1.1 {status} Answer\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(data)}\r\n\r\n".encode() + data
                )
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self._connections.discard(writer)
            writer.close()

    def _answer(self, method: str, target: str, body: Any) -> tuple[int, dict]:
        status = self.status.get(f"{method} {target}")
        if status is not None and status >= 400:
            return status, {"error": "not_found" if status == 404 else "invalid_request"}
        if isinstance(body, dict) and self.unknown_fields & body.keys():
            return 400, {"error": "invalid_request"}
        if target == "/v1/activity" and not _TASK_NAME.fullmatch(
            (body or {}).get("nextScheduledName") or "",
        ):
            return 400, {"error": "invalid_name"}  # the whole report is refused
        if method == "POST" and target == "/v1/leases":
            return 200, {"name": body["name"], "expiresAt": "2030-01-01T00:00:00Z"}
        return 200, {"ok": True}

    # -- reading what was sent ------------------------------------------ #

    def reports(self) -> list[dict]:
        return [r.body for r in self.requests if (r.method, r.path) == ("POST", "/v1/activity")]

    def report_times(self) -> list[float]:
        return [r.at for r in self.requests if (r.method, r.path) == ("POST", "/v1/activity")]

    def lease_calls(self) -> list[tuple[str, str, Any]]:
        return [(r.method, r.path, r.body) for r in self.requests if r.path.startswith("/v1/leases")]

    async def wait_for(self, predicate: Callable[[], bool], timeout: float = 3.0) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while not predicate():
            if loop.time() > deadline:
                raise AssertionError(f"timed out; requests so far: {self.requests}")
            await asyncio.sleep(0.01)

    async def wait_for_request(self, predicate: Callable[[], bool], timeout: float) -> None:
        """Like :meth:`wait_for`, without polling: the event loop sleeps until
        a request arrives, so nothing but the work under test wakes it."""
        try:
            async with asyncio.timeout(timeout):
                while not predicate():
                    self._arrived.clear()
                    await self._arrived.wait()
        except TimeoutError:
            raise AssertionError(f"timed out; requests so far: {self.requests}") from None


# --------------------------------------------------------------------------- #
#  Doubles for what the reporter reads                                        #
# --------------------------------------------------------------------------- #


class FakeAgents:
    """The agent registry's live view: whether any background agent lives."""

    def __init__(self) -> None:
        self.alive = False
        self.listeners: list[Callable[[], None]] = []

    def any_live(self) -> bool:
        return self.alive

    def add_live_listener(self, callback: Callable[[], None]) -> None:
        self.listeners.append(callback)

    def remove_live_listener(self, callback: Callable[[], None]) -> None:
        self.listeners.remove(callback)

    def set_alive(self, alive: bool) -> None:
        self.alive = alive
        for callback in self.listeners:
            callback()


class FakeEngine:
    def __init__(self, agents: FakeAgents | None = None) -> None:
        # The real running-turn bookkeeping, listeners included.
        self.sessions = SessionManager(db=None)
        if agents is not None:
            self.agents = agents


class FakeDb:
    def __init__(self) -> None:
        self.runs: list[dict] = []

    async def get_active_workflow_runs(self) -> list[dict]:
        return list(self.runs)


def tick(at: datetime, name: str, kind: str = "cron") -> ScheduledTick:
    return ScheduledTick(at=at, name=name, kind=kind)


class FakeCron:
    """The cron service's schedule surface, with settable answers."""

    def __init__(self, tick: ScheduledTick | None = None, health: JobHealth | None = None) -> None:
        self.tick = tick
        self.listeners: list[Callable[[], Any]] = []
        self.fail = False
        # Forecasts asked for so far.
        self.calls = 0
        # While set to an event, a forecast does not finish before it is set.
        self.hold: asyncio.Event | None = None
        # What job_health answers, how often it was asked, and, while set
        # to an event, a read that does not finish before it is set.
        self.health = health or JobHealth(running=True, total=0, failing=())
        self.health_calls = 0
        self.health_hold: asyncio.Event | None = None
        self.health_fail = False
        # The same for scheduled_jobs.
        self.jobs: tuple[ScheduledJob, ...] = ()
        self.jobs_calls = 0
        self.jobs_hold: asyncio.Event | None = None
        self.jobs_fail = False

    async def job_health(self) -> JobHealth:
        self.health_calls += 1
        if self.health_hold is not None:
            await self.health_hold.wait()
        if self.health_fail:
            raise RuntimeError("database broke")
        return self.health

    async def scheduled_jobs(self, max_runs: int) -> tuple[ScheduledJob, ...]:
        assert max_runs == MAX_JOB_RUNS
        self.jobs_calls += 1
        if self.jobs_hold is not None:
            await self.jobs_hold.wait()
        if self.jobs_fail:
            raise RuntimeError("database broke")
        return self.jobs

    async def next_scheduled(self, now: datetime | None = None, horizon: timedelta | None = None):
        self.calls += 1
        if self.hold is not None:
            await self.hold.wait()
        if self.fail:
            raise RuntimeError("forecast broke")
        return self.tick

    def add_schedule_listener(self, callback: Callable[[], Any]) -> None:
        self.listeners.append(callback)

    def remove_schedule_listener(self, callback: Callable[[], Any]) -> None:
        self.listeners.remove(callback)

    def changed(self) -> None:
        for callback in list(self.listeners):
            callback()


class FakeWorkflowRuns:
    def __init__(self) -> None:
        self.listeners: list[Callable] = []

    def add_completion_listener(self, callback: Callable) -> None:
        self.listeners.append(callback)

    def remove_completion_listener(self, callback: Callable) -> None:
        self.listeners.remove(callback)


@pytest.fixture
def socket_path():
    # A Unix socket path must stay short (about 104 bytes on macOS), which a
    # pytest tmp_path does not.
    directory = tempfile.mkdtemp(prefix="nact-", dir="/tmp" if os.path.isdir("/tmp") else None)
    yield os.path.join(directory, "activity.sock")
    shutil.rmtree(directory, ignore_errors=True)


@pytest_asyncio.fixture
async def fake_socket(socket_path):
    server = FakeActivitySocket(socket_path)
    await server.start()
    yield server
    await server.close()


def make_reporter(
    socket_path: str,
    *,
    engine: FakeEngine | None = None,
    db: FakeDb | None = None,
    cron: Any = None,
    connections: Callable[[], int] | None = None,
    interval: float = 300,
    lease_ttl: int = 120,
) -> ActivityReporter:
    config = NerveConfig()
    config.platform = PlatformConfig(activity_socket=socket_path)
    reporter = ActivityReporter(
        config, engine or FakeEngine(), db or FakeDb(), cron,
        connection_count=connections,
    )
    # Faster than the settings allow, so the tests take seconds.
    reporter.interval = interval
    reporter.lease_ttl = lease_ttl
    return reporter


@pytest_asyncio.fixture
async def reporters():
    """Stops every reporter a test started, even when the test fails."""
    started: list[ActivityReporter] = []
    yield started
    for reporter in started:
        await reporter.stop()


async def started(reporters: list, reporter: ActivityReporter) -> ActivityReporter:
    assert await reporter.start() is True
    reporters.append(reporter)
    return reporter


# --------------------------------------------------------------------------- #
#  Inert unless the socket exists                                             #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_absent_socket_leaves_the_reporter_inert(socket_path, caplog):
    engine = FakeEngine()
    reporter = make_reporter(socket_path, engine=engine, cron=FakeCron())

    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        assert await reporter.start() is False

    assert not reporter.active
    assert engine.sessions._running_listeners == ()  # nothing subscribed
    assert any("is not present" in r.getMessage() for r in caplog.records)
    reporter.notify()  # a no-op, not an error
    engine.sessions.mark_running("s1")
    with keep_awake(LEASE_BACKUP):
        pass
    await reporter.stop()


@pytest.mark.asyncio
async def test_an_empty_socket_setting_switches_reporting_off(caplog):
    reporter = make_reporter("")
    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        assert await reporter.start() is False
    assert any("reporting is off" in r.getMessage() for r in caplog.records)
    await reporter.stop()


def test_a_file_that_is_not_a_socket_is_not_present(socket_path):
    with open(socket_path, "w") as fh:
        fh.write("not a socket")
    assert activity_socket_present(socket_path) is False
    assert activity_socket_present("") is False
    assert activity_socket_present(socket_path + ".missing") is False


@pytest.mark.asyncio
async def test_a_listening_socket_is_present(fake_socket):
    assert activity_socket_present(fake_socket.path) is True


# --------------------------------------------------------------------------- #
#  The activity report                                                        #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_first_report_goes_out_at_start(fake_socket, reporters, caplog):
    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        await started(reporters, make_reporter(fake_socket.path))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    assert fake_socket.reports()[0] == {
        "runningTurns": 0,
        "activeSessions": 0,
        "nextScheduledAt": None,
        "nextScheduledName": None,
        # No cron service: the scheduler did not start.
        "scheduledJobs": {"state": "failed", "total": 0, "failingCount": 0, "failing": []},
    }
    assert any(
        "Reporting activity to the platform's local activity socket" in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
async def test_running_turns_follow_session_turns(fake_socket, reporters):
    engine = FakeEngine()
    await started(reporters, make_reporter(fake_socket.path, engine=engine))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    def last_turns() -> int:
        return fake_socket.reports()[-1]["runningTurns"]

    engine.sessions.mark_running("web:one")
    await fake_socket.wait_for(lambda: last_turns() == 1)
    engine.sessions.mark_running("cron:two")
    await fake_socket.wait_for(lambda: last_turns() == 2)
    engine.sessions.mark_not_running("web:one")
    engine.sessions.mark_not_running("cron:two")
    await fake_socket.wait_for(lambda: last_turns() == 0)


@pytest.mark.asyncio
async def test_workflow_runs_count_once_each(fake_socket, reporters):
    """A queued run counts; a running run counts once, through its session's
    turn while one runs and on its own while it drains background work."""
    engine, db = FakeEngine(), FakeDb()
    reporter = await started(reporters, make_reporter(fake_socket.path, engine=engine, db=db))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    db.runs = [
        {"id": "wfr-queued", "status": "pending", "session_id": None},
        {"id": "wfr-turn", "status": "running", "session_id": "workflow:wfr-turn"},
        {"id": "wfr-drain", "status": "running", "session_id": "workflow:wfr-drain"},
    ]
    engine.sessions.mark_running("workflow:wfr-turn")
    engine.sessions.mark_running("web:main")
    # web:main + wfr-turn (its session) + wfr-queued + wfr-drain
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 4)

    # A run that finishes is reported through the completion listener.
    runs = FakeWorkflowRuns()
    reporter.watch_workflow_runs(runs)
    db.runs = db.runs[:2]
    await runs.listeners[0]({"id": "wfr-drain", "status": "done"})
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 3)

    await reporter.stop()
    assert runs.listeners == []  # unsubscribed at stop


@pytest.mark.asyncio
async def test_active_sessions_is_the_client_connection_count(fake_socket, reporters):
    connections: list[str] = []
    reporter = await started(
        reporters, make_reporter(fake_socket.path, connections=lambda: len(connections)),
    )
    await fake_socket.wait_for(lambda: fake_socket.reports())

    connections.extend(["a", "b"])
    reporter.notify()
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["activeSessions"] == 2)
    connections.clear()
    reporter.notify()
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["activeSessions"] == 0)


@pytest.mark.asyncio
async def test_next_scheduled_task_is_reported_in_utc(fake_socket, reporters):
    eastern = timezone(timedelta(hours=-4))
    cron = FakeCron(tick(datetime(2026, 10, 21, 23, 0, 0, 750000, tzinfo=eastern), "memory-maintenance"))
    await started(reporters, make_reporter(fake_socket.path, cron=cron))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    report = fake_socket.reports()[0]
    assert report["nextScheduledAt"] == "2026-10-22T03:00:00Z"
    assert report["nextScheduledName"] == "memory-maintenance"

    # The cron service says its schedule changed: a new report follows.
    cron.tick = tick(datetime(2026, 10, 22, 5, 30, tzinfo=UTC), "wakeup:0f3a9c2e", "wakeup")
    cron.changed()
    await fake_socket.wait_for(
        lambda: fake_socket.reports()[-1]["nextScheduledName"] == "wakeup:0f3a9c2e",
    )
    assert fake_socket.reports()[-1]["nextScheduledAt"] == "2026-10-22T05:30:00Z"

    cron.tick = None
    cron.changed()
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["nextScheduledAt"] is None)
    assert fake_socket.reports()[-1]["nextScheduledName"] is None


@pytest.mark.asyncio
async def test_a_failing_forecast_keeps_the_last_known_task(fake_socket, reporters, caplog):
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    await started(reporters, make_reporter(fake_socket.path, cron=cron))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    cron.fail = True
    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        cron.changed()
        await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 2)
    assert cron.calls == 2
    assert fake_socket.reports()[-1]["nextScheduledName"] == "digest"
    # The forecast is the cron service's, not the socket's, and the log says so.
    (failed,) = [r.getMessage() for r in caplog.records if "failed" in r.getMessage()]
    assert failed.startswith("Activity reporter: forecast of the next scheduled task failed")


@pytest.mark.asyncio
async def test_a_task_name_the_socket_would_refuse_is_cleaned_first(fake_socket, reporters):
    """One name the socket refuses would lose the whole report, so the name
    is cleaned before it is sent: other characters become ``_``, cut at 64."""
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "Daily digest (EU)/ü" + "x" * 80))
    await started(reporters, make_reporter(fake_socket.path, cron=cron))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    await asyncio.sleep(0.3)

    (report,) = fake_socket.reports()  # accepted the first time: no retry
    name = report["nextScheduledName"]
    assert name.startswith("Daily_digest__EU___") and len(name) == 64
    assert _TASK_NAME.fullmatch(name)


def test_next_task_names_are_made_acceptable():
    assert next_task_name("source:gmail") == "source:gmail"
    assert next_task_name("daily digest/ü") == "daily_digest__"
    assert next_task_name("x" * 80) == "x" * 64
    assert next_task_name("") is None
    assert next_task_name(None) is None


@pytest.mark.asyncio
async def test_no_cron_service_means_nothing_scheduled(fake_socket, reporters):
    await started(reporters, make_reporter(fake_socket.path, cron=None))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert fake_socket.reports()[0]["nextScheduledAt"] is None


# --------------------------------------------------------------------------- #
#  Promptness and coalescing                                                  #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_turn_start_is_reported_promptly(fake_socket, reporters):
    engine = FakeEngine()
    await started(reporters, make_reporter(fake_socket.path, engine=engine, interval=300))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    await asyncio.sleep(0.3)  # past the coalescing window of the first report

    loop = asyncio.get_running_loop()
    began = loop.time()
    engine.sessions.mark_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 1)
    assert fake_socket.report_times()[-1] - began < 0.2


@pytest.mark.asyncio
async def test_a_turn_start_never_waits_for_a_forecast(fake_socket, reporters):
    """A turn start goes out at once with the last forecast, even while a new
    forecast is under way; the report with the new one follows it."""
    engine = FakeEngine()
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    await started(reporters, make_reporter(fake_socket.path, engine=engine, cron=cron))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    await asyncio.sleep(0.3)  # past the coalescing window of the first report

    cron.hold = asyncio.Event()  # forecasts take until the test lets them finish
    cron.tick = tick(datetime(2026, 10, 22, 5, 0, tzinfo=UTC), "weekly-review")
    cron.changed()
    await fake_socket.wait_for(lambda: cron.calls == 2)

    began = asyncio.get_running_loop().time()
    engine.sessions.mark_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 1)
    assert fake_socket.report_times()[-1] - began < 0.2
    assert fake_socket.reports()[-1]["nextScheduledName"] == "digest"

    cron.hold.set()
    await fake_socket.wait_for(
        lambda: fake_socket.reports()[-1]["nextScheduledName"] == "weekly-review",
    )
    assert fake_socket.reports()[-1]["runningTurns"] == 1


@pytest.mark.asyncio
async def test_every_report_but_a_turn_start_forecasts_again(fake_socket, reporters):
    """A turn start goes out with the last forecast. A client connecting, the
    end of a turn (which may have scheduled a wakeup) and a schedule change
    each forecast again."""
    engine = FakeEngine()
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    connections: list[str] = []
    reporter = await started(reporters, make_reporter(
        fake_socket.path, engine=engine, cron=cron, connections=lambda: len(connections),
    ))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert cron.calls == 1

    engine.sessions.mark_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 1)
    assert cron.calls == 1
    connections.append("browser")
    reporter.notify()
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["activeSessions"] == 1)
    assert cron.calls == 2

    # The turn scheduled a wakeup: the report at its end already names it.
    cron.tick = tick(datetime(2026, 10, 22, 1, 0, tzinfo=UTC), "wakeup:0f3a9c2e", "wakeup")
    engine.sessions.mark_not_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 0)
    assert fake_socket.reports()[-1]["nextScheduledName"] == "wakeup:0f3a9c2e"
    assert cron.calls == 3

    cron.tick = None
    cron.changed()
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["nextScheduledAt"] is None)
    assert cron.calls == 4


@pytest.mark.asyncio
async def test_the_periodic_report_forecasts_again(fake_socket, reporters):
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    await started(reporters, make_reporter(fake_socket.path, cron=cron, interval=0.3))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    # What runs next changed, and nobody said so.
    cron.tick = tick(datetime(2026, 10, 22, 4, 0, tzinfo=UTC), "weekly-review")
    await fake_socket.wait_for(
        lambda: fake_socket.reports()[-1]["nextScheduledName"] == "weekly-review",
    )


@pytest.mark.asyncio
async def test_changes_during_a_slow_forecast_cannot_hold_reports_back(fake_socket, reporters):
    """A report waits for the forecast under way. When that finishes, the
    report goes out before a forecast wanted meanwhile starts."""
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    connections: list[str] = []
    reporter = await started(reporters, make_reporter(
        fake_socket.path, cron=cron, connections=lambda: len(connections),
    ))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    held = cron.hold = asyncio.Event()
    cron.changed()
    await fake_socket.wait_for(lambda: cron.calls == 2)
    connections.append("browser")
    reporter.notify()
    cron.changed()  # wants another forecast while this one is under way
    await asyncio.sleep(0.3)
    assert len(fake_socket.reports()) == 1  # the report waits for the forecast

    cron.hold = asyncio.Event()  # the next forecast is slow too
    cron.tick = tick(datetime(2026, 10, 22, 4, 0, tzinfo=UTC), "weekly-review")
    held.set()
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) == 2)
    assert fake_socket.reports()[-1]["activeSessions"] == 1
    assert fake_socket.reports()[-1]["nextScheduledName"] == "weekly-review"
    await fake_socket.wait_for(lambda: cron.calls == 3)  # started after that report
    cron.hold.set()
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) == 3)


@pytest.mark.asyncio
async def test_a_burst_of_changes_is_coalesced(fake_socket, reporters):
    engine = FakeEngine()
    await started(reporters, make_reporter(fake_socket.path, engine=engine, interval=300))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    for i in range(40):
        engine.sessions.mark_running(f"s{i}")
        await asyncio.sleep(0.01)
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 40)
    await asyncio.sleep(0.3)

    times = fake_socket.report_times()
    gaps = [b - a for a, b in itertools.pairwise(times)]
    assert min(gaps) >= activity.REPORT_MIN_SPACING_SECONDS - 0.02
    assert len(times) <= 5  # ~0.4 s of changes, one report per 250 ms at most


@pytest.mark.asyncio
async def test_a_turn_inside_one_window_is_still_reported(fake_socket, reporters):
    engine = FakeEngine()
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    await started(reporters, make_reporter(
        fake_socket.path, engine=engine, cron=cron, interval=300,
    ))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    # Both inside the coalescing window that follows the first report.
    engine.sessions.mark_running("cron:quick")
    engine.sessions.mark_not_running("cron:quick")

    await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 3)
    turns = [report["runningTurns"] for report in fake_socket.reports()]
    assert turns[:3] == [0, 1, 0]
    await asyncio.sleep(0.3)
    assert cron.calls == 2  # the first report's, then the one the turn's end asked for


@pytest.mark.asyncio
async def test_reports_repeat_every_interval(fake_socket, reporters):
    await started(reporters, make_reporter(fake_socket.path, interval=0.3))
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 3, timeout=3)


# --------------------------------------------------------------------------- #
#  Leases                                                                     #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_lease_is_taken_renewed_and_released(fake_socket, reporters):
    await started(reporters, make_reporter(fake_socket.path, lease_ttl=1))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    with keep_awake(LEASE_BACKUP):
        await fake_socket.wait_for(lambda: fake_socket.lease_calls())
        assert fake_socket.lease_calls()[0] == (
            "POST", "/v1/leases", {"name": "nerve-backup", "ttlSeconds": 1},
        )
        # Renewed every half lifetime while held.
        await fake_socket.wait_for(lambda: len(fake_socket.lease_calls()) >= 3, timeout=3)
        assert all(call[0] == "POST" for call in fake_socket.lease_calls())

    await fake_socket.wait_for(lambda: fake_socket.lease_calls()[-1][0] == "DELETE")
    assert fake_socket.lease_calls()[-1][:2] == ("DELETE", "/v1/leases/nerve-backup")


@pytest.mark.asyncio
async def test_holders_of_one_name_share_one_lease(fake_socket, reporters):
    await started(reporters, make_reporter(fake_socket.path))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    outer = keep_awake(LEASE_MEMORIZE)
    inner = keep_awake(LEASE_MEMORIZE)
    outer.__enter__()
    await fake_socket.wait_for(lambda: fake_socket.lease_calls())
    inner.__enter__()
    outer.__exit__(None, None, None)
    await asyncio.sleep(0.4)
    assert [call[0] for call in fake_socket.lease_calls()] == ["POST"]
    inner.__exit__(None, None, None)
    await fake_socket.wait_for(lambda: fake_socket.lease_calls()[-1][0] == "DELETE")


@pytest.mark.asyncio
async def test_a_lease_can_be_held_from_a_worker_thread(fake_socket, reporters):
    await started(reporters, make_reporter(fake_socket.path))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    release = threading.Event()

    def work() -> None:
        time.sleep(0.2)  # until the event loop sleeps in the wait below
        with keep_awake(LEASE_CONFIG_SYNC):
            release.wait(5)

    worker = asyncio.create_task(asyncio.to_thread(work))
    try:
        # Nothing polls while this waits, and the reporter would not look on
        # its own for minutes: the lease request goes out in time only if the
        # worker thread's wake reaches the sleeping event loop safely.
        await fake_socket.wait_for_request(
            lambda: ("POST", "/v1/leases", {"name": "nerve-config-sync", "ttlSeconds": 120})
            in fake_socket.lease_calls(),
            timeout=2.0,
        )
    finally:
        release.set()
        await worker
    await fake_socket.wait_for(lambda: fake_socket.lease_calls()[-1][0] == "DELETE")


@pytest.mark.asyncio
async def test_a_lease_the_socket_no_longer_has_counts_as_released(
    fake_socket, reporters, monkeypatch,
):
    """A 404 to the release means the platform's copy is gone already: the
    lease is released, not tried again."""
    monkeypatch.setattr(activity, "LEASE_RETRY_SECONDS", 0.1)
    fake_socket.status["DELETE /v1/leases/nerve-backup"] = 404
    reporter = await started(reporters, make_reporter(fake_socket.path))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    with keep_awake(LEASE_BACKUP):
        await fake_socket.wait_for(lambda: fake_socket.lease_calls())
    await fake_socket.wait_for(lambda: fake_socket.lease_calls()[-1][0] == "DELETE")
    await asyncio.sleep(0.5)  # several retry periods

    assert [call[:2] for call in fake_socket.lease_calls()] == [
        ("POST", "/v1/leases"), ("DELETE", "/v1/leases/nerve-backup"),
    ]
    assert LEASE_BACKUP not in reporter._leases


@pytest.mark.asyncio
async def test_background_agents_hold_their_lease(fake_socket, reporters):
    agents = FakeAgents()
    reporter = await started(
        reporters, make_reporter(fake_socket.path, engine=FakeEngine(agents)),
    )
    await fake_socket.wait_for(lambda: fake_socket.reports())
    reports = len(fake_socket.reports())
    assert fake_socket.lease_calls() == []

    agents.set_alive(True)
    await fake_socket.wait_for(lambda: fake_socket.lease_calls())
    assert fake_socket.lease_calls()[0][2] == {"name": LEASE_BACKGROUND, "ttlSeconds": 120}

    agents.set_alive(False)
    await fake_socket.wait_for(lambda: fake_socket.lease_calls()[-1][0] == "DELETE")
    assert fake_socket.lease_calls()[-1][1] == "/v1/leases/nerve-background"
    # A lease change alone costs no activity report.
    assert len(fake_socket.reports()) == reports

    await reporter.stop()
    assert agents.listeners == []


@pytest.mark.asyncio
async def test_a_pause_renews_leases_at_the_next_wake(fake_socket, reporters, monkeypatch):
    """After the machine was paused the loop clock has hardly moved, but the
    platform's copy of a lease expired by the wall clock."""
    reporter = await started(reporters, make_reporter(fake_socket.path, lease_ttl=120))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    with keep_awake(LEASE_BACKUP):
        await fake_socket.wait_for(lambda: len(fake_socket.lease_calls()) == 1)
        reporter.notify()
        await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 2)
        assert len(fake_socket.lease_calls()) == 1  # not due by either clock

        wall = activity._wall_time
        monkeypatch.setattr(activity, "_wall_time", lambda: wall() + 3 * 3600)
        reporter.notify()
        await fake_socket.wait_for(lambda: len(fake_socket.lease_calls()) == 2)
        assert fake_socket.lease_calls()[1] == (
            "POST", "/v1/leases", {"name": "nerve-backup", "ttlSeconds": 120},
        )


def test_one_failed_renewal_cannot_let_the_shortest_lease_lapse():
    """A renewal falls due at half the lifetime. If it times out, its retry
    still reaches the socket before the platform's copy runs out, even for
    the shortest lifetime allowed."""
    shortest = activity.LEASE_TTL_RANGE[0]
    reporter = make_reporter("", lease_ttl=shortest)
    retried_at = shortest / 2 + activity.REQUEST_TIMEOUT_SECONDS + reporter._retry_delay()
    assert retried_at < shortest


@pytest.mark.asyncio
async def test_a_renewal_that_times_out_is_retried_before_the_lease_runs_out(
    fake_socket, reporters, monkeypatch,
):
    """The same, scaled down: a 4 s lease is renewed after 2 s, the renewal
    has no answer within 0.5 s, and its retry reaches the socket before the
    4 s are up."""
    monkeypatch.setattr(activity, "REQUEST_TIMEOUT_SECONDS", 0.5)
    await started(reporters, make_reporter(fake_socket.path, lease_ttl=4))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    def upserts() -> list[float]:
        return [r.at for r in fake_socket.requests if (r.method, r.path) == ("POST", "/v1/leases")]

    with keep_awake(LEASE_BACKUP):
        await fake_socket.wait_for(lambda: len(upserts()) == 1)
        fake_socket.delays["POST /v1/leases"] = 1.0  # the renewal is answered too late
        await fake_socket.wait_for(lambda: len(upserts()) == 2, timeout=4)
        fake_socket.delays.clear()  # and its retry at once
        await fake_socket.wait_for(lambda: len(upserts()) == 3, timeout=4)
    taken, renewed, retried = upserts()[:3]
    assert renewed - taken == pytest.approx(2, abs=0.3)
    assert retried - taken < 4  # before the platform's copy ran out


def test_keep_awake_refuses_a_name_the_socket_would_refuse():
    with pytest.raises(ValueError), keep_awake("has space"):
        pass
    with pytest.raises(ValueError), keep_awake("x" * 65):
        pass
    assert activity.held_leases() == set()


# --------------------------------------------------------------------------- #
#  Failures never raise                                                       #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_400_is_logged_once_and_never_raised(fake_socket, reporters, caplog):
    fake_socket.status["POST /v1/activity"] = 400
    fake_socket.status["POST /v1/leases"] = 400
    engine = FakeEngine()
    with caplog.at_level(logging.DEBUG, logger="nerve.platform.activity"):
        reporter = await started(reporters, make_reporter(fake_socket.path, engine=engine))
        await fake_socket.wait_for(lambda: fake_socket.reports())
        with keep_awake(LEASE_BACKUP):
            engine.sessions.mark_running("web:main")
            await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 2)
            await fake_socket.wait_for(lambda: fake_socket.lease_calls())
        engine.sessions.mark_not_running("web:main")
        await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 3)

    assert reporter.active
    info = [r for r in caplog.records if r.levelno == logging.INFO and "failed" in r.getMessage()]
    assert len([r for r in info if "activity report" in r.getMessage()]) == 1
    assert len([r for r in info if "keep-awake lease" in r.getMessage()]) == 1
    assert "HTTP 400 invalid_request" in info[0].getMessage()


@pytest.mark.asyncio
async def test_a_socket_that_refuses_the_task_name_gets_reports_without_it(fake_socket, reporters, caplog):
    fake_socket.unknown_fields = {"nextScheduledName"}
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        reporter = await started(reporters, make_reporter(fake_socket.path, cron=cron))
        await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 2)

        first, retry = fake_socket.reports()[:2]
        assert "nextScheduledName" in first
        assert retry == {
            "runningTurns": 0, "activeSessions": 0, "nextScheduledAt": "2026-10-22T03:00:00Z",
        }
        reporter.notify()
        await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 3)
        assert "nextScheduledName" not in fake_socket.reports()[2]
        reporter.notify()
        await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 4)
        assert "nextScheduledName" not in fake_socket.reports()[3]
        # Logged once, when the retry's answer was read (the third report follows it).
        said = [
            r for r in caplog.records
            if "activity socket does not accept task names; reporting times only"
            in r.getMessage()
        ]
        assert len(said) == 1 and said[0].levelno == logging.INFO
        assert not [r for r in caplog.records if "activity report failed" in r.getMessage()]


@pytest.mark.asyncio
async def test_a_socket_that_refuses_every_report_gets_each_one_once(fake_socket, reporters):
    """A report refused without the task's name too is not refused for the
    name: later reports go out once each until the socket takes one."""
    fake_socket.status["POST /v1/activity"] = 400
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    reporter = await started(reporters, make_reporter(fake_socket.path, cron=cron))
    # The first report, then once more without the name.
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 2)

    for count in range(3, 8):
        reporter.notify()
        await fake_socket.wait_for(lambda count=count: len(fake_socket.reports()) >= count)
    await asyncio.sleep(0.3)
    assert len(fake_socket.reports()) == 7  # two for the first report, one for each other

    # Once the socket takes a report, the one after it has the name again.
    fake_socket.status.clear()
    for count in (8, 9):
        reporter.notify()
        await fake_socket.wait_for(lambda count=count: len(fake_socket.reports()) >= count)
    await asyncio.sleep(0.3)
    reports = fake_socket.reports()
    assert len(reports) == 9
    assert reports[0]["nextScheduledName"] == "digest"
    assert not any("nextScheduledName" in report for report in reports[1:8])
    assert reports[8]["nextScheduledName"] == "digest"


@pytest.mark.asyncio
async def test_the_socket_going_away_and_coming_back(fake_socket, reporters, caplog):
    engine = FakeEngine()
    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        reporter = await started(reporters, make_reporter(fake_socket.path, engine=engine))
        await fake_socket.wait_for(lambda: fake_socket.reports())

        await fake_socket.close()
        engine.sessions.mark_running("web:main")
        await asyncio.sleep(0.4)
        assert reporter.active
        assert any("activity report failed" in r.getMessage() for r in caplog.records)

        before = len(fake_socket.reports())
        await fake_socket.start()
        engine.sessions.mark_not_running("web:main")
        await fake_socket.wait_for(lambda: len(fake_socket.reports()) > before)
        assert fake_socket.reports()[-1]["runningTurns"] == 0
        # Logged once the answer is read, just after the request was recorded.
        await fake_socket.wait_for(
            lambda: any("works again" in r.getMessage() for r in caplog.records),
        )


# --------------------------------------------------------------------------- #
#  Stop                                                                       #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_stop_releases_leases_and_reports_nothing_running(fake_socket):
    engine = FakeEngine()
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    reporter = make_reporter(fake_socket.path, engine=engine, cron=cron)
    assert await reporter.start()
    engine.sessions.mark_running("web:main")
    with keep_awake(LEASE_BACKUP):
        await fake_socket.wait_for(lambda: fake_socket.lease_calls())
        await reporter.stop()

    assert fake_socket.lease_calls()[-1][:2] == ("DELETE", "/v1/leases/nerve-backup")
    assert fake_socket.reports()[-1] == {
        "runningTurns": 0,
        "activeSessions": 0,
        "nextScheduledAt": "2026-10-22T03:00:00Z",
        "nextScheduledName": "digest",
        "scheduledJobs": {
            "state": "running", "total": 0, "failingCount": 0, "failing": [], "jobs": [],
        },
    }
    assert not reporter.active
    assert engine.sessions._running_listeners == ()
    assert cron.listeners == []
    count = len(fake_socket.requests)
    engine.sessions.mark_not_running("web:main")
    cron.changed()
    await asyncio.sleep(0.3)
    assert len(fake_socket.requests) == count
    await reporter.stop()  # idempotent


@pytest.mark.asyncio
async def test_stop_releases_a_lease_whose_request_is_still_in_flight(fake_socket):
    fake_socket.delays["POST /v1/leases"] = 0.5
    reporter = make_reporter(fake_socket.path)
    assert await reporter.start()
    with keep_awake(LEASE_CONFIG_SYNC):
        await fake_socket.wait_for(lambda: fake_socket.lease_calls())
        await reporter.stop()  # interrupts the upsert while it waits for its answer
    assert [call[:2] for call in fake_socket.lease_calls()] == [
        ("POST", "/v1/leases"), ("DELETE", "/v1/leases/nerve-config-sync"),
    ]


@pytest.mark.asyncio
async def test_a_failed_lease_request_is_retried_not_hammered(fake_socket, reporters, monkeypatch):
    monkeypatch.setattr(activity, "LEASE_RETRY_SECONDS", 0.3)
    fake_socket.status["POST /v1/leases"] = 500
    engine = FakeEngine()
    await started(reporters, make_reporter(fake_socket.path, engine=engine))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    with keep_awake(LEASE_BACKUP):
        await fake_socket.wait_for(lambda: len(fake_socket.lease_calls()) >= 2, timeout=3)
        first, second = [r.at for r in fake_socket.requests if r.path == "/v1/leases"][:2]
        assert second - first >= 0.25
        fake_socket.status.clear()
        await fake_socket.wait_for(lambda: len(fake_socket.lease_calls()) >= 3, timeout=3)
    await fake_socket.wait_for(lambda: fake_socket.lease_calls()[-1][0] == "DELETE")


# --------------------------------------------------------------------------- #
#  Configuration                                                              #
# --------------------------------------------------------------------------- #

# Read at import, before any fixture runs: conftest points the default at
# nothing so that no test reaches a real socket.
_DEFAULT_SOCKET_AT_IMPORT = nerve.config.DEFAULT_PLATFORM_ACTIVITY_SOCKET
_DEFAULT_SOCKET = "/run/nerve/guestd.sock"


def test_the_default_socket_is_the_well_known_path():
    assert _DEFAULT_SOCKET_AT_IMPORT == _DEFAULT_SOCKET


def test_platform_defaults(monkeypatch):
    monkeypatch.setattr(nerve.config, "DEFAULT_PLATFORM_ACTIVITY_SOCKET", _DEFAULT_SOCKET)
    for platform in (
        PlatformConfig(),
        PlatformConfig.from_dict({}),
        NerveConfig().platform,
        NerveConfig.from_dict({}).platform,
        NerveConfig.from_dict({"platform": None}).platform,
    ):
        assert platform.activity_socket == _DEFAULT_SOCKET
        assert platform.activity_interval_seconds == 30
        assert platform.lease_ttl_seconds == 120


def test_an_empty_socket_setting_stays_empty(monkeypatch):
    monkeypatch.setattr(nerve.config, "DEFAULT_PLATFORM_ACTIVITY_SOCKET", _DEFAULT_SOCKET)
    for value in ("", "   ", None):
        assert PlatformConfig.from_dict({"activity_socket": value}).activity_socket == ""
    home = PlatformConfig.from_dict({"activity_socket": "~/activity.sock"})
    assert home.activity_socket == os.path.expanduser("~/activity.sock")


def test_platform_numbers_are_coerced_like_every_setting():
    from_env = PlatformConfig.from_dict(
        {"activity_interval_seconds": "60", "lease_ttl_seconds": "soon"},
    )
    assert (from_env.activity_interval_seconds, from_env.lease_ttl_seconds) == (60, 120)


def test_the_reporter_holds_its_numbers_inside_their_bounds(caplog):
    def built(interval: int, ttl: int) -> ActivityReporter:
        config = NerveConfig()
        config.platform = PlatformConfig.from_dict(
            {"activity_socket": "", "activity_interval_seconds": interval, "lease_ttl_seconds": ttl},
        )
        return ActivityReporter(config, FakeEngine(), FakeDb(), None)

    with caplog.at_level(logging.WARNING, logger="nerve.platform.activity"):
        low, high, fine = built(1, 2), built(9000, 99999), built(60, 600)
    assert (low.interval, low.lease_ttl) == (5, 10)
    assert (high.interval, high.lease_ttl) == (300, 3600)
    assert (fine.interval, fine.lease_ttl) == (60, 600)
    assert sum("outside" in r.getMessage() for r in caplog.records) == 4
    assert any("platform.lease_ttl_seconds is 99999" in r.getMessage() for r in caplog.records)


def test_changing_the_platform_section_needs_a_restart():
    from nerve.config_reload import restart_required

    before = NerveConfig()
    after = NerveConfig()
    after.platform = PlatformConfig(activity_socket="/tmp/elsewhere.sock")
    assert restart_required(before, after) == ["platform: changed"]


# --------------------------------------------------------------------------- #
#  Turn bookkeeping                                                           #
# --------------------------------------------------------------------------- #


def test_session_manager_counts_turns_and_tells_listeners():
    sessions = SessionManager(db=None)
    seen: list[tuple[str, bool]] = []

    def listener(session_id: str, running: bool) -> None:
        seen.append((session_id, running))

    sessions.add_running_listener(listener)
    sessions.add_running_listener(listener)  # once is enough
    sessions.mark_running("web:a")
    sessions.mark_running("web:a")  # already running: no news
    sessions.mark_running("cron:b")
    assert sessions.running_count() == 2
    sessions.mark_not_running("web:a")
    sessions.mark_not_running("web:a")
    sessions.mark_not_running("never-ran")
    assert seen == [("web:a", True), ("cron:b", True), ("web:a", False)]
    assert sessions.running_count() == 1

    sessions.remove_running_listener(listener)
    sessions.mark_not_running("cron:b")
    assert len(seen) == 3 and sessions.running_count() == 0


def test_a_failing_running_listener_never_reaches_the_turn(caplog):
    sessions = SessionManager(db=None)
    heard: list[str] = []

    def broken(_session_id: str, _running: bool) -> None:
        raise RuntimeError("listener broke")

    sessions.add_running_listener(broken)
    sessions.add_running_listener(lambda session_id, _running: heard.append(session_id))
    with caplog.at_level(logging.ERROR, logger="nerve.agent.sessions"):
        sessions.mark_running("web:a")
    assert sessions.is_running("web:a") and heard == ["web:a"]
    assert any("running listener failed" in r.getMessage() for r in caplog.records)


# --------------------------------------------------------------------------- #
#  nerve doctor                                                               #
# --------------------------------------------------------------------------- #


@pytest.fixture
def listening(socket_path):
    """A bound Unix socket at ``socket_path`` (nothing needs to answer)."""
    import socket

    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(socket_path)
    server.listen(1)
    yield socket_path
    server.close()


def _config_with_socket(path: str) -> NerveConfig:
    config = NerveConfig()
    config.platform = PlatformConfig(activity_socket=path)
    return config


def test_doctor_line_says_whether_the_socket_is_present(socket_path):
    from nerve.cli import _platform_activity_line

    assert _platform_activity_line(_config_with_socket("")) == (
        "[--] Platform activity socket: not present "
        "(platform.activity_socket is empty, reporting is off)"
    )
    assert _platform_activity_line(_config_with_socket(socket_path)) == (
        f"[--] Platform activity socket: not present ({socket_path})"
    )


def test_doctor_report_shows_a_present_socket(tmp_path, listening):
    from nerve.cli import doctor_report
    from nerve.config import load_config

    config_dir, workspace = tmp_path / "cfg", tmp_path / "ws"
    config_dir.mkdir()
    (workspace / "config").mkdir(parents=True)
    (config_dir / "config.yaml").write_text(
        f"workspace: {workspace}\nplatform:\n  activity_socket: {listening}\n",
        encoding="utf-8",
    )
    (config_dir / "config.local.yaml").write_text("{}\n", encoding="utf-8")
    report = doctor_report(load_config(config_dir))
    assert f"[OK] Platform activity socket: present ({listening})" in report


# --------------------------------------------------------------------------- #
#  With the real cron service                                                 #
# --------------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def cron_service(tmp_path, monkeypatch):
    """A started cron service with two jobs and its scheduler held, so a test
    sets each job's next run itself. Runs go to an engine double."""
    from unittest.mock import AsyncMock, MagicMock, patch

    from nerve.agent.engine import TurnOutcome, TurnResult
    from nerve.cron import service as cron_module
    from nerve.cron.jobs import CronJob
    from nerve.cron.service import CronService
    from tests.actor_rows import mock_system_principal

    monkeypatch.setattr(cron_module, "_CLOCK_WATCH_SECONDS", 3600)
    config = MagicMock()
    config.timezone = "UTC"
    config.lockdown = False
    config.cron.gate_plugins_dir = tmp_path / "gates"
    config.agent.cron_model = "test-model"
    engine = AsyncMock()
    engine.run_cron = AsyncMock(return_value=TurnResult("ok", TurnOutcome()))
    db = AsyncMock()
    db.log_cron_start = AsyncMock(return_value=1)
    db.get_last_successful_cron_run = AsyncMock(return_value=None)
    db.list_pending_wakeups = AsyncMock(return_value=[])
    db.get_failing_cron_streaks = AsyncMock(return_value={})
    db.get_finished_cron_runs = AsyncMock(return_value={"nightly-digest": [{
        "status": "success", "started_at": "2026-10-20 03:00:00",
        "finished_at": "2026-10-20T03:00:42.500000+00:00", "cost_usd": 0.25,
    }]})
    mock_system_principal(db)
    service = CronService(config, engine, db)
    jobs = [
        CronJob(id="nightly-digest", schedule="0 * * * *", prompt="p"),
        CronJob(id="weekly-review", schedule="0 * * * *", prompt="p"),
    ]
    with (
        patch.object(service, "_load_merged_jobs", return_value=jobs),
        patch.object(service, "_register_source_runners"),
        patch.object(service, "_catchup_missed_jobs", AsyncMock()),
    ):
        await service.start()
    service.scheduler.pause()
    yield service
    await service.stop()


def _rfc(at: datetime) -> str:
    return at.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.mark.asyncio
async def test_reports_follow_the_cron_services_forecast(fake_socket, reporters, cron_service):
    now = datetime.now(UTC).replace(microsecond=0)
    cron_service.scheduler.modify_job("nightly-digest", next_run_time=now + timedelta(hours=1))
    cron_service.scheduler.modify_job("weekly-review", next_run_time=now + timedelta(hours=5))

    reporter = await started(reporters, make_reporter(fake_socket.path, cron=cron_service))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert fake_socket.reports()[0]["nextScheduledAt"] == _rfc(now + timedelta(hours=1))
    assert fake_socket.reports()[0]["nextScheduledName"] == "nightly-digest"

    # A reload, say, tells the service's listeners what runs next may have changed.
    cron_service.scheduler.modify_job("nightly-digest", next_run_time=now + timedelta(hours=2))
    cron_service._schedule_changed()
    await fake_socket.wait_for(
        lambda: fake_socket.reports()[-1]["nextScheduledAt"] == _rfc(now + timedelta(hours=2)),
    )

    await reporter.stop()
    assert reporter._on_schedule_changed not in cron_service._schedule_listeners


@pytest.mark.asyncio
async def test_a_finished_run_is_reported_with_the_task_after_it(fake_socket, reporters, cron_service):
    """The platform reads the last report when it parks the machine, so the
    report that follows a run already names the task after the one that ran."""
    now = datetime.now(UTC).replace(microsecond=0)
    cron_service.scheduler.modify_job("nightly-digest", next_run_time=now + timedelta(minutes=5))
    cron_service.scheduler.modify_job("weekly-review", next_run_time=now + timedelta(hours=2))
    await started(reporters, make_reporter(fake_socket.path, cron=cron_service))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert fake_socket.reports()[-1]["nextScheduledName"] == "nightly-digest"
    await asyncio.sleep(0.3)  # past the first report's coalescing window

    # The scheduler moves a job to its next fire time as it starts the run.
    cron_service.scheduler.modify_job("nightly-digest", next_run_time=now + timedelta(hours=3))
    before = len(fake_socket.reports())
    await cron_service.run_job("nightly-digest")
    finished = asyncio.get_running_loop().time()

    await fake_socket.wait_for(lambda: len(fake_socket.reports()) > before)
    report = fake_socket.reports()[before]
    assert report["nextScheduledName"] == "weekly-review"
    assert report["nextScheduledAt"] == _rfc(now + timedelta(hours=2))
    assert fake_socket.report_times()[before] - finished < 0.2


@pytest.mark.asyncio
async def test_a_message_run_later_is_in_the_report_when_its_client_leaves(
    fake_socket, reporters, cron_service,
):
    """A message deferred with "Run later" in the web UI is a wakeup recorded
    with no turn and no word to the cron service. The report sent when that
    client then leaves names it."""
    now = datetime.now(UTC).replace(microsecond=0)
    cron_service.scheduler.modify_job("nightly-digest", next_run_time=now + timedelta(hours=1))
    cron_service.scheduler.modify_job("weekly-review", next_run_time=now + timedelta(hours=2))
    connections = ["browser"]
    reporter = await started(reporters, make_reporter(
        fake_socket.path, cron=cron_service, connections=lambda: len(connections),
    ))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert fake_socket.reports()[-1]["nextScheduledName"] == "nightly-digest"

    # What POST /api/sessions/run-later leaves behind: a row, nothing else.
    cron_service.db.list_pending_wakeups.return_value = [{
        "id": 1, "session_id": "5e1d2c3b9f04", "prompt": "p", "reason": "run-later",
        "fire_at": (now + timedelta(minutes=30)).isoformat(), "status": "pending",
    }]
    before = len(fake_socket.reports())
    connections.clear()
    reporter.notify()  # what the gateway does when a client goes

    await fake_socket.wait_for(lambda: len(fake_socket.reports()) > before)
    report = fake_socket.reports()[before]
    assert report["activeSessions"] == 0
    assert report["nextScheduledName"] == "wakeup:5e1d2c3b"
    assert report["nextScheduledAt"] == _rfc(now + timedelta(minutes=30))


# --------------------------------------------------------------------------- #
#  With the real engine                                                       #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_the_engines_turns_and_background_agents_reach_the_socket(
    fake_socket, reporters, tmp_path,
):
    """The engine's own session manager and agent registry drive the reports
    and the background lease."""
    from unittest.mock import AsyncMock, MagicMock

    from nerve.agent.backends import SystemEvent
    from nerve.agent.engine import AgentEngine
    from tests.actor_rows import mock_system_principal

    config = MagicMock()
    config.codex.home_dir = str(tmp_path)  # the Codex backend creates it
    config.sessions.sticky_period_minutes = 5
    config.agent.max_concurrent = 3
    config.mcp_servers = []
    engine_db = AsyncMock()
    mock_system_principal(engine_db)
    engine = AgentEngine(config, engine_db)

    await started(reporters, make_reporter(fake_socket.path, engine=engine))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    engine.sessions.mark_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 1)

    await engine.agents.on_system_event("web:main", SystemEvent("task_started", {
        "task_id": "bg1", "task_type": "local_bash", "description": "a long build",
    }))
    await fake_socket.wait_for(
        lambda: ("POST", "/v1/leases", {"name": "nerve-background", "ttlSeconds": 120})
        in fake_socket.lease_calls(),
    )

    engine.sessions.mark_not_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 0)
    assert fake_socket.lease_calls()[-1][0] == "POST"  # the agent outlives the turn

    await engine.agents.on_system_event("web:main", SystemEvent("task_notification", {
        "task_id": "bg1", "status": "completed",
    }))
    await fake_socket.wait_for(lambda: fake_socket.lease_calls()[-1][:2] == (
        "DELETE", "/v1/leases/nerve-background",
    ))


# --------------------------------------------------------------------------- #
#  The summary of the scheduled jobs                                          #
# --------------------------------------------------------------------------- #


def _failing(job_id: str, since: datetime, failures: int = 1) -> FailingJob:
    return FailingJob(job_id=job_id, since=since, failures=failures, last_run_at=since + timedelta(hours=failures))


@pytest.mark.asyncio
async def test_the_summary_says_the_scheduler_runs_and_no_job_fails(fake_socket, reporters):
    cron = FakeCron(health=JobHealth(running=True, total=4, failing=()))
    await started(reporters, make_reporter(fake_socket.path, cron=cron))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    assert fake_socket.reports()[0]["scheduledJobs"] == {
        "state": "running", "total": 4, "failingCount": 0, "failing": [], "jobs": [],
    }


@pytest.mark.asyncio
async def test_no_cron_service_means_a_failed_scheduler(fake_socket, reporters):
    await started(reporters, make_reporter(fake_socket.path, cron=None))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert fake_socket.reports()[0]["scheduledJobs"]["state"] == "failed"


@pytest.mark.asyncio
async def test_failing_jobs_are_reported_longest_failing_first(fake_socket, reporters):
    early = datetime(2026, 10, 20, 8, 0, 30, 500000, tzinfo=UTC)
    cron = FakeCron(health=JobHealth(running=True, total=6, failing=(
        _failing("source:mail", early + timedelta(days=1), failures=7),
        _failing("weekly review", early, failures=3),
        _failing("digest", early, failures=2),
    )))
    await started(reporters, make_reporter(fake_socket.path, cron=cron))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    assert fake_socket.reports()[0]["scheduledJobs"] == {
        "state": "running",
        "total": 6,
        "failingCount": 3,
        "failing": [
            {"name": "digest", "since": "2026-10-20T08:00:30Z", "failures": 2, "lastRunAt": "2026-10-20T10:00:30Z"},
            {"name": "weekly_review", "since": "2026-10-20T08:00:30Z", "failures": 3, "lastRunAt": "2026-10-20T11:00:30Z"},
            {"name": "source:mail", "since": "2026-10-21T08:00:30Z", "failures": 7, "lastRunAt": "2026-10-21T15:00:30Z"},
        ],
        "jobs": [],
    }


def test_the_summary_names_at_most_sixteen_jobs_and_counts_them_all():
    start = datetime(2026, 10, 1, tzinfo=UTC)
    failing = tuple(_failing(f"job-{i:02d}", start + timedelta(hours=i)) for i in range(20))
    summary = scheduled_jobs_summary(JobHealth(running=True, total=25, failing=failing))

    assert MAX_FAILING_JOBS == 16
    assert summary["failingCount"] == 20
    assert [job["name"] for job in summary["failing"]] == [f"job-{i:02d}" for i in range(16)]


def test_the_summary_names_jobs_as_the_socket_takes_them():
    since = datetime(2026, 10, 1, tzinfo=UTC)
    summary = scheduled_jobs_summary(JobHealth(running=False, total=1, failing=(
        _failing("très/long " + "x" * 80, since),
    )))

    name = summary["failing"][0]["name"]
    assert summary["state"] == "failed"
    assert name == next_task_name("très/long " + "x" * 80)
    assert re.fullmatch(r"[A-Za-z0-9._:-]{1,64}", name)


@pytest.mark.asyncio
async def test_the_summary_is_read_again_only_when_a_run_ends_or_the_schedule_changes(
    fake_socket, reporters,
):
    engine = FakeEngine()
    cron = FakeCron(health=JobHealth(running=True, total=1, failing=()))
    reporter = await started(reporters, make_reporter(
        fake_socket.path, engine=engine, cron=cron, connections=lambda: 0,
    ))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert cron.health_calls == 1

    # Turns, clients and workflow runs do not read the database for it.
    engine.sessions.mark_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 1)
    engine.sessions.mark_not_running("web:main")
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["runningTurns"] == 0)
    reporter.notify()
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 4)
    assert (cron.health_calls, cron.jobs_calls) == (1, 1)
    assert all(report["scheduledJobs"]["total"] == 1 for report in fake_socket.reports())

    # The end of a run tells the schedule listeners.
    cron.health = JobHealth(running=True, total=1, failing=(
        _failing("digest", datetime(2026, 10, 20, tzinfo=UTC)),
    ))
    cron.changed()
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["scheduledJobs"]["failingCount"] == 1)
    assert (cron.health_calls, cron.jobs_calls) == (2, 2)


@pytest.mark.asyncio
async def test_the_periodic_report_reads_the_summary_again(fake_socket, reporters):
    cron = FakeCron()
    await started(reporters, make_reporter(fake_socket.path, cron=cron, interval=0.3))
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 3)
    assert cron.health_calls >= 3


@pytest.mark.asyncio
async def test_a_stuck_database_keeps_the_last_summary(fake_socket, reporters, monkeypatch, caplog):
    monkeypatch.setattr(activity, "JOB_HEALTH_TIMEOUT_SECONDS", 0.2)
    cron = FakeCron(health=JobHealth(running=True, total=2, failing=()))
    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        await started(reporters, make_reporter(fake_socket.path, cron=cron))
        await fake_socket.wait_for(lambda: fake_socket.reports())

        cron.health = JobHealth(running=True, total=3, failing=())
        cron.health_hold = asyncio.Event()  # never set: the read times out
        for count in (2, 3):
            cron.changed()
            await fake_socket.wait_for(lambda count=count: len(fake_socket.reports()) >= count)

    assert [report["scheduledJobs"]["total"] for report in fake_socket.reports()] == [2, 2, 2]
    said = [r for r in caplog.records if "summary of the scheduled jobs failed" in r.getMessage()]
    assert len(said) == 1 and said[0].levelno == logging.INFO
    assert "TimeoutError" in said[0].getMessage()


@pytest.mark.asyncio
async def test_the_report_of_a_failed_job_does_not_wait_for_its_notice(fake_socket, reporters, cron_service):
    from unittest.mock import AsyncMock, MagicMock

    waiting = asyncio.Event()

    async def wait_for_a_stream(**_notice: Any) -> str:
        waiting.set()
        await asyncio.Event().wait()

    cron_service.notification_service = MagicMock()
    cron_service.notification_service.send_notification = AsyncMock(side_effect=wait_for_a_stream)
    cron_service.engine.run_cron = AsyncMock(side_effect=RuntimeError("boom"))
    cron_service.db.get_previous_cron_status = AsyncMock(return_value="success")
    await started(reporters, make_reporter(fake_socket.path, cron=cron_service))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    cron_service.db.get_failing_cron_streaks.return_value = {"nightly-digest": {
        "failures": 1, "since": "2030-01-01 02:00:00", "last_run": "2030-01-01 02:00:00",
    }}

    await cron_service.run_job("nightly-digest")

    await waiting.wait()
    await fake_socket.wait_for(lambda: fake_socket.reports()[-1]["scheduledJobs"]["failingCount"] == 1)
    assert ("POST", "/v1/leases", {"name": "nerve-notice", "ttlSeconds": 120}) in fake_socket.lease_calls()
    assert cron_service._notice_tasks  # the notice still waits


@pytest.mark.asyncio
async def test_a_failed_first_read_leaves_the_summary_out(fake_socket, reporters):
    cron = FakeCron()
    cron.health_fail = True
    reporter = await started(reporters, make_reporter(fake_socket.path, cron=cron))
    await fake_socket.wait_for(lambda: fake_socket.reports())
    assert "scheduledJobs" not in fake_socket.reports()[0]

    cron.health_fail = False
    cron.changed()
    await fake_socket.wait_for(lambda: "scheduledJobs" in fake_socket.reports()[-1])
    assert reporter.active


@pytest.mark.asyncio
@pytest.mark.parametrize("refused", ["nextScheduledName", "scheduledJobs"])
async def test_a_socket_that_predates_the_new_keys_gets_reports_without_both(
    fake_socket, reporters, refused,
):
    fake_socket.unknown_fields = {refused}
    cron = FakeCron(tick(datetime(2026, 10, 22, 3, 0, tzinfo=UTC), "digest"))
    reporter = await started(reporters, make_reporter(fake_socket.path, cron=cron))
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 2)

    first, retry = fake_socket.reports()[:2]
    assert {"nextScheduledName", "scheduledJobs"} <= first.keys()
    assert retry == {"runningTurns": 0, "activeSessions": 0, "nextScheduledAt": "2026-10-22T03:00:00Z"}
    reporter.notify()
    await fake_socket.wait_for(lambda: len(fake_socket.reports()) >= 3)
    assert fake_socket.reports()[2].keys() == retry.keys()


@pytest.mark.asyncio
async def test_the_cron_services_summary_reaches_the_socket(fake_socket, reporters, cron_service):
    due = datetime.now(UTC).replace(microsecond=0) + timedelta(hours=1)
    for job_id, at in (("nightly-digest", due), ("weekly-review", due + timedelta(hours=1))):
        cron_service.scheduler.modify_job(job_id, next_run_time=at)
    await started(reporters, make_reporter(fake_socket.path, cron=cron_service))
    await fake_socket.wait_for(lambda: fake_socket.reports())

    assert fake_socket.reports()[0]["scheduledJobs"] == {
        "state": "running", "total": 2, "failingCount": 0, "failing": [],
        "jobs": [
            {"name": "nightly-digest", "nextRunAt": _rfc(due), "runs": [{
                "startedAt": "2026-10-20T03:00:00Z", "seconds": 42,
                "result": "succeeded", "costUsd": 0.25,
            }]},
            {"name": "weekly-review", "nextRunAt": _rfc(due + timedelta(hours=1)), "runs": []},
        ],
    }


# --------------------------------------------------------------------------- #
#  The jobs with their latest runs                                            #
# --------------------------------------------------------------------------- #


NOON = datetime(2026, 10, 20, 12, 0, tzinfo=UTC)


def _finished(
    started_at: datetime = NOON, seconds: float = 60, status: str = "success",
    cost_usd: float | None = None,
) -> FinishedRun:
    return FinishedRun(started_at, started_at + timedelta(seconds=seconds), status, cost_usd)


def _reported_runs(*runs: FinishedRun) -> list[dict]:
    summary = scheduled_jobs_summary(
        JobHealth(running=True, total=1, failing=()), (ScheduledJob("digest", None, runs),),
    )
    return summary["jobs"][0]["runs"]


def test_a_run_has_its_start_duration_result_and_cost():
    assert _reported_runs(
        _finished(NOON, 42.9, "error", 0.013249),
        _finished(NOON + timedelta(hours=1), 0, "stopped"),
        _finished(NOON + timedelta(hours=2), 60, "success", 1.5),
    ) == [
        {"startedAt": "2026-10-20T12:00:00Z", "seconds": 42, "result": "failed", "costUsd": 0.0132},
        {"startedAt": "2026-10-20T13:00:00Z", "seconds": 0, "result": "stopped"},
        {"startedAt": "2026-10-20T14:00:00Z", "seconds": 60, "result": "succeeded", "costUsd": 1.5},
    ]


@pytest.mark.parametrize("cost", [None, 0.0, 0.00001, 100_001.0, float("inf"), float("nan")])
def test_a_cost_that_is_not_known_or_out_of_bounds_is_left_out(cost):
    assert "costUsd" not in _reported_runs(_finished(cost_usd=cost))[0]


def test_a_duration_stays_within_the_bounds_of_the_socket():
    runs = _reported_runs(_finished(seconds=-30), _finished(seconds=40 * 86400))
    assert [run["seconds"] for run in runs] == [0, 30 * 86400]


def test_no_next_time_no_runs_and_runs_not_reported_differ():
    summary = scheduled_jobs_summary(JobHealth(running=True, total=2, failing=()), (
        ScheduledJob("digest", None, ()), ScheduledJob("audit", NOON, None),
    ))
    assert summary["jobs"] == [
        {"name": "audit", "nextRunAt": "2026-10-20T12:00:00Z"},
        {"name": "digest", "runs": []},
    ]


def test_failing_jobs_are_listed_first_then_the_next_due_then_those_that_ran_last():
    def job(job_id: str, due_in: int | None, ran_ago: int | None) -> ScheduledJob:
        return ScheduledJob(
            job_id, None if due_in is None else NOON + timedelta(hours=due_in),
            () if ran_ago is None else (
                _finished(NOON - timedelta(days=20)), _finished(NOON - timedelta(hours=ran_ago)),
            ),
        )

    jobs = (
        job("never-ran", 3, None),
        job("ran-long-ago", 4, 50),
        job("fails-since-today", 1, 1),
        job("due-next", 2, 90),
        job("ran-last", 4, 2),
        job("not-scheduled", None, 5),
        job("fails-for-long", 9, 80),
    )
    failing = (
        _failing("fails-since-today", NOON - timedelta(hours=1)),
        _failing("fails-for-long", NOON - timedelta(days=9)),
    )
    summary = scheduled_jobs_summary(JobHealth(running=True, total=7, failing=failing), jobs)

    assert [job["name"] for job in summary["jobs"]] == [
        "fails-for-long", "fails-since-today", "due-next",
        "ran-last", "not-scheduled", "ran-long-ago", "never-ran",
    ]


def test_at_most_sixteen_jobs_are_listed():
    jobs = tuple(
        ScheduledJob(f"job-{i:02d}", None, (_finished(NOON - timedelta(hours=i)),))
        for i in range(20)
    )
    failing = (_failing("job-19", NOON),)
    summary = scheduled_jobs_summary(JobHealth(running=True, total=20, failing=failing), jobs)

    assert MAX_LISTED_JOBS == 16
    assert summary["total"] == 20
    assert [job["name"] for job in summary["jobs"]] == ["job-19"] + [f"job-{i:02d}" for i in range(15)]


def test_a_job_has_one_name_in_both_lists():
    job_id = "très/long " + "x" * 80
    summary = scheduled_jobs_summary(
        JobHealth(running=True, total=1, failing=(_failing(job_id, NOON),)),
        (ScheduledJob(job_id, None, ()),),
    )
    name = summary["jobs"][0]["name"]
    assert name == summary["failing"][0]["name"]
    assert re.fullmatch(r"[A-Za-z0-9._:-]{1,64}", name)


def test_two_jobs_with_the_same_name_are_listed_once():
    jobs = (
        ScheduledJob("daily_report", NOON, (_finished(),)),
        ScheduledJob("daily report", None, (_finished(status="error"),)),
    )
    failing = (_failing("daily report", NOON),)
    summary = scheduled_jobs_summary(JobHealth(running=True, total=2, failing=failing), jobs)

    assert [(job["name"], job["runs"][0]["result"]) for job in summary["jobs"]] == [
        ("daily_report", "failed"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", ["fails", "is late"])
async def test_without_the_runs_the_summary_still_names_the_failing_jobs(
    fake_socket, reporters, monkeypatch, caplog, broken,
):
    monkeypatch.setattr(activity, "JOB_RUNS_TIMEOUT_SECONDS", 0.1)
    cron = FakeCron(health=JobHealth(running=True, total=1, failing=(_failing("digest", NOON),)))
    cron.jobs = (ScheduledJob("digest", None, ()),)
    if broken == "fails":
        cron.jobs_fail = True
    else:
        cron.jobs_hold = asyncio.Event()  # never set: the read times out
    with caplog.at_level(logging.INFO, logger="nerve.platform.activity"):
        await started(reporters, make_reporter(fake_socket.path, cron=cron))
        await fake_socket.wait_for(lambda: fake_socket.reports())
    summary = fake_socket.reports()[0]["scheduledJobs"]
    assert [job["name"] for job in summary["failing"]] == ["digest"]
    assert "jobs" not in summary
    assert sum("latest runs of the scheduled jobs failed" in r.getMessage() for r in caplog.records) == 1

    cron.jobs_fail, cron.jobs_hold = False, None
    cron.changed()
    await fake_socket.wait_for(lambda: "jobs" in fake_socket.reports()[-1]["scheduledJobs"])


def test_the_largest_report_fits_the_socket():
    """The socket takes a body of 64 KiB and refuses a larger one."""
    names = [f"{i:02d}-" + "x" * 80 for i in range(MAX_LISTED_JOBS + 1)]
    failing = tuple(_failing(name, NOON, failures=1_000_000) for name in names)
    run = _finished(seconds=40 * 86400, cost_usd=99_999.9999)
    jobs = tuple(ScheduledJob(name, NOON, (run,) * MAX_JOB_RUNS) for name in names)
    reporter = make_reporter("/nonexistent.sock", cron=FakeCron())
    reporter._scheduled_jobs = scheduled_jobs_summary(
        JobHealth(running=True, total=2_000_000_000, failing=failing), jobs,
    )
    body = reporter._body(2_000_000_000, 2_000_000_000, tick(NOON, names[0]))

    assert [len(job["runs"]) for job in body["scheduledJobs"]["jobs"]] == [14] * 16
    assert len(httpx.Request("POST", "http://localhost", json=body).content) < 64 * 1024

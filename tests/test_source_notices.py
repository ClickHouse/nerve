"""The notices that a source failed and that it works again, and the streak of
failures behind them, which goes on after a restart."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

import nerve.sources.registry as registry
from nerve.config import NerveConfig
from nerve.cron.service import CronService
from nerve.notifications.service import NotificationService
from nerve.sources.base import Source
from nerve.sources.models import FetchResult, SourceRecord
from nerve.sources.runner import SourceRunner
from tests.actor_rows import ensure_system_principal
from tests.test_cron_failure_notice import notices_sent

pytestmark = pytest.mark.asyncio

NEVER = "0 0 1 1 *"
FAILED, WORKS_AGAIN = ("Source mail failed", "high"), ("Source mail works again", "low")


class FlakySource(Source):
    """A source that fails with ``error`` while it is set."""

    def __init__(self, name: str = "mail") -> None:
        self.source_name = name
        self.error: str | None = None
        self.fetches = 0
        # While set to an event, a fetch does not finish before it is set.
        self.hold: asyncio.Event | None = None

    async def fetch(self, cursor: str | None, limit: int = 100) -> FetchResult:
        self.fetches += 1
        if self.hold is not None:
            await self.hold.wait()
        if self.error:
            raise RuntimeError(self.error)
        return FetchResult(records=[], next_cursor=None)


class Instance:
    """A cron service on one database, which a test can restart and reload."""

    def __init__(self, db, monkeypatch) -> None:
        self.db = db
        self.source = FlakySource()
        self.notices: list[dict[str, Any]] = []
        self.service: CronService | None = None
        # The names of the configured sources.
        self.configured = ["mail"]
        monkeypatch.setattr(registry, "build_source_runners", lambda config, db: [
            SourceRunner(self.source if name == "mail" else FlakySource(name), db, schedule=NEVER)
            for name in self.configured
        ])

    async def start(self, notifications: Any = None) -> None:
        self.service = CronService(NerveConfig(), AsyncMock(), self.db)
        self.service.notification_service = notifications or MagicMock(
            send_notification=AsyncMock(side_effect=self._sent),
        )
        await self.service.start()

    async def restart(self) -> None:
        await self.service.stop()
        await self.start()

    async def _sent(self, **notice: Any) -> str:
        self.notices.append(notice)
        return "notif-1"

    @property
    def runner(self) -> SourceRunner:
        return self.service._source_runners[0]

    async def run(self, *errors: str | None) -> None:
        """One scheduled run for each of *errors*, past any backoff."""
        for error in errors:
            self.source.error = error
            self.runner.health.backoff_until = None
            await self.service._run_source_wrapper(self.runner)
        await notices_sent(self.service)

    def told(self) -> list[tuple[str, str]]:
        return [(notice["title"], notice["priority"]) for notice in self.notices]


@pytest_asyncio.fixture
async def instance(db, monkeypatch):
    await ensure_system_principal(db)
    instance = Instance(db, monkeypatch)
    await instance.start()
    yield instance
    await instance.service.stop()


async def test_one_failure_sends_nothing_nor_does_the_success_after_it(instance):
    await instance.run("refused", None)

    assert instance.told() == []
    assert await instance.db.list_source_failures() == []


async def test_a_streak_sends_one_notice_at_its_second_failure_and_one_at_its_end(instance):
    await instance.run("refused", "refused twice")
    assert instance.told() == [FAILED]
    [notice] = instance.notices
    assert "2 runs in a row failed" in notice["body"] and "refused twice" in notice["body"]
    assert notice["stream_wait"] == 10

    await instance.run("refused", "refused", "refused")
    assert instance.runner.health.state == "open"  # for the health page
    assert instance.told() == [FAILED]

    await instance.run(None, None)
    assert instance.told() == [FAILED, WORKS_AGAIN]
    assert await instance.db.list_source_failures() == []

    # The next streak has its own notices.
    await instance.run("refused", "refused", None)
    assert instance.told() == [FAILED, WORKS_AGAIN] * 2


async def test_a_source_run_ends_while_its_notice_waits(instance):
    stream = asyncio.Event()

    async def wait_for_a_stream(**notice: Any) -> str:
        await stream.wait()
        return await instance._sent(**notice)

    instance.service.notification_service.send_notification = AsyncMock(side_effect=wait_for_a_stream)
    instance.source.error = "refused"
    ended: list[bool] = []
    instance.service.add_schedule_listener(lambda: ended.append(stream.is_set()))

    for _ in range(2):
        instance.runner.health.backoff_until = None
        await instance.service._run_source_wrapper(instance.runner)

    assert ended == [False, False]
    assert not instance.runner._lock.locked()
    assert not instance.service._runs.running("source:mail")
    assert [row["status"] for row in await instance.db.get_cron_logs("source:mail")] == ["error", "error"]
    assert instance.told() == []
    stream.set()
    await notices_sent(instance.service)
    assert instance.told() == [FAILED]


async def test_a_restart_repeats_no_notice_and_the_source_recovers_with_one(instance):
    await instance.run("refused", "refused")
    since = instance.runner.health.failing_since

    await instance.restart()

    # Before the first run, the streak is in the report of the jobs.
    [failing] = (await instance.service.job_health()).failing
    assert (failing.job_id, failing.failures, failing.since) == ("source:mail", 2, since)
    assert failing.last_run_at == instance.runner.health.last_error_at > since
    assert instance.runner.health.state == "degraded"

    await instance.run("refused")
    assert instance.told() == [FAILED]
    assert (await instance.service.job_health()).failing[0].since == since

    await instance.restart()
    await instance.run(None)
    assert instance.told() == [FAILED, WORKS_AGAIN]
    assert (await instance.service.job_health()).failing == ()


async def test_failures_before_and_after_a_restart_count_together(instance):
    await instance.run("refused")
    await instance.restart()
    await instance.run("refused")

    assert instance.told() == [FAILED]


async def test_after_a_restart_the_first_run_goes_out_without_a_backoff(instance):
    await instance.run("refused", "refused", "refused")
    assert instance.runner.health.is_backed_off
    fetches = instance.source.fetches

    await instance.restart()
    await instance.service._run_source_wrapper(instance.runner)

    assert instance.source.fetches == fetches + 1
    assert instance.runner.health.is_backed_off


async def test_a_reload_goes_on_with_the_streak_and_drops_the_backoff(instance):
    await instance.run("refused", "refused")
    runner = instance.runner

    await instance.service.reload_sources()

    assert instance.runner is not runner
    assert not instance.runner.health.is_backed_off
    await instance.run("refused")
    assert instance.told() == [FAILED]
    await instance.run(None)
    assert instance.told() == [FAILED, WORKS_AGAIN]


async def test_a_run_that_a_reload_overtakes_does_not_count(instance):
    await instance.run("refused")
    instance.source.hold = asyncio.Event()
    old = instance.runner
    old.health.backoff_until = None
    running = asyncio.create_task(instance.service._run_source_wrapper(old))
    while instance.source.fetches < 2:
        await asyncio.sleep(0)

    await instance.service.reload_sources()
    instance.source.hold.set()
    await running

    assert instance.told() == []
    assert not instance.runner.health.is_backed_off  # the new settings get their run
    [row] = await instance.db.list_source_failures()
    assert row["failures"] == instance.runner.health.consecutive_failures == 1


@pytest.mark.parametrize("how", ["restart", "reload"])
async def test_a_source_that_is_removed_starts_again_when_it_comes_back(instance, how):
    async def apply() -> None:
        await (instance.restart() if how == "restart" else instance.service.reload_sources())

    await instance.run("refused", "refused")
    instance.configured = ["chat"]
    await apply()
    assert await instance.db.list_source_failures() == []

    instance.configured = ["mail"]
    await apply()
    assert (await instance.service.job_health()).failing == ()
    await instance.run(None)
    assert instance.told() == [FAILED]


async def test_a_failed_start_of_the_sources_keeps_their_streaks(instance, monkeypatch):
    await instance.run("refused", "refused")
    since = instance.runner.health.failing_since
    with monkeypatch.context() as broken:
        broken.setattr(registry, "build_source_runners", MagicMock(side_effect=ValueError("bad config")))
        await instance.restart()
        assert instance.service._source_runners == []

    await instance.service.reload_sources()

    assert (await instance.service.job_health()).failing[0].since == since
    await instance.run(None)
    assert instance.told() == [FAILED, WORKS_AGAIN]


@pytest.mark.parametrize("step", ["fetch", "store"])
async def test_an_exception_without_text_is_a_failure(instance, monkeypatch, step):
    await instance.run("refused", "refused")
    if step == "fetch":
        monkeypatch.setattr(instance.source, "fetch", AsyncMock(side_effect=TimeoutError()))
    else:
        monkeypatch.setattr(instance.source, "fetch", AsyncMock(return_value=FetchResult(
            records=[SourceRecord(
                id="1", source="mail", record_type="mail", summary="", content="",
                timestamp="2030-01-01T00:00:00Z",
            )], next_cursor="1",
        )))
        monkeypatch.setattr(instance.db, "insert_source_messages", AsyncMock(side_effect=TimeoutError()))

    await instance.run(None)

    assert instance.told() == [FAILED]
    assert instance.runner.health.last_error == "TimeoutError"
    assert (await instance.db.list_source_failures())[0]["failures"] == 3


async def test_the_streak_is_stored_without_the_error_text(instance):
    await instance.run("refused: a private address")

    [row] = await instance.db.list_source_failures()
    assert set(row) == {"source", "failures", "failing_since", "last_failure_at", "notified"}
    assert (row["source"], row["failures"], row["notified"]) == ("mail", 1, False)


async def test_a_streak_that_cannot_be_stored_does_not_change_the_run_or_the_notice(instance, monkeypatch):
    monkeypatch.setattr(instance.db, "save_source_failures", AsyncMock(side_effect=RuntimeError("locked")))

    await instance.run("refused", "refused")

    assert instance.told() == [FAILED]
    assert instance.runner.health.consecutive_failures == 2


async def test_a_silence_rule_on_the_source_mutes_both_notices(instance):
    """With the real notification service: a muted source stays muted."""
    await instance.service.stop()
    engine = MagicMock()
    engine.router.get_channel.return_value = None
    engine.get_channel_runtime.return_value = None
    await instance.start(NotificationService(NerveConfig(), instance.db, engine))
    await instance.db.create_silence(silence_id="sil-1", pattern="^Source mail")

    await instance.run("refused", "refused", None)

    rows = await instance.db.list_notifications()
    assert {(row["title"], row["status"]) for row in rows} == {
        ("Source mail failed", "silenced"), ("Source mail works again", "silenced"),
    }

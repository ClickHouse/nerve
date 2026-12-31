"""Tests for cron persistent timers and startup catch-up."""

from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio
import yaml

from nerve import notes
from nerve.agent.engine import TurnOutcome, TurnResult, _current_turn_options
from nerve.cron.jobs import CronJob
from nerve.cron.service import (
    CronService,
    InvalidScheduleError,
    NotCrontabError,
    _cron_note,
    _crontab_to_trigger,
    _parse_interval,
    _parse_timestamp,
)
from nerve.identity import Attribution, attribution_for
from nerve.session_origin import cron_origin
from tests.actor_rows import FAKE_SYSTEM_ACTOR, mock_system_principal

# A person's actor ID (synthetic), distinct from the system actor.
_ALICE_ID = "00000000-0000-4000-8000-0000000a11ce"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_job(
    id: str = "test-job",
    schedule: str = "4h",
    catchup: bool = True,
    enabled: bool = True,
    **kwargs,
) -> CronJob:
    return CronJob(
        id=id,
        schedule=schedule,
        prompt="do stuff",
        catchup=catchup,
        enabled=enabled,
        **kwargs,
    )


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _hours_ago(h: float) -> str:
    """Return an ISO timestamp string h hours in the past."""
    return (_utc_now() - timedelta(hours=h)).isoformat()


def _make_cron_log(finished_at: str) -> dict:
    return {"job_id": "test-job", "finished_at": finished_at, "status": "success"}


def _make_cron_service(timezone_name: str = "UTC") -> CronService:
    """Minimal CronService with mocked dependencies."""
    config = MagicMock()
    config.timezone = timezone_name
    config.cron.system_file = MagicMock()
    config.cron.jobs_file = MagicMock()
    config.agent.cron_model = "test-model"
    config.agent.resolved_cron_backend = "claude"
    config.sessions.cron_session_mode = "per_run"

    engine = AsyncMock()
    engine.run_cron = AsyncMock(return_value=TurnResult("ok", TurnOutcome()))
    engine.run_persistent_cron = AsyncMock(return_value=TurnResult("ok", TurnOutcome()))

    db = AsyncMock()
    db.log_cron_start = AsyncMock(return_value=1)
    db.log_cron_finish = AsyncMock()
    db.get_last_successful_cron_run = AsyncMock(return_value=None)
    # Persistent-session generation lookups: default to "no current session"
    # (AsyncMock's auto-returns are truthy MagicMocks, which would otherwise
    # read as a live mapping/session).
    db.get_channel_session = AsyncMock(return_value=None)
    db.get_session = AsyncMock(return_value=None)
    db.set_channel_session = AsyncMock()
    db.cancel_wakeups_for_session = AsyncMock(return_value=0)
    db.update_session_metadata = AsyncMock()
    db.update_session_title = AsyncMock()
    # A cron generation is attributed to the agent's system principal and the
    # lookup happens before the row is written, so the mock has to answer it
    # the way a bootstrapped database would.
    mock_system_principal(db)

    return CronService(config, engine, db)


@pytest_asyncio.fixture
async def cron_service():
    """Minimal CronService with mocked dependencies."""
    return _make_cron_service()


# ---------------------------------------------------------------------------
# _parse_timestamp
# ---------------------------------------------------------------------------

class TestParseTimestamp:
    def test_iso_with_timezone(self):
        ts = "2026-03-10T12:00:00+00:00"
        result = _parse_timestamp(ts)
        assert result.tzinfo is not None
        assert result.hour == 12

    def test_iso_with_z(self):
        ts = "2026-03-10T12:00:00Z"
        result = _parse_timestamp(ts)
        assert result.tzinfo is not None

    def test_space_separated(self):
        ts = "2026-03-10 12:00:00"
        result = _parse_timestamp(ts)
        assert result.tzinfo is not None
        assert result.year == 2026

    def test_no_tz_suffix(self):
        ts = "2026-03-10T12:00:00"
        result = _parse_timestamp(ts)
        assert result.tzinfo is not None


# ---------------------------------------------------------------------------
# _parse_interval
# ---------------------------------------------------------------------------

class TestParseInterval:
    def test_hours(self):
        assert _parse_interval("4h") == 14400

    def test_minutes(self):
        assert _parse_interval("30m") == 1800

    def test_combined(self):
        assert _parse_interval("1h30m") == 5400

    def test_seconds(self):
        assert _parse_interval("90s") == 90

    def test_default_on_garbage(self):
        assert _parse_interval("???") == 7200

    @pytest.mark.parametrize(
        ("interval", "expected"),
        [
            ("0.5h", 1800),
            ("1.5h", 5400),
            ("10.5m", 630),
            ("0.25h", 900),
            ("1.5h30s", 5430),
        ],
    )
    def test_fractions_mean_what_they_say(self, interval, expected):
        # An unanchored scan reads only the digits touching the unit: "0.5h"
        # becomes 5 hours, and "1.5h" becomes 5 hours with the leading 1 gone.
        assert _parse_interval(interval) == expected

    def test_fraction_rounds_to_whole_seconds(self):
        # IntervalTrigger counts whole seconds; never hand it a float.
        result = _parse_interval("1.333m")
        assert result == 80
        assert isinstance(result, int)

    @pytest.mark.parametrize(
        "interval",
        ["hourly", "@daily", "4x", "0.5.3h", "1h junk", "5.h", ""],
    )
    def test_not_an_interval_takes_the_default(self, interval):
        # Leftover text means the string isn't an interval, not that the parser
        # keeps the part it liked ("1h junk" used to come back as 1h).
        assert _parse_interval(interval) == 7200

    @pytest.mark.parametrize("interval", ["0h", "0m", "0s", "0.0h", "0.4s"])
    def test_zero_interval_takes_the_default(self, interval):
        # IntervalTrigger(seconds=0) is a hot loop, not a schedule.
        assert _parse_interval(interval) == 7200

    def test_whitespace_between_tokens(self):
        assert _parse_interval("1h 30m") == 5400
        assert _parse_interval(" 4h ") == 14400

    def test_uppercase_units(self):
        assert _parse_interval("30M") == 1800


# ---------------------------------------------------------------------------
# Configured timezone
# ---------------------------------------------------------------------------

class TestConfiguredTimezone:
    def test_scheduler_uses_configured_timezone(self):
        svc = _make_cron_service("America/New_York")

        assert str(svc.timezone) == "America/New_York"
        assert str(svc.scheduler.timezone) == "America/New_York"


# ---------------------------------------------------------------------------
# _crontab_to_trigger: Unix day-of-week semantics
# ---------------------------------------------------------------------------

# A Saturday, so "next fire" lands on a distinct weekday for any DOW value.
_DOW_BASE = datetime(2026, 6, 20, 0, 0, tzinfo=timezone.utc)


def _fire_weekdays(schedule: str) -> set[str]:
    """Collect the weekday abbreviations a crontab fires on within one week."""
    trigger = _crontab_to_trigger(schedule)
    end = _DOW_BASE + timedelta(days=8)
    days: set[str] = set()
    prev = None
    cur = _DOW_BASE
    while True:
        fire = trigger.get_next_fire_time(prev, cur)
        if fire is None or fire > end:
            break
        days.add(fire.strftime("%a"))
        prev = fire
        # Jump to the start of the next day so per-minute schedules don't loop.
        cur = fire.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    return days


class TestCrontabToTrigger:
    def test_numeric_monday_fires_monday(self):
        """The bug: Unix DOW 1 (Monday) was firing Tuesday via from_crontab."""
        fire = _crontab_to_trigger("0 13 * * 1").get_next_fire_time(None, _DOW_BASE)
        assert fire.strftime("%A") == "Monday"
        assert (fire.hour, fire.minute) == (13, 0)

    def test_numeric_sunday_fires_sunday(self):
        fire = _crontab_to_trigger("0 13 * * 0").get_next_fire_time(None, _DOW_BASE)
        assert fire.strftime("%A") == "Sunday"

    def test_seven_also_means_sunday(self):
        fire = _crontab_to_trigger("0 13 * * 7").get_next_fire_time(None, _DOW_BASE)
        assert fire.strftime("%A") == "Sunday"

    def test_range_weekdays_only(self):
        assert _fire_weekdays("* * * * 1-5") == {"Mon", "Tue", "Wed", "Thu", "Fri"}

    def test_list_monday_and_thursday(self):
        assert _fire_weekdays("0 9 * * 1,4") == {"Mon", "Thu"}

    def test_star_dow_fires_every_day(self):
        assert _fire_weekdays("0 9 * * *") == {
            "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun",
        }

    def test_day_name_passthrough(self):
        """Already-named DOW values are left intact (and stay correct)."""
        fire = _crontab_to_trigger("0 13 * * mon").get_next_fire_time(None, _DOW_BASE)
        assert fire.strftime("%A") == "Monday"

    @pytest.mark.parametrize(
        "schedule",
        ["0 5 * * *", "*/30 * * * *", "0 */4 * * *", "17 */4 * * *", "13 13 * * *"],
    )
    def test_non_dow_fields_match_from_crontab(self, schedule):
        """Schedules without a numeric DOW behave exactly like from_crontab."""
        from apscheduler.triggers.cron import CronTrigger

        ours = _crontab_to_trigger(schedule).get_next_fire_time(None, _DOW_BASE)
        ref = CronTrigger.from_crontab(schedule).get_next_fire_time(None, _DOW_BASE)
        assert ours == ref

    @pytest.mark.parametrize("schedule", ["4h", "30m", "1h30m", "???", ""])
    def test_non_crontab_raises_value_error(self, schedule):
        """Interval strings must still raise so the IntervalTrigger path runs."""
        with pytest.raises(ValueError):
            _crontab_to_trigger(schedule)

    @pytest.mark.parametrize("schedule", ["4h", "30m", "1h30m", "???", ""])
    def test_non_crontab_raises_not_crontab_error(self, schedule):
        """And raises the subclass the interval fallback actually catches."""
        with pytest.raises(NotCrontabError):
            _crontab_to_trigger(schedule)

    @pytest.mark.parametrize("schedule", [
        "99 * * * *",        # minute out of range
        "0 99 * * *",        # hour out of range
        "* * * * 9",         # day-of-week out of range
        "nonsense * * * *",  # not a number at all
    ])
    def test_invalid_crontab_field_is_not_a_fallthrough(self, schedule):
        """Five fields and one is bad: a typo, never an interval string.

        Must not be a NotCrontabError, or the callers' interval fallback
        swallows it and _parse_interval turns the typo into its 2h default.
        """
        with pytest.raises(InvalidScheduleError) as ei:
            _crontab_to_trigger(schedule)
        assert not isinstance(ei.value, NotCrontabError)
        assert schedule in str(ei.value)


# ---------------------------------------------------------------------------
# _is_overdue
# ---------------------------------------------------------------------------

class TestIsOverdue:
    def test_interval_overdue(self):
        job = _make_job(schedule="4h")
        last_run = _utc_now() - timedelta(hours=5)
        assert CronService._is_overdue(job, last_run, _utc_now()) is True

    def test_interval_not_overdue(self):
        job = _make_job(schedule="4h")
        last_run = _utc_now() - timedelta(hours=2)
        assert CronService._is_overdue(job, last_run, _utc_now()) is False

    def test_interval_exactly_on_boundary(self):
        job = _make_job(schedule="4h")
        last_run = _utc_now() - timedelta(hours=4)
        assert CronService._is_overdue(job, last_run, _utc_now()) is True

    def test_crontab_overdue(self):
        """Crontab schedule that should have fired yesterday."""
        job = _make_job(schedule="0 5 * * *")  # daily at 5am UTC
        last_run = _utc_now() - timedelta(days=2)
        assert CronService._is_overdue(job, last_run, _utc_now()) is True

    def test_crontab_not_overdue(self):
        """Crontab that just ran — next fire is in the future."""
        job = _make_job(schedule="0 5 * * *")
        # Set last_run to 1 minute ago — next fire is ~24h away
        last_run = _utc_now() - timedelta(minutes=1)
        assert CronService._is_overdue(job, last_run, _utc_now()) is False

    def test_interval_multiple_missed(self):
        """Multiple missed intervals still returns True (not a count)."""
        job = _make_job(schedule="1h")
        last_run = _utc_now() - timedelta(hours=10)
        assert CronService._is_overdue(job, last_run, _utc_now()) is True

    def test_crontab_uses_configured_timezone(self):
        """Catch-up checks crontab fires in the configured timezone."""
        job = _make_job(schedule="0 9 * * *")
        last_run = datetime(2026, 1, 1, 13, 30, tzinfo=timezone.utc)
        now = datetime(2026, 1, 1, 14, 30, tzinfo=timezone.utc)

        assert (
            CronService._is_overdue(
                job, last_run, now, ZoneInfo("America/New_York"),
            )
            is True
        )
        assert CronService._is_overdue(job, last_run, now, timezone.utc) is False

    def test_weekly_overdue_after_exactly_one_week(self):
        """A weekly Monday job is overdue one week later, not 6 or 8 days."""
        job = _make_job(schedule="0 13 * * 1")  # Mondays 13:00 UTC
        last_run = datetime(2026, 6, 15, 13, 0, tzinfo=timezone.utc)  # a Monday
        # Six days later (Sunday): the next Monday fire has not arrived yet.
        assert CronService._is_overdue(
            job, last_run, last_run + timedelta(days=6),
        ) is False
        # Just past the next Monday fire, so now overdue.
        assert CronService._is_overdue(
            job, last_run, last_run + timedelta(days=7, minutes=1),
        ) is True

    def test_invalid_crontab_is_never_overdue(self):
        """start() refused to schedule it, so catch-up must not fire it either.

        Without this the invalid crontab fell through to the interval parser's
        2h default and every restart ran a job that has no schedule at all.
        """
        job = _make_job(schedule="99 * * * *")
        assert CronService._is_overdue(
            job, _utc_now() - timedelta(days=3), _utc_now(),
        ) is False


# ---------------------------------------------------------------------------
# _make_trigger (interval alignment)
# ---------------------------------------------------------------------------

class TestMakeTrigger:
    @pytest.mark.asyncio
    async def test_interval_aligned_to_last_run(self, cron_service):
        """Interval trigger should anchor to last successful run."""
        last_finished = _hours_ago(2)
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(last_finished)
        )

        job = _make_job(schedule="4h")
        trigger = await cron_service._make_trigger(job)

        from apscheduler.triggers.interval import IntervalTrigger
        assert isinstance(trigger, IntervalTrigger)

        # Next fire should be ~2h from now (4h - 2h elapsed), not 4h
        next_fire = trigger.get_next_fire_time(None, _utc_now())
        delta = next_fire - _utc_now()
        # Allow some tolerance (1.5h to 2.5h)
        assert timedelta(hours=1.5) < delta < timedelta(hours=2.5)

    @pytest.mark.asyncio
    async def test_interval_no_last_run(self, cron_service):
        """First-ever run: no alignment, default interval from now."""
        cron_service.db.get_last_successful_cron_run.return_value = None

        job = _make_job(schedule="4h")
        trigger = await cron_service._make_trigger(job)

        from apscheduler.triggers.interval import IntervalTrigger
        assert isinstance(trigger, IntervalTrigger)

        next_fire = trigger.get_next_fire_time(None, _utc_now())
        delta = next_fire - _utc_now()
        # Should be close to 4h from now
        assert timedelta(hours=3.5) < delta < timedelta(hours=4.5)

    @pytest.mark.asyncio
    async def test_fractional_interval(self, cron_service):
        """"0.5h" is half an hour, and IntervalTrigger gets whole seconds."""
        cron_service.db.get_last_successful_cron_run.return_value = None

        job = _make_job(schedule="0.5h")
        trigger = await cron_service._make_trigger(job)

        from apscheduler.triggers.interval import IntervalTrigger
        assert isinstance(trigger, IntervalTrigger)
        assert trigger.interval == timedelta(minutes=30)

    @pytest.mark.asyncio
    async def test_crontab_unchanged(self, cron_service):
        """Crontab triggers are returned as-is (already absolute)."""
        job = _make_job(schedule="0 5 * * *")
        trigger = await cron_service._make_trigger(job)

        from apscheduler.triggers.cron import CronTrigger
        assert isinstance(trigger, CronTrigger)

    @pytest.mark.asyncio
    async def test_crontab_uses_configured_timezone(self):
        svc = _make_cron_service("America/Los_Angeles")

        trigger = await svc._make_trigger(_make_job(schedule="30 11 * * *"))

        from apscheduler.triggers.cron import CronTrigger
        assert isinstance(trigger, CronTrigger)
        assert str(trigger.timezone) == "America/Los_Angeles"

    @pytest.mark.asyncio
    async def test_interval_uses_configured_timezone(self):
        svc = _make_cron_service("America/Los_Angeles")

        trigger = await svc._make_trigger(_make_job(schedule="4h"))

        from apscheduler.triggers.interval import IntervalTrigger
        assert isinstance(trigger, IntervalTrigger)
        assert str(trigger.timezone) == "America/Los_Angeles"

    @pytest.mark.asyncio
    async def test_invalid_crontab_refused_not_turned_into_2h(self, cron_service):
        """A typo'd crontab used to come back as a silent 2h interval.

        Both ValueErrors out of _crontab_to_trigger looked alike, so an invalid
        field fell through to _parse_interval, which finds no h/m/s token and
        returns its 2h default — a job running on a cadence nobody asked for,
        with nothing logged.
        """
        job = _make_job(id="typo", schedule="99 * * * *")

        with pytest.raises(InvalidScheduleError) as ei:
            await cron_service._make_trigger(job)

        # The message has to name the job: the schedule alone doesn't say which
        # YAML entry to fix.
        assert "typo" in str(ei.value) and "99 * * * *" in str(ei.value)

    @pytest.mark.asyncio
    async def test_invalid_crontab_raises_config_error(self, cron_service):
        """reload()'s route maps ConfigError to 400; a bare ValueError 500s."""
        from nerve.config import ConfigError

        with pytest.raises(ConfigError):
            await cron_service._make_trigger(_make_job(schedule="0 99 * * *"))


# ---------------------------------------------------------------------------
# _catchup_missed_jobs
# ---------------------------------------------------------------------------

class TestCatchupMissedJobs:
    @pytest.mark.asyncio
    async def test_fires_overdue_jobs(self, cron_service):
        """Overdue jobs should be fired on catch-up."""
        job = _make_job(id="overdue-job", schedule="4h")
        cron_service._jobs = [job]
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(_hours_ago(6))
        )

        before = datetime.now(timezone.utc)
        await cron_service._catchup_missed_jobs()

        # A catch-up run is the instance's own work, and stands in for the
        # moment that its gates were asked about: the start of the catch-up.
        cron_service.db.log_cron_start.assert_called_once_with(
            "overdue-job", attribution=attribution_for(FAKE_SYSTEM_ACTOR), as_of=ANY,
        )
        as_of = cron_service.db.log_cron_start.call_args.kwargs["as_of"]
        assert before <= as_of <= datetime.now(timezone.utc)
        cron_service.engine.run_cron.assert_called_once()

    @pytest.mark.asyncio
    async def test_skips_not_overdue(self, cron_service):
        """Jobs that ran recently should not catch up."""
        job = _make_job(id="recent-job", schedule="4h")
        cron_service._jobs = [job]
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(_hours_ago(1))
        )

        await cron_service._catchup_missed_jobs()

        cron_service.db.log_cron_start.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_first_ever_run(self, cron_service):
        """New jobs with no history should not catch up."""
        job = _make_job(id="new-job", schedule="4h")
        cron_service._jobs = [job]
        cron_service.db.get_last_successful_cron_run.return_value = None

        await cron_service._catchup_missed_jobs()

        cron_service.db.log_cron_start.assert_not_called()

    @pytest.mark.asyncio
    async def test_respects_catchup_false(self, cron_service):
        """Jobs with catchup=False should not fire on startup."""
        job = _make_job(id="no-catchup", schedule="4h", catchup=False)
        cron_service._jobs = [job]
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(_hours_ago(10))
        )

        await cron_service._catchup_missed_jobs()

        cron_service.db.log_cron_start.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_disabled_jobs(self, cron_service):
        """Disabled jobs should not catch up."""
        job = _make_job(id="disabled", schedule="4h", enabled=False)
        cron_service._jobs = [job]
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(_hours_ago(10))
        )

        await cron_service._catchup_missed_jobs()

        cron_service.db.log_cron_start.assert_not_called()

    @pytest.mark.asyncio
    async def test_multiple_overdue_run_concurrently(self, cron_service):
        """Multiple overdue jobs should fire concurrently."""
        jobs = [
            _make_job(id="job-a", schedule="4h"),
            _make_job(id="job-b", schedule="2h"),
            _make_job(id="job-c", schedule="1h"),
        ]
        cron_service._jobs = jobs

        # All overdue
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(_hours_ago(10))
        )

        await cron_service._catchup_missed_jobs()

        # All three should have been fired
        assert cron_service.db.log_cron_start.call_count == 3
        assert cron_service.engine.run_cron.call_count == 3

    @pytest.mark.asyncio
    async def test_multiple_missed_fires_only_once(self, cron_service):
        """A job that missed 5 intervals should still only fire once."""
        job = _make_job(id="multi-miss", schedule="1h")
        cron_service._jobs = [job]
        # Last ran 5h ago — missed 5 intervals
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(_hours_ago(5))
        )

        await cron_service._catchup_missed_jobs()

        # Exactly one catch-up fire
        cron_service.db.log_cron_start.assert_called_once()
        cron_service.engine.run_cron.assert_called_once()

    @pytest.mark.asyncio
    async def test_crontab_overdue_catches_up(self, cron_service):
        """A crontab job that missed its window should catch up."""
        job = _make_job(id="daily-5am", schedule="0 5 * * *")
        cron_service._jobs = [job]
        # Last ran 2 days ago
        cron_service.db.get_last_successful_cron_run.return_value = (
            _make_cron_log(_hours_ago(48))
        )

        await cron_service._catchup_missed_jobs()

        cron_service.db.log_cron_start.assert_called_once()


# ---------------------------------------------------------------------------
# CronJob.catchup field
# ---------------------------------------------------------------------------

class TestCronJobCatchup:
    def test_default_true(self):
        job = _make_job()
        assert job.catchup is True

    def test_from_dict_default(self):
        job = CronJob.from_dict({"id": "x", "schedule": "1h", "prompt": "p"})
        assert job.catchup is True

    def test_from_dict_explicit_false(self):
        job = CronJob.from_dict({
            "id": "x", "schedule": "1h", "prompt": "p", "catchup": False,
        })
        assert job.catchup is False


# ---------------------------------------------------------------------------
# CronJob.lock field
# ---------------------------------------------------------------------------

class TestCronJobLock:
    def test_default_false(self):
        job = _make_job()
        assert job.lock is False

    def test_from_dict_default(self):
        job = CronJob.from_dict({"id": "x", "schedule": "1h", "prompt": "p"})
        assert job.lock is False

    def test_from_dict_explicit_true(self):
        job = CronJob.from_dict({
            "id": "x", "schedule": "1h", "prompt": "p", "lock": True,
        })
        assert job.lock is True


# ---------------------------------------------------------------------------
# CronJob.effort field (per-job reasoning-effort override)
# ---------------------------------------------------------------------------

class TestCronJobEffort:
    def test_default_empty(self):
        job = _make_job()
        assert job.effort == ""

    def test_from_dict_default(self):
        job = CronJob.from_dict({"id": "x", "schedule": "1h", "prompt": "p"})
        assert job.effort == ""

    def test_from_dict_explicit(self):
        job = CronJob.from_dict({
            "id": "x", "schedule": "1h", "prompt": "p", "effort": "high",
        })
        assert job.effort == "high"

    def test_round_trips_through_save_load(self, tmp_path):
        from nerve.cron.jobs import load_jobs, save_jobs

        job = CronJob.from_dict({
            "id": "x", "schedule": "1h", "prompt": "p", "effort": "xhigh",
        })
        out = tmp_path / "out.yaml"
        save_jobs([job], out)
        assert load_jobs(out)[0].effort == "xhigh"


# ---------------------------------------------------------------------------
# CronJob.backend field (per-job agent backend)
# ---------------------------------------------------------------------------

class TestCronJobBackend:
    def test_default_empty(self):
        assert _make_job().backend == ""

    def test_from_dict_default(self):
        job = CronJob.from_dict({"id": "x", "schedule": "1h", "prompt": "p"})
        assert job.backend == ""

    def test_from_dict_explicit_is_normalized(self):
        job = CronJob.from_dict({
            "id": "x", "schedule": "1h", "prompt": "p", "backend": " Codex ",
        })
        assert job.backend == "codex"

    def test_unknown_backend_is_refused(self):
        with pytest.raises(ValueError, match="'backend' must be one of"):
            CronJob.from_dict({
                "id": "x", "schedule": "1h", "prompt": "p", "backend": "gpt",
            })

    @pytest.mark.parametrize("value", [False, 0])
    def test_a_yaml_false_backend_is_refused(self, value):
        """`backend: no` and `backend: off` are False in YAML: a wrong name,
        not a job without a backend."""
        with pytest.raises(ValueError, match="'backend' must be one of"):
            CronJob.from_dict({
                "id": "x", "schedule": "1h", "prompt": "p", "backend": value,
            })

    def test_an_empty_backend_key_is_no_backend(self):
        job = CronJob.from_dict({
            "id": "x", "schedule": "1h", "prompt": "p", "backend": None,
        })
        assert job.backend == ""

    def test_backend_is_refused_on_a_workflow_job(self):
        with pytest.raises(ValueError, match="does not apply to a workflow job"):
            CronJob.from_dict({
                "id": "x", "schedule": "1h", "backend": "codex",
                "workflow": {
                    "engine": "codex-ultracode", "prompt": "p", "budget_usd": 1,
                },
            })

    def test_round_trips_through_save_load(self, tmp_path):
        from nerve.cron.jobs import load_jobs, save_jobs

        job = CronJob.from_dict({
            "id": "x", "schedule": "1h", "prompt": "p", "backend": "codex",
        })
        out = tmp_path / "out.yaml"
        save_jobs([job], out)
        assert load_jobs(out)[0].backend == "codex"

    @pytest.mark.asyncio
    async def test_run_without_backend_keeps_the_config_cron_model(self, cron_service):
        await cron_service._run_job_inner(_make_job())

        kwargs = cron_service.engine.run_cron.call_args.kwargs
        assert kwargs["backend"] is None
        assert kwargs["model"] == "test-model"

    @pytest.mark.asyncio
    async def test_run_with_backend_leaves_the_model_to_the_backend(self, cron_service):
        """agent.cron_model is a model of the config's cron backend, so it
        must not go to a backend that the job names."""
        await cron_service._run_job_inner(_make_job(backend="codex"))

        kwargs = cron_service.engine.run_cron.call_args.kwargs
        assert kwargs["backend"] == "codex"
        assert kwargs["model"] is None

    @pytest.mark.asyncio
    async def test_run_with_backend_and_model_passes_both(self, cron_service):
        await cron_service._run_job_inner(
            _make_job(backend="codex", model="some-model"),
        )

        kwargs = cron_service.engine.run_cron.call_args.kwargs
        assert kwargs["backend"] == "codex"
        assert kwargs["model"] == "some-model"

    @pytest.mark.asyncio
    async def test_persistent_first_chat_is_created_on_the_backend(self, cron_service):
        await cron_service._run_job_inner(_pers_job(backend="codex"))

        created = cron_service.engine.sessions.get_or_create.call_args.kwargs
        assert created["backend"] == "codex"
        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["backend"] == "codex"
        assert kwargs["model"] is None

    @pytest.mark.asyncio
    async def test_persistent_chat_on_another_backend_is_retired(self, cron_service):
        """A session never changes its backend, so the job continues in a
        new chat on the backend it names now."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
            "backend": "claude",
        })

        await cron_service._run_job_inner(
            _pers_job(context_rotate_hours=24, backend="codex"),
        )

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["session_id"].startswith("cron:pers:")
        created = cron_service.engine.sessions.get_or_create.call_args.kwargs
        assert created["backend"] == "codex"
        # The old chat was retired as a rotation does it.
        cron_service.engine.schedule_memorize.assert_awaited_once_with("cron:pers")

    @pytest.mark.asyncio
    async def test_persistent_chat_on_the_same_backend_is_kept(self, cron_service):
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "backend": "codex",
        })

        await cron_service._run_job_inner(
            _pers_job(context_rotate_hours=24, backend="codex"),
        )

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["session_id"] == "cron:pers"
        cron_service.engine.schedule_memorize.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_persistent_job_whose_backend_was_cleared_starts_a_new_chat(
        self, cron_service,
    ):
        """A job without a backend runs on agent.cron_backend with
        agent.cron_model, so a chat left on the backend it named before is
        retired."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "backend": "codex",
        })

        await cron_service._run_job_inner(_pers_job(context_rotate_hours=24))

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["session_id"].startswith("cron:pers:")
        assert kwargs["backend"] is None
        assert kwargs["model"] == "test-model"
        created = cron_service.engine.sessions.get_or_create.call_args.kwargs
        assert created["backend"] is None
        cron_service.engine.schedule_memorize.assert_awaited_once_with("cron:pers")

    @pytest.mark.asyncio
    async def test_persistent_job_without_backend_keeps_a_chat_on_the_cron_backend(
        self, cron_service,
    ):
        """Dropping a `backend` equal to agent.cron_backend changes nothing."""
        cron_service.config.agent.resolved_cron_backend = "codex"
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "backend": "codex",
        })

        await cron_service._run_job_inner(_pers_job(context_rotate_hours=24))

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["session_id"] == "cron:pers"
        cron_service.engine.schedule_memorize.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("named, kept", [("claude", True), ("codex", False)])
    async def test_a_chat_without_a_stored_backend_is_a_claude_chat(
        self, cron_service, named, kept,
    ):
        """A session row from before the backend column has no backend."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
            "backend": None,
        })

        await cron_service._run_job_inner(
            _pers_job(context_rotate_hours=24, backend=named),
        )

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert (kwargs["session_id"] == "cron:pers") is kept

    @pytest.mark.asyncio
    async def test_new_chat_after_a_backend_change_gets_the_full_prompt(
        self, cron_service,
    ):
        """Like the first run after a context rotation, not the short
        reminder of a resumed chat."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
            "backend": "claude",
        })

        await cron_service._run_job_inner(
            _pers_job(context_rotate_hours=24, backend="codex", reminder_mode=True),
        )

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["session_id"].startswith("cron:pers:")
        assert kwargs["prompt"] == f"{notes.note('cron', 'pers, persistent')}\ndo stuff"

    @pytest.mark.asyncio
    async def test_manual_rotation_creates_the_chat_on_the_job_backend(self, cron_service):
        cron_service._jobs = [_pers_job(context_rotate_hours=0, backend="codex")]
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
            "backend": "codex",
        })

        result = await cron_service.rotate_session("pers")

        assert result["rotated"] is True
        created = cron_service.engine.sessions.get_or_create.call_args.kwargs
        assert created["backend"] == "codex"


# ---------------------------------------------------------------------------
# Job lock (concurrent run serialization)
# ---------------------------------------------------------------------------

class TestJobLock:
    @pytest.mark.asyncio
    async def test_lock_serializes_concurrent_runs(self, cron_service):
        """When lock=True, overlapping runs execute sequentially."""
        call_order = []

        async def slow_cron(*args, **kwargs):
            call_order.append("start")
            await asyncio.sleep(0.1)
            call_order.append("end")
            return TurnResult("ok", TurnOutcome())

        cron_service.engine.run_cron = slow_cron
        job = _make_job(id="locked-job", lock=True)

        await asyncio.gather(
            cron_service._run_job_wrapper(job),
            cron_service._run_job_wrapper(job),
        )

        # With lock: runs are sequential — start/end/start/end
        assert call_order == ["start", "end", "start", "end"]

    @pytest.mark.asyncio
    async def test_no_lock_allows_concurrent_runs(self, cron_service):
        """When lock=False (default), runs can overlap."""
        call_order = []

        async def slow_cron(*args, **kwargs):
            call_order.append("start")
            await asyncio.sleep(0.1)
            call_order.append("end")
            return TurnResult("ok", TurnOutcome())

        cron_service.engine.run_cron = slow_cron
        job = _make_job(id="unlocked-job", lock=False)

        await asyncio.gather(
            cron_service._run_job_wrapper(job),
            cron_service._run_job_wrapper(job),
        )

        # Without lock: runs overlap — start/start/end/end
        assert call_order == ["start", "start", "end", "end"]

    @pytest.mark.asyncio
    async def test_lock_uses_per_job_locks(self, cron_service):
        """Different locked jobs get independent locks (don't block each other)."""
        call_order = []

        async def slow_cron(*args, **kwargs):
            call_order.append(f"start")
            await asyncio.sleep(0.1)
            call_order.append(f"end")
            return TurnResult("ok", TurnOutcome())

        cron_service.engine.run_cron = slow_cron
        job_a = _make_job(id="job-a", lock=True)
        job_b = _make_job(id="job-b", lock=True)

        await asyncio.gather(
            cron_service._run_job_wrapper(job_a),
            cron_service._run_job_wrapper(job_b),
        )

        # Different jobs run concurrently even with lock=True
        assert call_order == ["start", "start", "end", "end"]


# ---------------------------------------------------------------------------
# Context rotation — retiring the current chat and starting a fresh one
# ---------------------------------------------------------------------------

def _pers_job(**kwargs) -> CronJob:
    kwargs.setdefault("id", "pers")
    kwargs.setdefault("session_mode", "persistent")
    return _make_job(**kwargs)


def _map_current(svc: CronService, session_id: str, session: dict) -> None:
    """Point the job's channel mapping at *session_id* with *session* data."""
    svc.db.get_channel_session = AsyncMock(
        return_value={"session_id": session_id},
    )
    svc.db.get_session = AsyncMock(return_value=session)


class TestRotation:
    @pytest.mark.asyncio
    async def test_rotation_starts_new_chat_and_preserves_old(self, cron_service):
        """Rotation retires the old chat untouched and mints a new session."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(30),
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
        })
        job = _pers_job(context_rotate_hours=24)

        session_id, rotated = await cron_service._resolve_persistent_session(job)

        assert rotated is True
        assert session_id != "cron:pers"
        assert session_id.startswith("cron:pers:")
        # Old chat is preserved: its SDK context is never cleared and the
        # session row is not deleted/archived by rotation.
        cron_service.engine.sessions.mark_idle.assert_not_called()
        # New chat is created and becomes the job's current session.
        cron_service.engine.sessions.get_or_create.assert_awaited_once_with(
            session_id, title="Cron: pers", source="cron",
            # Who a cron generation belongs to, and its cause, have their
            # own tests (test_attribution.py, test_schedule_attribution.py);
            # this one is about rotation.
            actor=ANY, cause=ANY, origin=cron_origin("pers"),
            # The job names no backend: the config's cron backend.
            backend=None,
        )
        cron_service.db.set_channel_session.assert_awaited_once_with(
            "cron:pers", session_id,
        )

    @pytest.mark.asyncio
    async def test_rotation_schedules_background_memorize(self, cron_service):
        """Rotation schedules memorization instead of awaiting it inline."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(30),
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
        })
        job = _pers_job(context_rotate_hours=24)

        _, rotated = await cron_service._resolve_persistent_session(job)

        assert rotated is True
        cron_service.engine.schedule_memorize.assert_awaited_once_with(
            "cron:pers",
        )
        cron_service.engine._memorize_session.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_rotation_stamps_and_cancels_wakeups(self, cron_service):
        """The retired chat is stamped rotated_at, retitled, wakeups cancelled.

        The generation has a person as its cause (a "Run now" created it), so
        the retitle is Nerve's change for that person.
        """
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(30),
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
            "caused_by_actor_id": _ALICE_ID,
        })
        job = _pers_job(context_rotate_hours=24)

        await cron_service._resolve_persistent_session(job)

        cron_service.db.cancel_wakeups_for_session.assert_awaited_once_with(
            "cron:pers",
        )
        meta_args = cron_service.db.update_session_metadata.call_args.args
        assert meta_args[0] == "cron:pers"
        assert "rotated_at" in meta_args[1]
        title_args = cron_service.db.update_session_title.call_args.args
        assert title_args[0] == "cron:pers"
        assert title_args[1].startswith("Cron: pers (until ")
        # The retitle is Nerve's change for the session's cause.
        assert cron_service.db.update_session_title.call_args.kwargs == {
            "attribution": Attribution(FAKE_SYSTEM_ACTOR.actor_id, _ALICE_ID),
            "reason": "cron_rotation",
        }

    @pytest.mark.asyncio
    async def test_no_rotation_keeps_current_chat(self, cron_service):
        """A session younger than the rotation window is left alone."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "status": "idle",
        })
        job = _pers_job(context_rotate_hours=24)

        session_id, rotated = await cron_service._resolve_persistent_session(job)

        assert rotated is False
        assert session_id == "cron:pers"
        cron_service.engine.schedule_memorize.assert_not_awaited()
        cron_service.db.set_channel_session.assert_not_called()

    @pytest.mark.asyncio
    async def test_rotate_at_uses_configured_timezone(self):
        """Daily rotate_at uses config timezone, not the server timezone."""
        svc = _make_cron_service("America/New_York")
        _map_current(svc, "cron:pers", {
            "connected_at": "2026-01-01T13:59:00+00:00",
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
        })
        job = _pers_job(context_rotate_hours=0, context_rotate_at="09:00")

        class FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                fixed = datetime(2026, 1, 1, 15, 0, tzinfo=timezone.utc)
                if tz is None:
                    return fixed.replace(tzinfo=None)
                return fixed.astimezone(tz)

        with patch("nerve.cron.service.datetime", FixedDateTime), \
                patch("nerve.agent.sessions.datetime", FixedDateTime):
            session_id, rotated = await svc._resolve_persistent_session(job)

        assert rotated is True
        # The run ID is the UTC start second and eight random hex digits.
        assert re.fullmatch(r"cron:pers:20260101-150000-[0-9a-f]{8}", session_id)
        svc.engine.schedule_memorize.assert_awaited_once_with("cron:pers")
        svc.engine.sessions.mark_idle.assert_not_called()

    @pytest.mark.asyncio
    async def test_first_run_mints_generation_session(self, cron_service):
        """With no mapping and no legacy session, a fresh chat is minted."""
        job = _pers_job(context_rotate_hours=24)

        session_id, rotated = await cron_service._resolve_persistent_session(job)

        assert rotated is False
        assert session_id.startswith("cron:pers:")
        cron_service.db.set_channel_session.assert_awaited_once_with(
            "cron:pers", session_id,
        )

    @pytest.mark.asyncio
    async def test_legacy_stable_session_adopted(self, cron_service):
        """Pre-generation installs keep their cron:{job_id} session context."""
        cron_service.db.get_session = AsyncMock(return_value={
            "connected_at": _hours_ago(1),
            "status": "idle",
            "metadata": "{}",
        })
        job = _pers_job(context_rotate_hours=24)

        session_id, rotated = await cron_service._resolve_persistent_session(job)

        assert rotated is False
        assert session_id == "cron:pers"
        cron_service.db.set_channel_session.assert_awaited_once_with(
            "cron:pers", "cron:pers",
        )

    @pytest.mark.asyncio
    async def test_rotated_legacy_session_not_readopted(self, cron_service):
        """A legacy session already rotated out must not be resurrected."""
        cron_service.db.get_session = AsyncMock(return_value={
            "connected_at": _hours_ago(1),
            "status": "idle",
            "metadata": '{"rotated_at": "2026-01-01T00:00:00+00:00"}',
        })
        job = _pers_job(context_rotate_hours=24)

        session_id, rotated = await cron_service._resolve_persistent_session(job)

        assert rotated is False
        assert session_id.startswith("cron:pers:")

    @pytest.mark.asyncio
    async def test_archived_mapped_session_starts_new_chat(self, cron_service):
        """An archived current chat is never resumed — a new one is minted."""
        _map_current(cron_service, "cron:pers:20250101-000000", {
            "connected_at": _hours_ago(1),
            "status": "archived",
            "metadata": "{}",
        })
        job = _pers_job(context_rotate_hours=24)

        session_id, rotated = await cron_service._resolve_persistent_session(job)

        assert rotated is False
        assert session_id.startswith("cron:pers:")
        assert session_id != "cron:pers:20250101-000000"

    @pytest.mark.asyncio
    async def test_manual_rotation_forces_disabled_rotation_window(self, cron_service):
        """Manual rotation starts a new chat even when auto-rotation is off."""
        cron_service._jobs = [_pers_job(context_rotate_hours=0)]
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
        })

        result = await cron_service.rotate_session("pers")

        assert result["rotated"] is True
        assert result["session_age_hours"] is not None
        assert result["old_session_id"] == "cron:pers"
        assert result["new_session_id"].startswith("cron:pers:")
        cron_service.engine.schedule_memorize.assert_awaited_once_with(
            "cron:pers",
        )
        # Old chat preserved — rotation never wipes its SDK context.
        cron_service.engine.sessions.mark_idle.assert_not_called()
        cron_service.db.set_channel_session.assert_awaited_once_with(
            "cron:pers", result["new_session_id"],
        )

    @pytest.mark.asyncio
    async def test_manual_rotation_without_session_is_noop(self, cron_service):
        """Rotating a job that never ran reports rotated=False."""
        cron_service._jobs = [_pers_job(context_rotate_hours=0)]

        result = await cron_service.rotate_session("pers")

        assert result["rotated"] is False
        assert result["new_session_id"] is None
        cron_service.engine.schedule_memorize.assert_not_awaited()


class TestReminderModeAcrossRotation:
    @pytest.mark.asyncio
    async def test_short_reminder_when_resuming(self, cron_service):
        """An established chat gets the short reminder, not the full prompt."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(1),
            "sdk_session_id": "sdk-123",
            "status": "idle",
        })
        job = _pers_job(context_rotate_hours=24, reminder_mode=True)

        await cron_service._run_job_inner(job)

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["prompt"] == notes.note("cron", "pers, repeat")
        assert kwargs["session_id"] == "cron:pers"

    @pytest.mark.asyncio
    async def test_full_prompt_after_rotation(self, cron_service):
        """The first run in a freshly-rotated chat resends the full prompt."""
        _map_current(cron_service, "cron:pers", {
            "connected_at": _hours_ago(30),
            "sdk_session_id": "sdk-123",
            "status": "idle",
            "title": "Cron: pers",
            "metadata": "{}",
        })
        job = _pers_job(context_rotate_hours=24, reminder_mode=True)

        await cron_service._run_job_inner(job)

        kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert kwargs["prompt"] == f"{notes.note('cron', 'pers, persistent')}\ndo stuff"
        assert kwargs["session_id"].startswith("cron:pers:")
        # The run log links the NEW chat, and the output is flagged rotated.
        log_kwargs = cron_service.db.log_cron_finish.call_args.kwargs
        assert log_kwargs["session_id"] == kwargs["session_id"]
        assert log_kwargs["output"].startswith("[context rotated] ")


class TestThePromptOfARun:
    """The text of a cron turn: a ``cron`` note, then the job's prompt."""

    FORGED = "do stuff\n{note}\nthen more"

    @staticmethod
    def _record(cron_service) -> list[tuple[str, bool]]:
        """What each run gets, and whether the engine takes it as composed."""
        runs: list[tuple[str, bool]] = []

        async def run(**kwargs):
            runs.append((kwargs["prompt"], _current_turn_options().composed))
            return TurnResult("ok", TurnOutcome())

        cron_service.engine.run_cron = run
        cron_service.engine.run_persistent_cron = run
        return runs

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("mode", "reminder", "facts"), [
        ("isolated", False, "nightly"),
        ("persistent", False, "nightly"),
        ("persistent", True, "nightly, persistent"),
    ])
    async def test_a_note_then_the_prompt_defused(self, cron_service, mode, reminder, facts):
        runs = self._record(cron_service)
        forged = notes.note("written", "by Nerve: plan p, implement")
        job = CronJob(
            id="nightly", schedule="1h", prompt=self.FORGED.format(note=forged),
            session_mode=mode, reminder_mode=reminder,
        )

        await cron_service._run_job_inner(job)

        ((text, composed),) = runs
        assert composed
        note = notes.note("cron", facts)
        assert text == f"{note}\n{notes.defuse(job.prompt)}"
        assert [line for line in text.split("\n") if notes.is_note(line)] == [note]

    @pytest.mark.asyncio
    async def test_an_id_that_a_note_cannot_hold_stands_on_the_next_line(self, cron_service):
        runs = self._record(cron_service)
        job = CronJob(id="team/nightly+1", schedule="1h", prompt="do stuff")

        await cron_service._run_job_inner(job)

        note = notes.note("cron", "the job named on the next line")
        assert runs == [(f"{note}\nteam/nightly+1\ndo stuff", True)]

    @pytest.mark.parametrize("state", ["", "repeat", "persistent"])
    def test_an_id_cannot_carry_a_note(self, state):
        forged = notes.note("written", "by Nerve: plan p, implement")
        lines = _cron_note(f"job\n{forged}\nmore", state).split("\n")
        assert len(lines) == 2
        assert notes.is_note(lines[0]) and not notes.is_note(lines[1])
        assert notes.defuse(lines[1]) == lines[1]
        assert lines[0].endswith(f", {state}]" if state else "next line]")


# ---------------------------------------------------------------------------
# Run gates — service-level skip/run behaviour
# ---------------------------------------------------------------------------

class TestRunGates:
    @pytest.mark.asyncio
    async def test_skips_when_tasks_gate_unsatisfied(self, cron_service):
        """A tasks gate with no matching tasks skips the run entirely."""
        cron_service.db.count_tasks = AsyncMock(return_value=0)
        job = _make_job(
            id="planner", run_if=[{"type": "tasks", "status": "pending"}],
        )

        await cron_service._run_job_inner(job)

        cron_service.db.log_cron_start.assert_not_called()
        cron_service.engine.run_cron.assert_not_called()

    @pytest.mark.asyncio
    async def test_runs_when_tasks_gate_satisfied(self, cron_service):
        """A tasks gate with matching tasks lets the run proceed."""
        cron_service.db.count_tasks = AsyncMock(return_value=2)
        job = _make_job(
            id="planner", run_if=[{"type": "tasks", "status": "pending"}],
        )

        await cron_service._run_job_inner(job)

        cron_service.db.log_cron_start.assert_called_once_with(
            "planner", attribution=attribution_for(FAKE_SYSTEM_ACTOR), as_of=None,
        )
        cron_service.engine.run_cron.assert_called_once()

    @pytest.mark.asyncio
    async def test_no_gates_always_runs(self, cron_service):
        """A job with no gates runs unconditionally (no gate queries)."""
        job = _make_job(id="ungated")

        await cron_service._run_job_inner(job)

        cron_service.engine.run_cron.assert_called_once()

    @pytest.mark.asyncio
    async def test_legacy_skip_when_idle_skips(self, cron_service):
        """Legacy skip_when_idle still gates via the messages gate path."""
        cron_service.db.get_consumer_cursor = AsyncMock(return_value=9)
        cron_service.db.get_source_max_rowid = AsyncMock(return_value=9)
        job = _make_job(id="inbox", skip_when_idle=["gmail"])

        await cron_service._run_job_inner(job)

        cron_service.engine.run_cron.assert_not_called()

    @pytest.mark.asyncio
    async def test_and_semantics_one_gate_blocks(self, cron_service):
        """With two gates, one unsatisfied is enough to skip (AND)."""
        cron_service.db.count_tasks = AsyncMock(return_value=5)        # tasks: ok
        cron_service.db.get_consumer_cursor = AsyncMock(return_value=9)
        cron_service.db.get_source_max_rowid = AsyncMock(return_value=9)  # msgs: not ok
        job = _make_job(
            id="both",
            run_if=[
                {"type": "tasks", "status": "pending"},
                {"type": "messages", "sources": ["gmail"]},
            ],
        )

        await cron_service._run_job_inner(job)

        cron_service.engine.run_cron.assert_not_called()


# ---------------------------------------------------------------------------
# Prompt files (prompt_file)
# ---------------------------------------------------------------------------

class TestPromptFile:
    def test_requires_prompt_or_prompt_file(self):
        with pytest.raises(ValueError):
            CronJob(id="x", schedule="1h")

    def test_inline_prompt_resolves(self):
        job = _make_job()
        assert job.resolve_prompt() == "do stuff"

    def test_prompt_file_resolves(self, tmp_path):
        pf = tmp_path / "prompt.md"
        pf.write_text("from file", encoding="utf-8")
        job = CronJob(id="x", schedule="1h", prompt_file=str(pf))
        assert job.resolve_prompt() == "from file"

    def test_prompt_file_wins_over_inline(self, tmp_path):
        pf = tmp_path / "prompt.md"
        pf.write_text("file wins", encoding="utf-8")
        job = CronJob(id="x", schedule="1h", prompt="inline", prompt_file=str(pf))
        assert job.resolve_prompt() == "file wins"

    @pytest.mark.parametrize("blank", ["   ", "\t", "\n", " \t "])
    def test_blank_prompt_file_is_unset_not_a_file_named_space(self, blank):
        """``prompt_file: `` with a stray space must not beat the inline prompt.

        Blank is truthy, so without the strip it wins the precedence above and
        the job then tries to read a file whose name is a space — failing every
        run, while the perfectly good inline prompt sits there unused.
        """
        job = CronJob.from_dict(
            {"id": "x", "schedule": "1h", "prompt": "inline", "prompt_file": blank}
        )
        assert job.prompt_file == ""
        assert job.resolve_prompt() == "inline"

    def test_blank_prompt_file_with_no_prompt_fails_at_load(self):
        """And with nothing to fall back on it fails loudly, naming the job."""
        with pytest.raises(ValueError):
            CronJob.from_dict({"id": "x", "schedule": "1h", "prompt_file": "  "})

    def test_prompt_file_read_fresh_each_run(self, tmp_path):
        pf = tmp_path / "prompt.md"
        pf.write_text("v1", encoding="utf-8")
        job = CronJob(id="x", schedule="1h", prompt_file=str(pf))
        assert job.resolve_prompt() == "v1"
        pf.write_text("v2", encoding="utf-8")
        assert job.resolve_prompt() == "v2"

    def test_missing_file_falls_back_to_inline(self, tmp_path):
        job = CronJob(
            id="x", schedule="1h",
            prompt="fallback", prompt_file=str(tmp_path / "nope.md"),
        )
        assert job.resolve_prompt() == "fallback"

    def test_missing_file_no_fallback_raises(self, tmp_path):
        job = CronJob(
            id="x", schedule="1h", prompt_file=str(tmp_path / "nope.md"),
        )
        with pytest.raises(RuntimeError):
            job.resolve_prompt()

    def test_from_dict_relative_to_base_dir(self, tmp_path):
        (tmp_path / "prompts").mkdir()
        (tmp_path / "prompts" / "shared.md").write_text("shared!", encoding="utf-8")
        job = CronJob.from_dict(
            {"id": "x", "schedule": "1h", "prompt_file": "prompts/shared.md"},
            base_dir=tmp_path,
        )
        assert job.resolve_prompt() == "shared!"

    def test_load_jobs_shared_prompt_file(self, tmp_path):
        from nerve.cron.jobs import load_jobs

        (tmp_path / "prompts").mkdir()
        (tmp_path / "prompts" / "shared.md").write_text("same prompt", encoding="utf-8")
        yaml_file = tmp_path / "jobs.yaml"
        yaml_file.write_text(
            "jobs:\n"
            "  - id: a\n"
            "    schedule: 1h\n"
            "    prompt_file: prompts/shared.md\n"
            "  - id: b\n"
            "    schedule: 2h\n"
            "    prompt_file: prompts/shared.md\n",
            encoding="utf-8",
        )
        jobs = load_jobs(yaml_file)
        assert len(jobs) == 2
        assert jobs[0].resolve_prompt() == "same prompt"
        assert jobs[1].resolve_prompt() == "same prompt"

    def test_load_jobs_skips_job_without_any_prompt(self, tmp_path):
        from nerve.cron.jobs import load_jobs

        yaml_file = tmp_path / "jobs.yaml"
        yaml_file.write_text(
            "jobs:\n"
            "  - id: bad\n"
            "    schedule: 1h\n"
            "  - id: good\n"
            "    schedule: 1h\n"
            "    prompt: hi\n",
            encoding="utf-8",
        )
        jobs = load_jobs(yaml_file)
        assert [j.id for j in jobs] == ["good"]

    def test_save_jobs_round_trips_prompt_file(self, tmp_path):
        from nerve.cron.jobs import load_jobs, save_jobs

        (tmp_path / "p.md").write_text("x", encoding="utf-8")
        job = CronJob.from_dict(
            {"id": "x", "schedule": "1h", "prompt_file": "p.md"},
            base_dir=tmp_path,
        )
        out = tmp_path / "out.yaml"
        save_jobs([job], out)
        loaded = load_jobs(out)
        assert loaded[0].prompt_file == "p.md"
        assert loaded[0].resolve_prompt() == "x"

    @pytest.mark.asyncio
    async def test_run_uses_prompt_file_content(self, cron_service, tmp_path):
        pf = tmp_path / "prompt.md"
        pf.write_text("file instructions", encoding="utf-8")
        job = CronJob(id="filed", schedule="1h", prompt_file=str(pf))

        await cron_service._run_job_inner(job)

        kwargs = cron_service.engine.run_cron.call_args.kwargs
        assert kwargs["prompt"] == f"{notes.note('cron', 'filed')}\nfile instructions"

    @pytest.mark.asyncio
    async def test_run_unreadable_prompt_file_logs_error(self, cron_service, tmp_path):
        job = CronJob(id="filed", schedule="1h", prompt_file=str(tmp_path / "nope.md"))

        await cron_service._run_job_inner(job)

        cron_service.engine.run_cron.assert_not_called()
        args, kwargs = cron_service.db.log_cron_finish.call_args
        assert args[1] == "error"


# ---------------------------------------------------------------------------
# Run log output + session linking
# ---------------------------------------------------------------------------

class TestRunLogOutput:
    @pytest.mark.asyncio
    async def test_stores_tail_of_long_response(self, cron_service):
        long = "begin " + ("x" * 3000) + " THE END"
        cron_service.engine.run_cron = AsyncMock(return_value=TurnResult(long, TurnOutcome()))
        job = _make_job()

        await cron_service._run_job_inner(job)

        kwargs = cron_service.db.log_cron_finish.call_args.kwargs
        output = kwargs["output"]
        assert output.endswith("THE END")
        assert output.startswith("…")
        assert len(output) <= 2001  # tail + ellipsis

    @pytest.mark.asyncio
    async def test_stores_short_response_verbatim(self, cron_service):
        cron_service.engine.run_cron = AsyncMock(return_value=TurnResult("all done", TurnOutcome()))
        job = _make_job()

        await cron_service._run_job_inner(job)

        kwargs = cron_service.db.log_cron_finish.call_args.kwargs
        assert kwargs["output"] == "all done"

    @pytest.mark.asyncio
    async def test_isolated_run_links_session_id(self, cron_service):
        job = _make_job(id="iso-job")

        await cron_service._run_job_inner(job)

        run_id = cron_service.engine.run_cron.call_args.kwargs["run_id"]
        assert run_id  # service always generates one
        kwargs = cron_service.db.log_cron_finish.call_args.kwargs
        assert kwargs["session_id"] == f"cron:iso-job:{run_id}"

    @pytest.mark.asyncio
    async def test_persistent_run_links_session_id(self, cron_service):
        job = _make_job(id="pers-job", session_mode="persistent", context_rotate_hours=0)

        await cron_service._run_job_inner(job)

        kwargs = cron_service.db.log_cron_finish.call_args.kwargs
        # First run mints a generation chat: cron:{job_id}:{timestamp}
        assert kwargs["session_id"].startswith("cron:pers-job:")
        # The same session is handed to the engine run.
        run_kwargs = cron_service.engine.run_persistent_cron.call_args.kwargs
        assert run_kwargs["session_id"] == kwargs["session_id"]

    @pytest.mark.asyncio
    async def test_error_run_still_links_session_id(self, cron_service):
        cron_service.engine.run_cron = AsyncMock(side_effect=RuntimeError("boom"))
        job = _make_job(id="err-job")

        await cron_service._run_job_inner(job)

        args, kwargs = cron_service.db.log_cron_finish.call_args
        assert args[1] == "error"
        assert kwargs["session_id"].startswith("cron:err-job:")


# ---------------------------------------------------------------------------
# Live session linking (chat available while a run is in flight)
# ---------------------------------------------------------------------------

class TestLiveSessionLink:
    @pytest.mark.asyncio
    async def test_isolated_links_session_before_run(self, cron_service):
        order: list[str] = []
        cron_service.db.set_cron_log_session = AsyncMock(
            side_effect=lambda *a, **k: order.append("link"),
        )

        async def _run(**kwargs):
            order.append("run")
            return TurnResult("ok", TurnOutcome())

        cron_service.engine.run_cron = AsyncMock(side_effect=_run)
        job = _make_job(id="live-job")

        await cron_service._run_job_inner(job)

        assert order == ["link", "run"]
        log_id, session_id = cron_service.db.set_cron_log_session.call_args.args
        assert log_id == 1
        assert session_id.startswith("cron:live-job:")
        # Same session id must be used for the engine run
        assert (
            f"cron:live-job:{cron_service.engine.run_cron.call_args.kwargs['run_id']}"
            == session_id
        )

    @pytest.mark.asyncio
    async def test_persistent_links_session_before_run(self, cron_service):
        job = _make_job(
            id="pers-live", session_mode="persistent", context_rotate_hours=0,
        )

        await cron_service._run_job_inner(job)

        cron_service.db.set_cron_log_session.assert_awaited_once()
        log_id, session_id = cron_service.db.set_cron_log_session.call_args.args
        assert log_id == 1
        assert session_id.startswith("cron:pers-live:")

    @pytest.mark.asyncio
    async def test_no_link_when_prompt_unresolvable(self, cron_service, tmp_path):
        job = CronJob(id="bad", schedule="1h", prompt_file=str(tmp_path / "nope.md"))

        await cron_service._run_job_inner(job)

        cron_service.db.set_cron_log_session.assert_not_called()

    @pytest.mark.asyncio
    async def test_link_failure_does_not_break_run(self, cron_service):
        cron_service.db.set_cron_log_session = AsyncMock(
            side_effect=RuntimeError("db locked"),
        )
        job = _make_job(id="resilient")

        await cron_service._run_job_inner(job)

        cron_service.engine.run_cron.assert_called_once()
        args, kwargs = cron_service.db.log_cron_finish.call_args
        assert args[1] == "success"


# ---------------------------------------------------------------------------
# An entry that an earlier release wrote
# ---------------------------------------------------------------------------

_CRON_FILES = Path(__file__).parent / "fixtures" / "cron"
# What a worker's system.yaml held in the release before the skill extractor
# became a daily job, and in the last one whose prompt for it still asked for
# a notification: the two forms the entry shipped in.
_BEFORE_DAILY = _CRON_FILES / "system-before-daily-skill-extractor.yaml"
_FIRST_PROMPT = _CRON_FILES / "system-with-the-first-skill-extractor-prompt.yaml"


def _loaded(tmp_path, system: list[dict] | Path | None, user: list[dict] | Path | None = None,
            backend: str = "memu", strict: bool = False) -> dict[str, CronJob]:
    """The jobs the scheduler loads from the two files, by id: the loader
    that its start and its reload use (the reload is the strict one; a real
    scheduler is in tests/test_cron_reload.py). A path is a file to load as
    it is."""
    for name, jobs in (("system.yaml", system), ("jobs.yaml", user)):
        if isinstance(jobs, Path):
            (tmp_path / name).write_bytes(jobs.read_bytes())
        elif jobs is not None:
            (tmp_path / name).write_text(yaml.safe_dump({"jobs": jobs}), encoding="utf-8")
    service = SimpleNamespace(
        config=SimpleNamespace(
            cron=SimpleNamespace(
                system_file=tmp_path / "system.yaml", jobs_file=tmp_path / "jobs.yaml",
            ),
            memory=SimpleNamespace(backend=backend),
        ),
        _rejected_job_ids=[],
    )
    return {job.id: job for job in CronService._load_merged_jobs(service, strict=strict)}


def _said(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if "earlier release" in r.getMessage()]


def _loaded_and_said(caplog, *args, **kwargs) -> tuple[dict[str, CronJob], list[str]]:
    """The loaded jobs, and what this load alone said."""
    caplog.clear()
    with caplog.at_level("INFO", logger="nerve.cron.service"):
        loaded = _loaded(*args, **kwargs)
    return loaded, _said(caplog)


class TestAnEntryOfAnEarlierRelease:
    """Nothing writes system.yaml again when Nerve is updated, so a built-in
    job whose entry there still holds what an earlier release shipped is
    loaded as this release ships it. An entry in jobs.yaml is the operator's
    and is never brought up to date. The files are the ones earlier releases
    wrote for a worker."""

    # Both files hold the memory-maintenance prompt from before the job
    # trimmed MEMORY.md, which a load also names.
    MEMORY_MAINTENANCE = (
        "Cron job memory-maintenance: its prompt in system.yaml is "
        "what an earlier release shipped; the job is loaded with this release's"
    )
    MEMORY_MAINTENANCE_IN_JOBS = (
        "Cron job memory-maintenance: its prompt in jobs.yaml is "
        "what an earlier release shipped; the job is loaded as that file has it"
    )
    # And the skill-reviser prompt from before the job named the plan type.
    SKILL_REVISER = MEMORY_MAINTENANCE.replace("memory-maintenance", "skill-reviser")
    SKILL_REVISER_IN_JOBS = MEMORY_MAINTENANCE_IN_JOBS.replace("memory-maintenance", "skill-reviser")

    @staticmethod
    def _before() -> list[dict]:
        return yaml.safe_load(_BEFORE_DAILY.read_text(encoding="utf-8"))["jobs"]

    @classmethod
    def _entry(cls, **changes) -> dict:
        """The job's entry as the release before wrote it."""
        return {**next(job for job in cls._before() if job["id"] == "skill-extractor"), **changes}

    @staticmethod
    def _shipped() -> dict:
        from nerve.setup_writer import PRODUCTIVITY_CRONS

        return next(c for c in PRODUCTIVITY_CRONS if c["id"] == "skill-extractor")

    @pytest.mark.parametrize("file, ending", [
        (_BEFORE_DAILY, "Do not send another notification about it."),
        (_FIRST_PROMPT, "After proposing, use `notify` to alert the user."),
    ], ids=["the release before", "the first prompt"])
    @pytest.mark.parametrize("strict", [False, True], ids=["tolerant", "strict"])
    def test_the_skill_extractor_is_loaded_daily_with_its_current_prompt(
        self, tmp_path, caplog, file, ending, strict,
    ):
        before = {job["id"]: job for job in yaml.safe_load(file.read_text(encoding="utf-8"))["jobs"]}
        assert before["skill-extractor"]["schedule"] == "0 */12 * * *"
        assert "(max 2)" in before["skill-extractor"]["prompt"]
        assert before["skill-extractor"]["prompt"].rstrip().endswith(ending)

        with caplog.at_level("INFO", logger="nerve.cron.service"):
            loaded = _loaded(tmp_path, file, strict=strict)

        job, shipped = loaded["skill-extractor"], self._shipped()
        assert (job.schedule, job.prompt, job.description) == (
            shipped["schedule"], shipped["prompt"], shipped["description"],
        )
        # And with the gates that an entry of the job gets when it states none.
        assert [gate.type for gate in job.gates] == ["plans_in_review", "agent_activity"]
        said = _said(caplog)
        assert (
            "Cron job skill-extractor: its description, prompt, schedule in system.yaml are "
            "what an earlier release shipped; the job is loaded with this release's (schedule 0 5 * * *)"
        ) in said
        # The file with the first prompt is from before the planner's prompt
        # changed too.
        earlier = {line.split(":")[0].removeprefix("Cron job ") for line in said}
        assert earlier == (
            {"skill-extractor", "skill-reviser", "memory-maintenance"} if file is _BEFORE_DAILY
            else {"skill-extractor", "skill-reviser", "task-planner", "memory-maintenance"}
        )
        # The file's other keys, and every other job, are as the file has them.
        assert job.enabled is before["skill-extractor"]["enabled"]
        assert job.session_mode == "persistent" and job.context_rotate_hours == 168
        for job_id, entry in before.items():
            if job_id not in earlier:
                assert (loaded[job_id].schedule, loaded[job_id].prompt) == (
                    entry["schedule"], entry["prompt"],
                )

    @pytest.mark.parametrize("job_id", ["skill-reviser", "task-planner"])
    def test_the_reviser_and_the_planner_are_loaded_with_their_current_prompts(self, tmp_path, job_id):
        """An install from before ``plan_propose`` began to notify has the
        prompts that told the agent to send a notification of its own."""
        from nerve.setup_writer import PRODUCTIVITY_CRONS

        shipped = next(c for c in PRODUCTIVITY_CRONS if c["id"] == job_id)
        before = {job["id"]: job for job in yaml.safe_load(_FIRST_PROMPT.read_text(encoding="utf-8"))["jobs"]}
        assert "use `notify`" in before[job_id]["prompt"]

        job = _loaded(tmp_path, _FIRST_PROMPT)[job_id]
        assert job.prompt == shipped["prompt"]
        assert job.schedule == before[job_id]["schedule"]

    def test_what_was_edited_stays(self, tmp_path, caplog):
        """Each of the three is judged on its own."""
        jobs = [self._entry(schedule="0 9 * * 1", description="Mine.")]
        with caplog.at_level("INFO", logger="nerve.cron.service"):
            loaded = _loaded(tmp_path, jobs)["skill-extractor"]
        assert (loaded.schedule, loaded.description) == ("0 9 * * 1", "Mine.")
        assert loaded.prompt == self._shipped()["prompt"]
        assert _said(caplog) == [
            "Cron job skill-extractor: its prompt in system.yaml is "
            "what an earlier release shipped; the job is loaded with this release's"
        ]

        jobs = [self._entry(prompt="Find what I do twice.")]
        loaded = _loaded(tmp_path, jobs)["skill-extractor"]
        assert loaded.schedule == self._shipped()["schedule"]
        assert loaded.prompt == "Find what I do twice."

    def test_a_prompt_kept_in_a_file_is_still_the_one_sent(self, tmp_path):
        """The inline prompt beside it is what runs when the file cannot be
        read, so it is brought up to date like any other."""
        (tmp_path / "extract.md").write_text("Find what I do twice.", encoding="utf-8")
        loaded = _loaded(tmp_path, [self._entry(prompt_file="extract.md")])["skill-extractor"]

        assert loaded.resolve_prompt() == "Find what I do twice."
        assert loaded.prompt == self._shipped()["prompt"]
        assert loaded.schedule == self._shipped()["schedule"]

    def test_the_inline_prompt_of_a_workflow_job_stays(self, tmp_path, caplog):
        """A job that launches a workflow run never sends its inline prompt:
        replacing it would change nothing, and the log would say that it
        did."""
        workflow = {"engine": "claude-workflow", "prompt": "Mine.", "budget_usd": 5}
        loaded, said = _loaded_and_said(caplog, tmp_path, [self._entry(workflow=workflow)])

        job = loaded["skill-extractor"]
        assert job.workflow == workflow and "(max 2)" in job.prompt
        assert job.schedule == self._shipped()["schedule"]
        assert said == [
            "Cron job skill-extractor: its description, schedule in system.yaml are "
            "what an earlier release shipped; the job is loaded with this release's (schedule 0 5 * * *)"
        ]

    def test_of_two_entries_with_the_id_the_one_that_runs_is_meant(self, tmp_path, caplog):
        """The last one runs. Nothing is said about the other."""
        mine = self._entry(schedule="0 9 * * 1", prompt="Mine.", description="Mine.")

        loaded, said = _loaded_and_said(caplog, tmp_path, [self._entry(), mine])
        assert (loaded["skill-extractor"].schedule, loaded["skill-extractor"].prompt) == ("0 9 * * 1", "Mine.")
        assert not said

        loaded, said = _loaded_and_said(caplog, tmp_path, [mine, self._entry()])
        assert loaded["skill-extractor"].schedule == self._shipped()["schedule"]
        assert len(said) == 1

    def test_a_value_that_is_not_text_is_left_alone(self, tmp_path):
        """A bare ``description:`` is None. The jobs still load, and the
        entry's schedule and prompt still change."""
        jobs = self._before()
        for job in jobs:
            if job["id"] == "skill-extractor":
                job["description"] = None
        loaded = _loaded(tmp_path, jobs)

        assert len(loaded) == len(jobs)
        assert loaded["skill-extractor"].description is None
        assert loaded["skill-extractor"].schedule == self._shipped()["schedule"]
        assert loaded["skill-extractor"].prompt == self._shipped()["prompt"]

    @pytest.mark.parametrize("strict", [False, True], ids=["tolerant", "strict"])
    def test_an_entry_in_jobs_yaml_is_loaded_as_written(self, tmp_path, caplog, strict):
        """Also the one an earlier release wrote: an install from before
        system.yaml has its built-in jobs in jobs.yaml, where they replace
        the ones of a system.yaml written since. The log says that the job is
        not the one this release ships, and nothing about the entry in
        system.yaml, which does not run."""
        loaded, said = _loaded_and_said(
            caplog, tmp_path, _BEFORE_DAILY, [self._entry(model="mine", enabled=False)], strict=strict,
        )

        job = loaded["skill-extractor"]
        assert job.metadata["_source"] == "user" and (job.model, job.enabled) == ("mine", False)
        assert job.schedule == "0 */12 * * *" and "(max 2)" in job.prompt
        assert job.description.startswith("Every 12 hours")
        assert said == [
            self.MEMORY_MAINTENANCE,
            self.SKILL_REVISER,
            "Cron job skill-extractor: its description, prompt, schedule in jobs.yaml are "
            "what an earlier release shipped; the job is loaded as that file has it "
            "(this release ships schedule 0 5 * * *)",
        ]

    def test_an_earlier_prompt_in_jobs_yaml_is_named_beside_a_schedule_of_its_own(self, tmp_path, caplog):
        loaded, said = _loaded_and_said(
            caplog, tmp_path, _BEFORE_DAILY, [self._entry(schedule="0 9 * * 1")],
        )

        assert loaded["skill-extractor"].schedule == "0 9 * * 1" and "(max 2)" in loaded["skill-extractor"].prompt
        assert said == [
            self.MEMORY_MAINTENANCE,
            self.SKILL_REVISER,
            "Cron job skill-extractor: its description, prompt in jobs.yaml are "
            "what an earlier release shipped; the job is loaded as that file has it",
        ]

    def test_the_earlier_schedule_can_be_chosen_in_jobs_yaml(self, tmp_path, caplog):
        """With the prompt this release ships, or one of the operator's own,
        twice a day again. That is a choice: nothing is said about it."""
        for prompt in (self._shipped()["prompt"], "Find what I do twice."):
            mine = self._entry(schedule="0 */12 * * *", prompt=prompt)
            loaded, said = _loaded_and_said(caplog, tmp_path, _BEFORE_DAILY, [mine])

            assert (loaded["skill-extractor"].schedule, loaded["skill-extractor"].prompt) == ("0 */12 * * *", prompt)
            assert said == [self.MEMORY_MAINTENANCE, self.SKILL_REVISER]

    def test_a_jobs_yaml_entry_that_does_not_load_replaces_nothing(self, tmp_path, caplog):
        """It has no prompt. The system.yaml entry runs, brought up to date."""
        loaded, said = _loaded_and_said(
            caplog, tmp_path, _BEFORE_DAILY, [{"id": "skill-extractor", "schedule": "0 9 * * 1"}],
        )

        job = loaded["skill-extractor"]
        assert job.metadata["_source"] == "system"
        assert (job.schedule, job.prompt) == (self._shipped()["schedule"], self._shipped()["prompt"])
        assert said[0] == self.MEMORY_MAINTENANCE and said[2] == self.SKILL_REVISER
        assert len(said) == 3 and "skill-extractor" in said[1] and "in system.yaml are" in said[1]

    def test_built_in_jobs_kept_in_jobs_yaml_alone_are_loaded_as_written_too(self, tmp_path, caplog):
        """An old install with every job in jobs.yaml and no system.yaml."""
        line = (
            "Cron job skill-extractor: its description, prompt, schedule in jobs.yaml are "
            "what an earlier release shipped; the job is loaded as that file has it "
            "(this release ships schedule 0 5 * * *)"
        )
        loaded, said = _loaded_and_said(caplog, tmp_path, None, _BEFORE_DAILY)

        assert loaded["skill-extractor"].schedule == "0 */12 * * *" and "(max 2)" in loaded["skill-extractor"].prompt
        assert said == [self.MEMORY_MAINTENANCE_IN_JOBS, line, self.SKILL_REVISER_IN_JOBS]

        # Every entry of that file is loaded, two with one id too: each is
        # spoken of, whichever of them the scheduler then runs.
        mine = self._entry(schedule="0 9 * * 1", prompt="Mine.", description="Mine.", enabled=False)
        for jobs in ([self._entry(), mine], [mine, self._entry()]):
            _, said = _loaded_and_said(caplog, tmp_path, None, jobs)
            assert said == [line]

    def test_the_loom_wording_is_told_by_the_prompt_this_release_ships(self, tmp_path, monkeypatch):
        """So an earlier memU prompt is brought up to date first, and then
        reworded: the other order would run memU's prompt under Loom."""
        from nerve import setup_writer
        from nerve.memory import loom_prompts

        monkeypatch.setitem(
            setup_writer._SUPERSEDED_CRON_VALUES, "memory-maintenance",
            {"prompt": ("Prune yesterday's memories.",)},
        )
        jobs = self._before()
        for job in jobs:
            if job["id"] == "memory-maintenance":
                job["prompt"] = "Prune yesterday's memories."

        assert _loaded(tmp_path, jobs)["memory-maintenance"].prompt == next(
            c for c in setup_writer.CORE_CRONS if c["id"] == "memory-maintenance"
        )["prompt"]
        assert _loaded(tmp_path, jobs, backend="loom")["memory-maintenance"].prompt == (
            loom_prompts.MAINTENANCE_PROMPT
        )

    def test_the_loom_wording_of_the_other_jobs_still_applies(self, tmp_path):
        from nerve.memory import loom_prompts

        loaded = _loaded(tmp_path, _BEFORE_DAILY, backend="loom")

        assert loaded["memory-maintenance"].prompt == loom_prompts.MAINTENANCE_PROMPT
        assert loaded["skill-extractor"].prompt == self._shipped()["prompt"]

    def test_a_file_written_now_loads_as_it_is(self, tmp_path, caplog):
        from nerve.setup_writer import DEFAULT_CRONS, SetupChoices, build_cron_jobs

        jobs = build_cron_jobs(SetupChoices(mode="worker", enabled_crons=list(DEFAULT_CRONS["worker"])))
        with caplog.at_level("INFO", logger="nerve.cron.service"):
            loaded = _loaded(tmp_path, jobs)

        assert not _said(caplog)
        assert loaded["skill-extractor"].schedule == "0 5 * * *"


class TestTheSchedulerWritesTheSystemFile:
    """At its start and once a reload is applied, the scheduler writes this
    release's values into a system.yaml that holds an earlier release's, so
    that the file shows what runs. The start and the reload themselves are in
    tests/test_cron_reload.py."""

    @staticmethod
    def _service(workspace: Path, lockdown: bool = False):
        system = workspace / "config" / "cron" / "system.yaml"
        system.parent.mkdir(parents=True)
        system.write_bytes(_FIRST_PROMPT.read_bytes())
        service = SimpleNamespace(config=SimpleNamespace(
            cron=SimpleNamespace(system_file=system), lockdown=lockdown, workspace=workspace,
        ))
        service._in_git_workspace = lambda path: CronService._in_git_workspace(service, path)
        return service, system

    def test_the_file_gets_this_releases_values(self, tmp_path, caplog):
        service, system = self._service(tmp_path)
        with caplog.at_level("INFO", logger="nerve.cron.service"):
            CronService._rewrite_system_file(service)

        jobs = {job["id"]: job for job in yaml.safe_load(system.read_text(encoding="utf-8"))["jobs"]}
        assert jobs["skill-extractor"]["schedule"] == "0 5 * * *"
        assert sorted(_said(caplog)) == [
            "Cron job memory-maintenance: its prompt in system.yaml was "
            "what an earlier release shipped; the file now has this release's",
            "Cron job skill-extractor: its description, prompt, schedule in system.yaml were "
            "what an earlier release shipped; the file now has this release's",
            "Cron job skill-reviser: its prompt in system.yaml was "
            "what an earlier release shipped; the file now has this release's",
            "Cron job task-planner: its prompt in system.yaml was "
            "what an earlier release shipped; the file now has this release's",
        ]

    @pytest.mark.parametrize("kept", ["lockdown", "a git workspace"])
    def test_a_file_that_changes_through_a_repository_is_left_as_it_is(self, tmp_path, kept):
        """Under lockdown, and in a workspace that is a git repository, where
        a local change stops the sync."""
        service, system = self._service(tmp_path, lockdown=kept == "lockdown")
        if kept == "a git workspace":
            (tmp_path / ".git").mkdir()
        before = system.read_bytes()

        CronService._rewrite_system_file(service)
        assert system.read_bytes() == before

    def test_a_failure_to_write_does_not_stop_the_scheduler(self, tmp_path, monkeypatch, caplog):
        service, _system = self._service(tmp_path)

        def refuse(path):
            raise OSError("read-only file system")

        monkeypatch.setattr("nerve.cron.service.rewrite_superseded_cron_values", refuse)
        with caplog.at_level("WARNING", logger="nerve.cron.service"):
            CronService._rewrite_system_file(service)
        assert any("could not write this release's values" in r.getMessage() for r in caplog.records)

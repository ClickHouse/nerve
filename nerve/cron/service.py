"""Cron scheduler — APScheduler integration.

Runs cron jobs and source runners on schedule, and, when a hosted source
delivers records, its runner and the jobs gated on it right away.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import functools
import inspect
import json
import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from zoneinfo import ZoneInfo

from apscheduler.events import EVENT_JOB_MAX_INSTANCES, EVENT_JOB_MISSED
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from nerve import paths
from nerve.agent.engine import AgentEngine, NotAcceptingTurnsError, SessionClosedError
from nerve.agent.sessions import new_cron_run_id
from nerve.config import (
    ConfigError,
    DEFAULT_CRON_MAX_CONCURRENT,
    DEFAULT_INTERACTIVE_GRACE_MINUTES,
    MAX_CRON_MAX_CONCURRENT,
    MAX_INTERACTIVE_GRACE_MINUTES,
    NerveConfig,
    _is_within,
    workspace_reviewed_paths,
)
from nerve.cron.jobs import (
    CronJob,
    describe_reserved_job_ids,
    is_reserved_job_id,
    load_jobs,
    merge_jobs,
)
from nerve.db import Database
from nerve.db.reply_routes import REPLY_ROUTE_RETENTION_DAYS
from nerve.identity import CAUSE_FROM_ACTOR, Attribution, CauseArg, attribution_for
from nerve.session_origin import cron_origin
from nerve.setup_writer import (
    CRON_FILE_HAND_EDITED,
    CRON_FILE_READ_ONLY,
    CRON_JOB_MISSING,
    default_run_if,
    plan_cron_job_enabled,
    publish_text,
    rewrite_superseded_cron_values,
)
from nerve.utils.aio import GRACEFUL_STOP_SECONDS

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator

    from nerve.cron.gates import CronGate, GateContext
    from nerve.sources.runner import SourceRunner

logger = logging.getLogger(__name__)

# How often to scan for due session wakeups (ScheduleWakeup harness). The
# tool clamps delays to >= 60s, so a 20s sweep keeps fire latency well under
# the granularity the model can request.
_WAKEUP_SWEEP_SECONDS = 20

# How late a run may start before APScheduler drops it instead of running it.
# Overrides a 1-second default that any I/O on the shared event loop can exceed.
# Bounded, not None: a run delayed past usefulness should still be discarded.
# Read when the scheduler is built, so changing it needs a restart.
_MISFIRE_GRACE_SECONDS = 30

# How often the clock watcher compares the wall clock with the monotonic clock,
# and how far the wall clock has to get ahead of the monotonic one between two
# samples to count as a pause of the whole machine (host sleep, suspend, a VM
# snapshot restore) or a forward step of the clock. NTP slews the wall clock by
# milliseconds over that time; a pause is minutes or hours.
# See CronService._watch_clock.
_CLOCK_WATCH_SECONDS = 5
_CLOCK_STEP_SECONDS = 5

# How long stop() waits for the tasks it cancels to wind down before it shuts
# the scheduler down regardless — as long as the gateway gives its own.
_STOP_WAIT_SECONDS = GRACEFUL_STOP_SECONDS

# How long the catch-up runs after a pause wait before they start. The machine
# is back, but its network often is not yet (Wi-Fi rejoining, DNS), and a source
# runner or an agent turn started into that fails and waits for its next slot.
# Moving the triggers past the pause does not wait.
_CATCHUP_SETTLE_SECONDS = 15

# The cron_logs error of a run that came due during a pause of the machine and
# was not caught up, although its gates would have let it run (see
# CronService._record_paused_run).
_PAUSED_MISS = "run skipped: came due while the machine was paused (catchup: false)"

# How a run of a cron job or source runner was started: by its schedule, as a
# catch-up for fires missed while the daemon was down or the machine paused,
# by hand (the Cron page's "Run now", the trigger API), or for source records
# that a hosted source delivered (see CronService.on_source_delivered).
RunOrigin = Literal["schedule", "catchup", "manual", "delivery", "deferred"]

# The window of the run counts that GET /api/cron/jobs gives for each job.
_STATS_DAYS = 7

# How much of a failed run's error goes into the notice that a job fails.
_FAILURE_NOTICE_LINES = 5
_FAILURE_NOTICE_CHARS = 600

# Why the Cron page cannot switch a job on or off. ``{file}`` is the name of
# the job's YAML file. The keys are CronTogglePlan problems (setup_writer).
_TOGGLE_LOCKDOWN = "This instance is in lockdown. Change the job in the config repository."
_TOGGLE_SYNCED = "This workspace syncs from a config repository. Change the job there."
_TOGGLE_PROBLEMS = {
    CRON_FILE_HAND_EDITED: "Nerve could not change only the enabled line of this "
                           "job in {file}. Change it in the file.",
    CRON_FILE_READ_ONLY: "Nerve cannot write {file}.",
    CRON_JOB_MISSING: "{file} does not have this job.",
}
_TOGGLE_UNREADABLE = "Nerve cannot read {file}."


class CronToggleRefused(Exception):
    """A job cannot be switched on or off through the API. The message says why."""


def _toggle_refusal(problem: str, file: Path) -> str:
    return _TOGGLE_PROBLEMS.get(problem, _TOGGLE_UNREADABLE).format(file=file.name)


def _failure_notice_body(error: str | None) -> str:
    """The first lines of a run's error, as a code block."""
    lines = (error or "").strip().splitlines()[:_FAILURE_NOTICE_LINES]
    head = "\n".join(lines)[:_FAILURE_NOTICE_CHARS].replace("```", "'''")
    return f"```\n{head}\n```" if head else "The run ended with an error."


def _with_gate_notes(prompt: str, notes: list[str]) -> str:
    """*prompt* with the text that the job's gates gave the run after it."""
    if not notes:
        return prompt
    return prompt.rstrip() + "\n\n---\n\n" + "\n\n".join(note.strip() for note in notes)


class _RunsInFlight:
    """The runs in progress, by job id, and how each was started.

    The scheduler starts a job at most once at a time, but it only counts the
    runs it started itself. The run wrappers record every run here, so that
    whatever starts a run can first see what is already going, whether a run
    has started since it last looked, or wait until no run of a job is left.
    """

    def __init__(self) -> None:
        self._origins: dict[str, list[RunOrigin]] = {}
        self._started: dict[str, int] = {}
        self._idle: dict[str, asyncio.Event] = {}

    def running(self, job_id: str, origin: RunOrigin | None = None) -> bool:
        """Whether a run of *job_id* is in progress — one started as *origin*,
        if given."""
        origins = self._origins.get(job_id, [])
        return origin in origins if origin is not None else bool(origins)

    def started(self, job_id: str) -> int:
        """How many runs of *job_id* have started so far; a higher count later
        means a run started in between."""
        return self._started.get(job_id, 0)

    @contextlib.contextmanager
    def track(self, job_id: str, origin: RunOrigin) -> Iterator[None]:
        """Count a run of *job_id*, started as *origin*, as in progress for
        the duration of the block."""
        self._origins.setdefault(job_id, []).append(origin)
        self._started[job_id] = self.started(job_id) + 1
        try:
            yield
        finally:
            origins = self._origins[job_id]
            origins.remove(origin)
            if not origins:
                del self._origins[job_id]
                idle = self._idle.pop(job_id, None)
                if idle is not None:
                    idle.set()

    async def wait_until_idle(self, job_id: str) -> None:
        """Return once no run of *job_id* is in progress; at once when none is."""
        while self.running(job_id):
            idle = self._idle.get(job_id)
            if idle is None:
                idle = self._idle[job_id] = asyncio.Event()
            await idle.wait()


# How long a deferred cron run waits between re-checks of the lane (see
# CronService._resume_deferred). A shorter scan resumes the queue sooner after
# the last interactive turn ends; a longer one spends less of the loop on an
# idle queue. The scan also sleeps no longer than the grace still to run.
_DEFERRED_SCAN_SECONDS = 60


class _CronLane:
    """The shared cap on cron runs executing at once (see cron.max_concurrent).

    The count lives here; the cap is read from the config through *limit* at
    every decision, because the config object is hot-replaceable (config_reload)
    and a cap baked into a semaphore at construction time would go stale — the
    rule the config-reload notes state for every re-pointed service. An
    *uncapped* limit (0) admits everyone at once, the behaviour from before the
    lane. A limit lowered below what is already running takes effect from the
    next run that has not started; one raised takes effect as soon as any run
    releases a slot and wakes the waiters.
    """

    def __init__(self, limit: Callable[[], int]) -> None:
        self._limit = limit
        self._active = 0
        self._cond = asyncio.Condition()

    @property
    def active(self) -> int:
        return self._active

    def admits_now(self) -> bool:
        """Whether a run may take a slot without waiting."""
        limit = self._limit()
        return limit == 0 or self._active < limit

    async def acquire(self) -> None:
        async with self._cond:
            await self._cond.wait_for(self.admits_now)
            self._active += 1

    async def release(self) -> None:
        async with self._cond:
            self._active -= 1
            self._cond.notify_all()


# How far ahead CronService.next_scheduled() looks by default.
_SCHEDULE_HORIZON = timedelta(days=7)

# How many more of a job's fire times are tried when its next run is forecast
# to skip, asking only the gates that define their own forecast (see
# CronService._forecast_job).
_FORECAST_MORE_FIRES = 8

# A scheduled tick's name is reported to whatever asks for the next tick, so it
# is kept to a conservative alphabet and length: anything else in a job id
# becomes "_", and the rest is cut at the limit.
_TICK_NAME_MAX = 64
_TICK_NAME_DISALLOWED = re.compile(r"[^A-Za-z0-9._:-]")
# How much of a session id names its wakeup.
_TICK_SESSION_PREFIX = 8

ScheduledKind = Literal["cron", "source", "wakeup"]


@dataclass(frozen=True)
class ScheduledTick:
    """The next moment the instance has work of its own scheduled, and what.

    ``at`` is in UTC. ``name`` is the cron job id, ``source:<name>`` for a
    source runner, or ``wakeup:`` and the first characters of the session id
    for a session wakeup — limited to ``[A-Za-z0-9._:-]`` and 64 characters.
    """

    at: datetime
    name: str
    kind: ScheduledKind

    def as_dict(self) -> dict:
        return {"at": self.at.isoformat(), "name": self.name, "kind": self.kind}


@dataclass(frozen=True)
class FailingJob:
    """A scheduled job whose latest run failed, and for how long it has.

    ``since`` is when the first failure of the streak happened and
    ``last_run_at`` when the latest one did, both in UTC; ``failures`` is the
    number of failed runs in a row.
    """

    job_id: str
    since: datetime
    failures: int
    last_run_at: datetime


@dataclass(frozen=True)
class JobHealth:
    """How the scheduled jobs do (see :meth:`CronService.job_health`)."""

    # False when the scheduler does not run.
    running: bool
    # The enabled jobs that the forecast counts: agent jobs, workflow jobs
    # and source runners.
    total: int
    # Every failing job, in no order.
    failing: tuple[FailingJob, ...]


def _stored_time(value: str) -> datetime:
    """A time as ``cron_logs`` stores it, ``YYYY-MM-DD HH:MM:SS`` in UTC or
    ISO 8601, as an aware UTC datetime."""
    at = datetime.fromisoformat(value)
    if at.tzinfo is None:
        at = at.replace(tzinfo=UTC)
    return at.astimezone(UTC)


def _tick_name(raw: str) -> str:
    """*raw* in the alphabet and length a tick name allows."""
    return _TICK_NAME_DISALLOWED.sub("_", raw)[:_TICK_NAME_MAX]


@dataclass(frozen=True)
class _Forecast:
    """A scheduled cron job or source runner, its next run, and what its gates
    forecast for that run (``reason`` is set for a skip). ``runs_at`` is the
    first run forecast to happen: the next one, a later one when the next is
    forecast to skip, or ``None`` when none was found."""

    kind: ScheduledKind
    next_run: datetime | None
    runs: bool
    reason: str | None = None
    runs_at: datetime | None = None


# The forecast reason of a source runner whose source reads a buffer only the
# running instance writes (``Source.push_fed``) while nothing delivered waits
# in it: the scheduled run is not counted as the next task.
_PUSH_FED_REASON = (
    "the source drains only what is delivered while the instance runs, and no "
    "delivered records were found waiting; the scheduled run is not counted as the "
    "next task"
)


# ScheduleWakeup autonomous-loop sentinels (Claude Code /loop). Nerve has no
# /loop command, so resolve them to a plain continuation instruction.
_WAKEUP_SENTINELS = {"<<autonomous-loop>>", "<<autonomous-loop-dynamic>>"}
_WAKEUP_SENTINEL_PROMPT = (
    "[Scheduled wakeup] Continue the task you were pacing. If there is "
    "nothing left to do, stop and don't reschedule."
)


def _resolve_wakeup_prompt(prompt: str) -> str:
    """Map an autonomous-loop sentinel to a usable prompt; pass others through."""
    return _WAKEUP_SENTINEL_PROMPT if prompt.strip() in _WAKEUP_SENTINELS else prompt


def _drop_reserved(jobs: list[CronJob]) -> tuple[list[CronJob], list[str]]:
    """Split *jobs* into the ones that may be scheduled and the reserved ids.

    Nothing but a hand-edited YAML file can produce one of these, and a job that
    simply never runs is near-impossible to diagnose from the outside, so the
    warning has to name the job and the way out of it — and the ids come back to
    the caller so a reload can report the refusal instead of leaving the operator
    to wonder why their job vanished.
    """
    kept: list[CronJob] = []
    rejected: list[str] = []
    for job in jobs:
        if is_reserved_job_id(job.id):
            rejected.append(job.id)
            logger.warning(
                "Cron job '%s' (from %s) will not be scheduled: its id is "
                "reserved by the daemon (%s). Rename the job to schedule it.",
                job.id,
                job.metadata.get("_source", "user"),
                describe_reserved_job_ids(),
            )
        else:
            kept.append(job)
    return kept, rejected


class NotCrontabError(ValueError):
    """A schedule string that isn't a crontab expression at all.

    Signals "try the interval parser instead" — as opposed to
    :class:`InvalidScheduleError`, which means the string *is* a crontab and
    the interval parser must never see it.
    """


class InvalidScheduleError(ConfigError):
    """A 5-field crontab expression the scheduler rejects.

    A ``ConfigError`` because that is exactly what it is — an operator typo in
    a schedule — and because the reload route turns ConfigError into a 400
    naming the offending job instead of a bare 500.
    """


def _interval_seconds(interval: str) -> int | None:
    """Seconds for an interval string like '2h', '30m', '1h30m', '0.5h'.

    ``None`` when the string names no usable interval: either it is not a run of
    ``<number><unit>`` tokens at all (``hourly``, ``@daily``, ``???``,
    ``1h junk``), or it names zero (``0h``, or ``0.4s`` rounding down to it).
    The daemon has to keep running either way and substitutes a default (see
    :func:`_parse_interval`); config validation, which can still refuse the
    file, needs to tell both cases apart from a real '2h'.
    """
    import re
    # One token, and the same expression used to check that the string is
    # *only* tokens. An unanchored scan (the obvious `findall`) matches just the
    # digits touching each unit, so it reads "0.5h" as 5 hours and "1.5h" as 5
    # hours with the leading 1 dropped entirely — a partial match silently
    # mistaken for a whole one. fullmatch makes that impossible: leftovers mean
    # the string isn't an interval, not that the parser gets to keep the part
    # it liked. Whitespace between tokens is allowed ("1h 30m"); a 5-field
    # crontab has already been ruled out by the time we get here.
    #
    # The number is spelled out the long way instead of as `\d*\.?\d+` so that
    # each token matches exactly one way. Two ways to match a multi-digit number
    # would make the repetition backtrack through every combination of them
    # before giving up on a string that doesn't match — seconds of CPU for a
    # schedule of twenty-odd tokens, which is a config typo away.
    token = r"(\d+(?:\.\d+)?|\.\d+)([hms])"
    text = interval.strip().lower()
    if not re.fullmatch(rf"(?:{token}\s*)+", text):
        return None
    total = 0.0
    for value, unit in re.findall(token, text):
        v = float(value)
        if unit == "h":
            total += v * 3600
        elif unit == "m":
            total += v * 60
        elif unit == "s":
            total += v
    # Fractions mean what they say ("0.5h" is 1800s), rounded to the nearest
    # whole second because IntervalTrigger counts seconds and half a second of
    # drift on a cadence measured in minutes is noise. Zero is not a schedule —
    # IntervalTrigger(seconds=0) is a fire-as-fast-as-you-can loop — so a zero,
    # written or rounded down to, is reported as no interval at all.
    return round(total) or None


def _parse_interval(interval: str) -> int:
    """Parse an interval string like '2h', '30m', '1h30m', '0.5h' into seconds.

    Falls back to 2h when the string names no usable interval, because the
    daemon has to keep running: a job on a conservative cadence beats a
    scheduler that refuses to start.
    """
    return _interval_seconds(interval) or 7200  # Default 2h


# Unix crontab day-of-week numbering is 0=Sun..6=Sat (7 also means Sun).
# APScheduler's numeric day_of_week is 0=Mon..6=Sun, and CronTrigger.from_crontab
# does NOT remap, so a numeric DOW like "1" (Unix Monday) gets read as APScheduler
# 1 = Tuesday, i.e. every numeric-DOW cron fires one weekday late. APScheduler does
# accept unambiguous three-letter day names, so we translate the numbers to names.
_UNIX_DOW_TO_NAME = {
    0: "sun", 1: "mon", 2: "tue", 3: "wed",
    4: "thu", 5: "fri", 6: "sat", 7: "sun",
}


def _remap_dow_value(value: str) -> str:
    """Map a single Unix DOW number to an APScheduler day name.

    Non-numeric atoms (already a name like ``mon``, or ``*``) and numbers
    outside 0-7 pass through unchanged so APScheduler can validate them.
    """
    v = value.strip()
    if v.isdigit() and int(v) in _UNIX_DOW_TO_NAME:
        return _UNIX_DOW_TO_NAME[int(v)]
    return v


def _remap_dow_atom(atom: str) -> str:
    """Remap one comma-separated DOW atom, preserving range and step syntax.

    Handles ``*``, single values (``1``), ranges (``1-5``), and any of those
    with a step suffix (``*/2``, ``1-5/2``). Only the numeric components are
    translated; everything else is left intact.
    """
    base, sep, step = atom.partition("/")
    if base in ("*", ""):
        remapped = base
    elif "-" in base:
        lo, _, hi = base.partition("-")
        remapped = f"{_remap_dow_value(lo)}-{_remap_dow_value(hi)}"
    else:
        remapped = _remap_dow_value(base)
    return f"{remapped}{sep}{step}" if sep else remapped


def _crontab_to_trigger(
    schedule: str, timezone: tzinfo | None = None,
) -> CronTrigger:
    """Build a CronTrigger from a 5-field crontab string with Unix DOW semantics.

    Drop-in replacement for ``CronTrigger.from_crontab`` that fixes the
    day-of-week off-by-one (see ``_UNIX_DOW_TO_NAME``). Only the DOW field is
    treated differently; the other four fields and the no-explicit-timezone
    behaviour are identical to ``from_crontab``.

    The two failure modes are different exceptions, because callers have to
    tell them apart: :class:`NotCrontabError` for anything that is not a
    5-field expression, so interval strings like ``4h`` keep falling through
    to the IntervalTrigger path, and :class:`InvalidScheduleError` when it is
    a crontab whose fields the scheduler rejects. Both subclass ``ValueError``.
    """
    fields = schedule.split()
    if len(fields) != 5:
        raise NotCrontabError(f"Not a 5-field crontab expression: {schedule!r}")
    minute, hour, day, month, day_of_week = fields
    remapped_dow = ",".join(
        _remap_dow_atom(atom) for atom in day_of_week.split(",")
    )
    try:
        return CronTrigger(
            minute=minute,
            hour=hour,
            day=day,
            month=month,
            day_of_week=remapped_dow,
            timezone=timezone,
        )
    except ValueError as e:
        # Five fields and one of them is bad ("99 * * * *"): a typo in a
        # crontab, not an interval. Re-raised as its own type so no caller can
        # mistake it for "not a crontab" and hand it to _parse_interval, which
        # finds no h/m/s token and returns its 2h default — turning the typo
        # into a job that quietly runs on a cadence nobody asked for.
        raise InvalidScheduleError(
            f"Invalid crontab expression {schedule!r}: {e}",
        ) from e


def _parse_timestamp(ts: str) -> datetime:
    """Parse a UTC timestamp string from the database into an aware datetime."""
    if "T" not in ts:
        ts = ts.replace(" ", "T")
    if not ts.endswith(("Z", "+00:00")):
        ts += "+00:00"
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


class _ClockCheckingScheduler(AsyncIOScheduler):
    """An ``AsyncIOScheduler`` that has the clock checked before it looks for
    due jobs.

    The scheduler sleeps on the event loop's timer, which runs on the monotonic
    clock, and decides what is due by the wall clock. Across a pause the two
    part ways, and the scheduler's wakeup can arrive before the cron service's
    clock watcher has looked: it would see every run that came due during the
    pause as late and drop it. Checking first lets the service move those runs
    past the pause and catch them up before the scheduler judges them.
    """

    def __init__(self, *, clock_check: Callable[[], None], **options) -> None:
        self._clock_check = clock_check
        super().__init__(**options)

    def _process_jobs(self):
        try:
            self._clock_check()
        except Exception:
            # Never at the cost of the schedule itself.
            logger.exception("Clock check before processing cron jobs failed")
        return super()._process_jobs()


def _values_of_this_release(job: CronJob) -> dict[str, str]:
    """What this release ships for the keys of a built-in job's entry that
    still hold what an earlier release shipped: its schedule, its description
    and its inline prompt, each on its own
    (:func:`nerve.setup_writer.current_values_of_shipped_job`). Empty for an
    entry that holds none, and for a job that is not built in.

    The inline prompt of a job with a ``prompt_file`` counts: it is what runs
    when the file cannot be read. That of a workflow job is never sent, and
    is left out."""
    from nerve.setup_writer import current_values_of_shipped_job

    values: dict[str, object] = {"schedule": job.schedule, "description": job.description}
    if job.workflow is None:
        values["prompt"] = job.prompt
    return current_values_of_shipped_job(job.id, **values)


def _keys_said(current: dict[str, str]) -> tuple[str, str]:
    """The keys of an entry as a log line names them, and the verb that
    follows them."""
    return ", ".join(sorted(current)), "is" if len(current) == 1 else "are"


def bring_up_to_date(jobs: list[CronJob]) -> None:
    """A built-in job whose entry in ``system.yaml`` still holds what an
    earlier release shipped is loaded as this release ships it. Each of the
    schedule, the description and the inline prompt is replaced when it is
    one that an earlier release shipped; an edited one is left alone. The
    file is not changed here.

    The scheduler also writes this release's values into the file, at its
    start and once a reload is applied (:meth:`CronService._rewrite_system_file`).
    This is what gives the jobs their values where the file stays as it is:
    one that was edited, one under lockdown or in a workspace that is a git
    repository, and a load that writes nothing (a manual run, the listing of
    ``nerve cron``).

    ``jobs`` are the ``system.yaml`` entries that run. An entry in
    ``jobs.yaml`` is the operator's and is never brought up to date
    (:func:`_say_what_jobs_yaml_keeps`), so a schedule that an earlier
    release shipped can still be chosen there.
    """
    for job in jobs:
        current = _values_of_this_release(job)
        if not current:
            continue
        for key, value in current.items():
            setattr(job, key, value)
        keys, verb = _keys_said(current)
        logger.info(
            "Cron job %s: its %s in system.yaml %s what an earlier release shipped; "
            "the job is loaded with this release's%s",
            job.id, keys, verb,
            f" (schedule {job.schedule})" if "schedule" in current else "",
        )


def _say_what_jobs_yaml_keeps(jobs: list[CronJob]) -> None:
    """An entry in ``jobs.yaml`` is loaded as written. One that still holds
    the prompt an earlier release shipped for a built-in job is most likely
    the copy that an install from before ``system.yaml`` has there, and
    nothing but this line tells the operator that the job is not the one this
    release ships. An entry with a prompt of its own says nothing: a schedule
    that an earlier release shipped is then the operator's choice.

    ``jobs`` are the ``jobs.yaml`` entries that are loaded."""
    for job in jobs:
        current = _values_of_this_release(job)
        if "prompt" not in current:
            continue
        keys, verb = _keys_said(current)
        logger.info(
            "Cron job %s: its %s in jobs.yaml %s what an earlier release shipped; "
            "the job is loaded as that file has it%s",
            job.id, keys, verb,
            f" (this release ships schedule {current['schedule']})" if "schedule" in current else "",
        )


def _reword_for_loom(jobs: list[CronJob]) -> None:
    """Under the Loom memory backend, a built-in job that still carries the
    prompt Nerve wrote for memU (a ``system.yaml`` from before the switch)
    runs with its Loom wording: ``memory-maintenance`` would otherwise prune
    memories through Loom's tools. An edited prompt is left alone."""
    from nerve.setup_writer import loom_wording_of_shipped_job

    for job in jobs:
        if job.prompt_file or not job.prompt:
            continue
        reworded = loom_wording_of_shipped_job(job.id, job.prompt, job.description)
        if reworded is not None:
            job.prompt, job.description = reworded
            logger.info("Cron job %s: memU's prompt in system.yaml runs in its Loom wording", job.id)


class CronService:
    """Manages scheduled cron jobs."""

    def __init__(self, config: NerveConfig, engine: AgentEngine, db: Database):
        self.config = config
        self.engine = engine
        self.db = db
        self.timezone = ZoneInfo(config.timezone)
        self.scheduler = _ClockCheckingScheduler(
            clock_check=self._check_clock,
            timezone=self.timezone,
            job_defaults={"misfire_grace_time": _MISFIRE_GRACE_SECONDS},
        )
        self._jobs: list[CronJob] = []
        # Ids from the last load that were refused for being reserved. Reported
        # by reload() so the operator hears about it through the same channel
        # that told them the reload succeeded.
        self._rejected_job_ids: list[str] = []
        self._source_runners: list[SourceRunner] = []
        self._job_locks: dict[str, asyncio.Lock] = {}
        # Every run in progress, however it was started (see _may_start).
        self._runs = _RunsInFlight()
        # Set by the gateway before start() so freshly-(re)built source runners
        # get wired to health-alert notifications, including after a reload.
        self.notification_service = None
        # Serialize reload() so the sync loop and the HTTP routes can't
        # interleave scheduler mutations.
        self._reload_lock = asyncio.Lock()
        # Pause detection (see _watch_clock): the last (wall, monotonic) clock
        # sample, the watcher task, the jobs waiting to be caught up (each with
        # the number of runs it had started when it was queued), and the
        # catch-ups under way. A catch-up holds the lock while it runs, so the
        # next one waits its turn.
        self._clock_sample: tuple[float, float] | None = None
        self._clock_watch_task: asyncio.Task | None = None
        self._catchup_due: dict[str, int] = {}
        # When each of those jobs came due during the pause: the time its
        # catch-up asks the gates about.
        self._catchup_due_at: dict[str, datetime] = {}
        self._catchup_lock = asyncio.Lock()
        self._catchup_tasks: set[asyncio.Task] = set()
        # Called whenever the schedule may have changed (see
        # add_schedule_listener), and the async ones still running.
        self._schedule_listeners: list[Callable[[], object]] = []
        self._listener_tasks: set[asyncio.Task] = set()
        # sync.github.mode is restart-only: every source reload builds the
        # GitHub source for the mode the service started with.
        github_mode = getattr(getattr(getattr(config, "sync", None), "github", None), "mode", None)
        self._github_mode = github_mode if isinstance(github_mode, str) else None
        # Hosted source deliveries (see on_source_delivered): the sources whose
        # drain is running, those delivered to again meanwhile, the pending
        # delivery run of each job, and the delivery runs that have started.
        # The runs themselves count in _runs like any other.
        self._draining: set[str] = set()
        self._drain_again: set[str] = set()
        self._delivery_tasks: dict[str, asyncio.Task] = {}
        self._delivery_started: set[asyncio.Task] = set()
        # The cron lane (see cron.max_concurrent / pause_when_interactive_busy):
        # the run cap itself, the interactive (neither cron: nor workflow:)
        # sessions mid-turn, the monotonic time the last of them ended (None
        # until one has), the jobs waiting for the lane to quiet (job id -> the
        # UTC time of the last deferral, in deferral order), the agent runs the
        # lane carries (session id -> (job id, on_busy), for preemption), the
        # sessions stopped on purpose so their run closes as missed with the
        # yield reason rather than as failed, the resume scan, the
        # preemptions under way, and the listener installed on the session
        # manager (to take back on stop()).
        self._lane = _CronLane(self._lane_limit)
        self._interactive_running: set[str] = set()
        self._last_interactive_end: float | None = None
        self._deferred: dict[str, datetime] = {}
        self._lane_sessions: dict[str, tuple[str, str]] = {}
        self._preempted: set[str] = set()
        self._deferred_task: asyncio.Task | None = None
        self._preempt_tasks: set[asyncio.Task] = set()
        self._running_listener: Callable[[str, bool], None] | None = None
        # Set when stop() begins; from then on nothing new is started, by the
        # scheduler, a catch-up or a source delivery.
        self._stopping = False

    def _own_attribution(self) -> Attribution:
        """Attribution of a run that the instance starts itself: a scheduled
        run, a catch-up run, a missed run, or ``nerve cron <id>``."""
        return attribution_for(self.db.system_actor)

    # -- The cron lane: fairness between cron runs and the person ----------------
    #
    # Where every session shares one model server — a local one, or any server
    # that serializes requests — cron runs overlapping each other, or an
    # interactive turn, buys no parallelism and costs latency on both sides.
    # Two knobs, both read per decision so a config reload applies without a
    # restart (the rule in config_reload for re-pointed services): the lane
    # caps how many agent cron runs execute at once (cron.max_concurrent), and
    # the pause holds a due run off while an interactive session has the model
    # (cron.pause_when_interactive_busy, with cron.interactive_grace_minutes
    # of quiet counted as busy after the last turn ends). A held run is
    # deferred and runs when the lane quiets (CronJob.on_busy queue), or waits
    # for its next fire (skip); a protect job runs regardless and is never
    # preempted. A run already in flight when an interactive turn starts is
    # stopped (except protect) and its row closes as missed — its next fire
    # decides whether the work still matters.

    def _lane_limit(self) -> int:
        """``cron.max_concurrent`` (0 is uncapped), read every time a run asks
        for a slot. A value that is not a plain int — a config built by hand,
        say — reads as the default rather than breaking the lane."""
        raw = getattr(getattr(self.config, "cron", None), "max_concurrent", None)
        if isinstance(raw, bool) or not isinstance(raw, int):
            return DEFAULT_CRON_MAX_CONCURRENT
        return min(max(raw, 0), MAX_CRON_MAX_CONCURRENT)

    def _pause_enabled(self) -> bool:
        """``cron.pause_when_interactive_busy``, read per decision; anything
        but a plain bool reads as off."""
        raw = getattr(
            getattr(self.config, "cron", None), "pause_when_interactive_busy", None,
        )
        return raw is True

    def _grace_seconds(self) -> float:
        """``cron.interactive_grace_minutes`` in seconds, within its bounds.

        The ceiling is in minutes: clamp the value first, convert after —
        the other order would let any value under ceiling-times-60 minutes
        through as seconds."""
        raw = getattr(
            getattr(self.config, "cron", None), "interactive_grace_minutes", None,
        )
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raw = DEFAULT_INTERACTIVE_GRACE_MINUTES
        return min(max(float(raw), 0.0), float(MAX_INTERACTIVE_GRACE_MINUTES)) * 60.0

    @staticmethod
    def _is_interactive_session(session_id: str) -> bool:
        """Whether a turn of this session is a person waiting on the model.

        Anything that is neither a cron run (``cron:``) nor a workflow run
        (``workflow:``). A workflow run keeps its own cap and meter
        (workflows.max_concurrent_runs): pausing every cron for the hours one
        can run would silence the schedule rather than share the model.
        """
        return not session_id.startswith(("cron:", "workflow:"))

    def _interactive_busy(self) -> bool:
        """Whether the pause counts the person as holding the model now: an
        interactive session mid-turn, or the last interactive turn ended less
        than the grace ago (a person reads, thinks and types between turns —
        the point of the pause is to keep the model where the person is)."""
        if not self._pause_enabled():
            return False
        if self._interactive_running:
            return True
        if self._last_interactive_end is None:
            return False
        return (time.monotonic() - self._last_interactive_end) < self._grace_seconds()

    def _on_session_running(self, session_id: str, running: bool) -> None:
        """The session manager's running listener: track interactive turns,
        and hand the model over when one starts while cron holds it.

        The listener contract is synchronous — set flags and schedule work,
        never await — so the preemption is a task of its own. Cron sessions
        never count as the busy that defers cron (a cron run yielding to an
        interactive turn is not the person arriving), but their turn start is
        still looked at: see :meth:`_preempt_cron_runs` for why a hand-over
        scheduled on the interactive side can miss a run whose turn starts
        later than it.
        """
        if not self._is_interactive_session(session_id):
            # A cron run's own turn can start while the person is mid-turn:
            # the preemption scheduled when their turn started already ran,
            # and this session was not running yet to be stopped by it (a
            # cron turn queues on the engine's semaphore before it registers
            # as running). Cover it at the source — the cron run that starts
            # into a busy lane gives the slot back on the spot. Only a raw
            # running interactive counts: during the grace nobody is at the
            # keyboard, and a late-starting cron turn has the model to itself.
            if (
                running
                and session_id.startswith("cron:")
                and self._interactive_running
                and self._pause_enabled()
                and not self._stopping
            ):
                registered = self._lane_sessions.get(session_id)
                if registered is not None and registered[1] != "protect":
                    self._schedule_preemption(only=session_id)
            return
        if running:
            self._interactive_running.add(session_id)
            if (
                self._pause_enabled()
                and not self._stopping
                and self._lane_sessions
            ):
                self._schedule_preemption()
        else:
            self._interactive_running.discard(session_id)
            if not self._interactive_running:
                self._last_interactive_end = time.monotonic()

    def _schedule_preemption(self, *, only: str | None = None) -> None:
        """Put the hand-over on the loop (the listener may not await)."""
        try:
            task = asyncio.create_task(self._preempt_cron_runs(only=only))
        except RuntimeError:  # no running loop (a listener off the loop)
            logger.warning(
                "Could not schedule the preemption of cron runs for "
                "an interactive turn (%s)", only or "all runs",
            )
            return
        self._preempt_tasks.add(task)
        task.add_done_callback(self._preempt_tasks.discard)

    async def _preempt_cron_runs(self, *, only: str | None = None) -> None:
        """Give up the cron runs in flight because an interactive turn started.

        *only* narrows the sweep to one session — the run whose turn started
        into a busy lane (see :meth:`_on_session_running`).

        ``stop_turn`` without force: a cron session of a degraded runtime —
        one whose interrupt would end background agents — answers
        ``needs_confirmation`` and nothing is sent, which is the right call
        for work no person asked to stop. A session that ended in the meantime
        is left alone. Stopped runs are marked so the run closes as missed,
        not failed; the lane slot comes back as the run winds down.
        """
        attribution = self._own_attribution()
        try:
            running = set(self.engine.sessions.get_running_ids())
        except TypeError:
            running = set()
        for session_id, (job_id, on_busy) in list(self._lane_sessions.items()):
            if only is not None and session_id != only:
                continue
            if on_busy == "protect":
                continue
            if session_id not in running:
                continue
            # The mark goes up before the stop is asked for, not after it:
            # for a cron session the turn task *is* the run's own task, so
            # stop_turn only returns once the run has fully ended — by then
            # it has already read its mark and written its log row. A mark
            # set after the await would always arrive too late.
            self._preempted.add(session_id)
            try:
                outcome = await self.engine.stop_turn(
                    session_id, attribution=attribution,
                )
            except Exception:
                self._preempted.discard(session_id)
                logger.warning(
                    "Preempting the cron run of %s (%s) failed",
                    job_id, session_id, exc_info=True,
                )
                continue
            turn = outcome.get("turn") if isinstance(outcome, dict) else None
            if turn not in ("stopped", "killed"):
                # Nothing was stopped — the run ended on its own, or the
                # runtime wants a person's word first. The run keeps its own
                # ending; the mark goes back where it came from. (When a stop
                # did land, stop_turn returned only after the run's finally
                # ran, and that already cleared the mark.)
                self._preempted.discard(session_id)
                continue
            logger.info(
                "Stopped the cron run of %s (%s): an interactive turn started",
                job_id, session_id,
            )

    async def _yield_if_interactive_busy(
        self, job: CronJob, origin: RunOrigin, log_id: int | None = None,
    ) -> bool:
        """Whether the pause holds this run off right now; True means handled
        and the caller returns.

        A ``queue`` job is deferred and runs when the lane quiets (see
        :meth:`_resume_deferred`); a ``skip`` job waits for its next fire.
        Manual runs and ``protect`` jobs never wait: the person who pressed
        Run may know better than the session list. *log_id*, when given, is
        the run's already-open log row — the pause catching a run a second
        time, after it queued behind a lane slot — closed with the reason.
        """
        if origin == "manual" or job.on_busy == "protect" or not self._interactive_busy():
            return False
        if job.on_busy == "skip":
            reason = "an interactive session holds the model (on_busy: skip)"
            outcome = f"skipped: {reason}"
            logger.info("Skipping cron job %s: %s", job.id, reason)
        else:
            reason = "an interactive session holds the model"
            outcome = f"deferred: {reason}"
            logger.info("Deferring cron job %s: %s", job.id, reason)
            self._deferred[job.id] = datetime.now(UTC)
            self._arm_deferred_resume()
        if log_id is not None:
            # The row closes as missed, not success: nothing ran. Interval
            # alignment and the startup catch-up read success as the job
            # having done its work; missed keeps both looking at the last
            # run that really produced something — the same status
            # log_cron_missed uses for a fire the scheduler dropped.
            await self.db.log_cron_finish(log_id, "missed", error=outcome)
        return True

    def _arm_deferred_resume(self) -> None:
        """One scan task at a time is enough: it re-checks the queue until it
        is empty, and a deferral that lands while it runs is picked up by the
        same scan."""
        if self._stopping or not self._deferred:
            return
        if self._deferred_task is not None and not self._deferred_task.done():
            return
        try:
            task = asyncio.create_task(self._resume_deferred())
        except RuntimeError:
            logger.warning("Could not schedule the resume of deferred cron runs")
            return
        self._deferred_task = task

        def _done(finished: asyncio.Task) -> None:
            if self._deferred_task is finished:
                self._deferred_task = None

        task.add_done_callback(_done)

    async def _resume_deferred(self) -> None:
        """Run deferred jobs, in deferral order, once the lane quiets.

        The busy check is re-made before every job: an interactive turn that
        started meanwhile re-defers the run (its own entry check), and the
        scan keeps going while the queue is not empty — a grace period ends
        when it ends, and new deferrals can land during the scan. Sleeping no
        longer than the grace still to run starts the queue promptly after
        the last turn.
        """
        try:
            while self._deferred and not self._stopping:
                if not self.engine.accepting_turns:
                    return
                if self._interactive_busy():
                    wait = _DEFERRED_SCAN_SECONDS
                    if (
                        not self._interactive_running
                        and self._last_interactive_end is not None
                    ):
                        remaining = self._grace_seconds() - (
                            time.monotonic() - self._last_interactive_end
                        )
                        wait = min(wait, max(remaining, 1.0))
                    await asyncio.sleep(wait)
                    continue
                job_id = next(iter(self._deferred))
                del self._deferred[job_id]
                job = next((j for j in self._jobs if j.id == job_id), None)
                if job is None or not job.enabled:
                    continue  # a reload retired it; nobody waits for it
                logger.info("Lane quiet: running the deferred cron job %s", job_id)
                try:
                    await self._run_job_wrapper(job, None, origin="deferred")
                except asyncio.CancelledError:
                    # A deferred leg can die with its runtime: a hand-over
                    # that ended in a kill, or the scheduler shutting down.
                    # Only a stopping service takes the cancellation as its
                    # own — otherwise the scan survives and the rest of the
                    # queue still gets its turn.
                    if self._stopping:
                        raise
                    logger.info(
                        "The deferred run of %s was cancelled; the queue moves on",
                        job_id,
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Resuming the deferred cron runs failed")

    async def start(self) -> None:
        """Load jobs and start the scheduler."""
        # Register drop-in custom gate plugins BEFORE jobs are parsed, so their
        # `type` keys are present in GATE_REGISTRY when each job's run_if specs
        # are built (CronJob builds its gates at construction time).
        from nerve.cron.gate_plugins import load_gate_plugins

        load_gate_plugins(self.config.cron.gate_plugins_dir)

        # Before the load, so that the jobs come from a file that shows what
        # runs.
        self._rewrite_system_file()

        # Load job definitions from both files
        self._jobs = self._load_merged_jobs()

        # Under lockdown the legacy machine-local cron fallback is disabled, so
        # an unpopulated workspace cron dir means zero user crons — surface it.
        if self.config.lockdown and not any(
            j.metadata.get("_source") == "user" for j in self._jobs
        ):
            logger.warning(
                "Lockdown: no user crons found in %s (legacy %s is ignored when "
                "locked)", self.config.cron.jobs_file.parent, paths.path_label("cron"),
            )

        # Register cron jobs with persistent timer alignment
        for job in self._jobs:
            if not job.enabled:
                continue

            try:
                trigger = await self._make_trigger(job)
            except InvalidScheduleError as e:
                # Deliberately the opposite of reload(), which refuses the whole
                # change set: there the running schedule survives untouched and
                # a synchronous caller gets a 400 naming the job. Nothing can be
                # handed back that way here — gateway/server.py wraps this call
                # in `except Exception: logger.warning(...)`, so raising over one
                # typo would cost every other cron, every source runner and the
                # reload endpoint itself (503 with no service) until someone
                # noticed one warning line and restarted the daemon. Skip the
                # offender loudly instead; it stays in _jobs, so /api/cron/jobs
                # keeps listing it with a null next run rather than dropping it
                # out of sight.
                # _make_trigger's message already names the job; don't say it
                # twice.
                logger.error(
                    "%s. Not scheduled — fix the schedule and reload.", e,
                )
                continue

            self.scheduler.add_job(
                self._run_job_wrapper,
                trigger,
                args=[job],
                id=job.id,
                name=job.description or job.id,
                replace_existing=True,
            )
            logger.info("Scheduled job: %s (%s)", job.id, job.schedule)

        # Register source runners (pure ingestors — no engine needed)
        self._register_source_runners()

        # Daily cleanup of expired messages and consumer cursors
        self.scheduler.add_job(
            self._cleanup_expired,
            CronTrigger(hour=3, minute=0, timezone=self.timezone),
            id="cleanup",
            name="Cleanup expired data",
            replace_existing=True,
        )

        # Fire due session wakeups (ScheduleWakeup harness). The CLI's own
        # scheduler is disabled; Nerve owns wakeup timing here.
        self.scheduler.add_job(
            self._sweep_wakeups,
            IntervalTrigger(
                seconds=_WAKEUP_SWEEP_SECONDS, timezone=self.timezone,
            ),
            id="wakeup_sweep",
            name="Fire due session wakeups",
            replace_existing=True,
        )

        self.scheduler.add_listener(self._on_job_missed, EVENT_JOB_MISSED)
        # A fire skipped because the previous run is still going moves the job
        # on without reaching _run_job_wrapper.
        self.scheduler.add_listener(
            lambda _event: self._schedule_changed(), EVENT_JOB_MAX_INSTANCES,
        )

        # The cron lane hears about interactive turns here (see
        # _on_session_running), counting sessions already mid-turn from
        # before this service existed. One bound method: what is registered
        # and what stop() takes back are the same object.
        listener = self._on_session_running
        self.engine.sessions.add_running_listener(listener)
        self._running_listener = listener
        try:
            already_running = set(self.engine.sessions.get_running_ids())
        except TypeError:  # a stand-in session manager that answers nothing
            already_running = set()
        self._interactive_running = {
            s for s in already_running if self._is_interactive_session(s)
        }

        self.scheduler.start()
        logger.info(
            "Cron service started with %d jobs + %d sources",
            len(self._jobs), len(self._source_runners),
        )

        # Catch up missed jobs in background (don't block startup)
        asyncio.create_task(self._catchup_missed_jobs())

        # From here on, notice when the machine was paused (see _watch_clock).
        self._clock_watch_task = asyncio.create_task(self._watch_clock())
        self._schedule_changed()

    def _on_job_missed(self, event) -> None:
        """Record a run APScheduler dropped for starting too late.

        Such a run never reaches _run_job_wrapper, so without this row nothing
        distinguishes it from a run that was never scheduled. Listeners are
        called synchronously on the event loop, so the write is dispatched
        rather than awaited.
        """
        asyncio.create_task(
            self._record_missed_run(event.job_id, event.scheduled_run_time),
        )
        self._schedule_changed()

    async def _record_missed_run(
        self, job_id: str, due: datetime, error: str | None = None,
    ) -> None:
        """Persist one missed run. Logging a drop must not itself break cron.

        ``error`` says why the run did not happen; by default, that the
        scheduler dropped it for starting too late.
        """
        try:
            await self.db.log_cron_missed(
                job_id,
                due.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                error=error or (
                    f"run dropped: not started within "
                    f"{_MISFIRE_GRACE_SECONDS}s of its scheduled time"
                ),
                attribution=self._own_attribution(),
            )
        except Exception as e:
            logger.warning("Failed to log missed run for %s: %s", job_id, e)

    async def reload(self) -> dict:
        """Re-read cron config and apply changes to the running scheduler.

        Picks up added / removed / rescheduled / enabled-toggled jobs without a
        daemon restart, mirroring the MCP-config reload pattern:

          * jobs removed or newly disabled → unscheduled
          * every other enabled job        → rebuilt from the new definition

        Every enabled job is rebuilt, not only the ones whose YAML changed.
        Rebuilding a trigger keeps the next fire time as it was for a crontab
        job, and for an interval job anchored to a successful run; an interval
        job that has never succeeded has no anchor and restarts its countdown,
        which is the only thing this costs (documented in docs/cron.md).

        Source runners and the fixed cleanup/wakeup jobs are left untouched.
        Custom gate plugins are re-read from scratch (replace=True): a new file
        registers, an edited file's code takes effect, and a deleted file's gate
        unregisters (see nerve/cron/gate_plugins.py). Rebuilding every job is
        what puts those gates in front of the jobs that run: the scheduler
        executes the CronJob object it holds, and gates are built into that
        object when it is constructed.

        All-or-nothing: the complete change set — every trigger included — is
        built before the scheduler is touched, so a reload the daemon cannot
        carry out raises with the running schedule exactly as it was. That
        covers the gate registry too; see :meth:`_reload_locked`.

        Once the reload is applied, ``system.yaml`` gets this release's values
        where it holds what an earlier release shipped for a built-in job
        (:meth:`_rewrite_system_file`): the load has given the jobs those
        values already. A reload that is refused changes no file.

        Serialized via a lock so concurrent callers (sync loop, HTTP routes)
        can't interleave scheduler mutations. The two properties are
        separate: the lock keeps two reloads from overlapping, and the planning
        pass keeps a single failing one from applying half of itself. The
        write to ``system.yaml`` is under the lock too, which keeps it apart
        from the one of :meth:`set_job_enabled`.

        Returns a summary dict: ``{"added", "removed", "updated", "enabled",
        "rejected"}``. ``updated`` is every enabled job that already had a
        trigger — it says what the reload rescheduled, not which jobs the file
        changed. ``enabled`` counts jobs that are scheduled, not jobs whose YAML
        says ``enabled: true``; ``rejected`` names the ids the loader refused
        because the daemon reserves them, which would otherwise be the one class
        of job that disappears from the reload without the reload mentioning it.
        """
        async with self._reload_lock:
            summary = await self._reload_locked()
            # After the load, which raises when the reload is refused: such
            # a reload must leave the files as they are.
            self._rewrite_system_file()
        self._schedule_changed()
        return summary

    async def _reload_locked(self) -> dict:
        """Reload under the lock, undoing the one change that isn't local.

        GATE_REGISTRY is process-global and has to be replaced *before* jobs are
        rebuilt, because a CronJob builds its gates from it at construction time.
        That puts it ahead of every check that can still refuse the reload, so it
        needs undoing by hand — leaving the scheduler untouched is not enough when
        a deleted plugin's gate has already been unregistered. The next CronJob
        built from disk (run_job, rotate_session) would then fail to build for
        want of a gate type, off a reload that returned 400: the instance would
        lose jobs it had never agreed to change.
        """
        from nerve.cron.gates import GATE_REGISTRY

        gates_before = dict(GATE_REGISTRY)
        try:
            return await self._reload_from_disk(gates_before)
        except BaseException:
            # BaseException, not Exception: a cancelled reload has to put the
            # registry back too.
            GATE_REGISTRY.clear()
            GATE_REGISTRY.update(gates_before)
            raise

    async def _reload_from_disk(
        self, gates_before: dict[str, type["CronGate"]],
    ) -> dict:
        """The body of :meth:`reload`. Only call it through :meth:`_reload_locked`.

        Takes the pre-reload registry snapshot so it can report which gates
        vanished once the change is committed, and so its caller can restore
        that snapshot if this raises.
        """
        from nerve.cron.gate_plugins import load_gate_plugins, warn_vanished_gates

        # Re-read drop-in gate plugins before jobs are rebuilt (their gates are
        # constructed at CronJob build time). replace=True so an edited/deleted
        # plugin's code is picked up, not just newly-added files. The loader's own
        # "gate vanished" warning is held back until the reload commits, since a
        # refused one leaves those jobs holding the gate after all.
        load_gate_plugins(
            self.config.cron.gate_plugins_dir, replace=True, warn_vanished=False,
        )

        # -- Plan: everything that can fail, before anything is applied --------
        #
        # Both the strict load below and the trigger construction further down
        # can raise: the load on a malformed file, _make_trigger on a schedule
        # the scheduler rejects (InvalidScheduleError → 400 — unlike at startup,
        # where the offending job is skipped and the daemon comes up anyway,
        # because here the running schedule survives and someone is waiting on
        # an answer) or a failing DB read (interval jobs anchor their timer to
        # the last successful run). Neither may run after a scheduler
        # mutation. Unscheduling first and only then discovering a job whose
        # trigger won't build would leave the daemon half-reloaded — part of the
        # crons unscheduled, part still on their old triggers, and nothing to
        # tell an operator which is which. Refusing the whole reload is the only
        # outcome anyone can reason about, and the only one the API's 400 and
        # the docs actually promise.
        #
        # Load strictly so a malformed jobs.yaml/system.yaml raises (and the
        # route returns 400) instead of silently reading as "all jobs removed"
        # and unscheduling everything.
        # The loader already drops (and warns about) reserved ids, so nothing
        # here can replace or remove the internal cleanup/wakeup/source
        # triggers. _jobs is re-filtered in case it was seeded directly.
        new_jobs = self._load_merged_jobs(strict=True)
        new_by_id = {j.id: j for j in new_jobs}
        old_by_id = {j.id: j for j in self._jobs if not is_reserved_job_id(j.id)}

        added: list[str] = []
        removed: list[str] = []
        updated: list[str] = []

        unschedule: list[str] = []
        reschedule: list[tuple[CronJob, CronTrigger | IntervalTrigger]] = []

        # Jobs that disappeared or became disabled → unschedule.
        for jid, old in old_by_id.items():
            gone = jid not in new_by_id
            disabled = (not gone) and (not new_by_id[jid].enabled)
            if (gone or disabled) and self.scheduler.get_job(jid) is not None:
                unschedule.append(jid)
                if gone:
                    removed.append(jid)

        # Every enabled job is rebuilt from the file, whether or not its YAML
        # changed. The scheduler lookup here still sees the pre-reload schedule,
        # which is what it is meant to report against; the two loops never visit
        # the same id anyway (this one skips disabled jobs and only walks ids
        # present in the new config).
        for jid, job in new_by_id.items():
            if not job.enabled:
                continue
            existing = self.scheduler.get_job(jid) is not None
            reschedule.append((job, await self._make_trigger(job)))
            # Report against the scheduler, not against _jobs: a job that was in
            # _jobs but had no trigger is newly scheduled, not re-scheduled.
            if existing:
                updated.append(jid)
            else:
                added.append(jid)

        # -- Apply: scheduler bookkeeping only --------------------------------
        # No parsing, no DB, no awaits past this point, so the whole diff lands
        # in one event-loop step and no job can fire against a half-applied set.
        for jid in unschedule:
            self.scheduler.remove_job(jid)
        for job, trigger in reschedule:
            self.scheduler.add_job(
                self._run_job_wrapper,
                trigger,
                args=[job],
                id=job.id,
                name=job.description or job.id,
                replace_existing=True,
            )

        self._jobs = new_jobs
        # Committed, so the gates that disappeared really are gone from the jobs
        # that are now live — say so (the loader was told to keep quiet above).
        warn_vanished_gates(gates_before)
        # Every enabled job above either kept a trigger or was given one, so this
        # count describes the scheduler and not just the file. Jobs the loader
        # refused for holding a reserved id are not in new_by_id at all, and are
        # reported separately rather than being silently absent.
        enabled = sum(1 for j in new_by_id.values() if j.enabled)
        rejected = list(self._rejected_job_ids)
        logger.info(
            "Cron reloaded: +%d added, ~%d updated, -%d removed (%d enabled, "
            "%d rejected)",
            len(added), len(updated), len(removed), enabled, len(rejected),
        )
        return {
            "added": added,
            "removed": removed,
            "updated": updated,
            "enabled": enabled,
            "rejected": rejected,
        }

    def _source_schedule(self, runner) -> str | None:
        """The configured schedule for *runner*, or ``None`` if it has no config.

        A runner that carries its own schedule wins. Sources configured
        outside ``config.sync`` — a channel observation drain, say — have no
        section here to look up, and returning ``None`` for them means the
        runner is built and then silently never scheduled.

        Otherwise the source name picks the section. Names can be compound
        (e.g. "gmail:account@email.com"); the config key is the base type
        before the colon.
        """
        # Must actually be a string. This reads a duck-typed attribute, and a
        # test double hands back a truthy stand-in for anything asked of it —
        # which would put a MagicMock where a crontab expression belongs.
        carried = getattr(runner, "schedule", "")
        if isinstance(carried, str) and carried:
            return carried
        config_key = runner.source.source_name.split(":")[0]
        source_config = getattr(self.config.sync, config_key, None)
        if source_config is None:
            return None
        return getattr(source_config, "schedule", "*/15 * * * *")

    def _plan_source_runners(
        self, runners: list,
    ) -> list[tuple["SourceRunner", CronTrigger | IntervalTrigger, str]]:
        """Pair every runner with the trigger it is to be scheduled on.

        The planning half of a source reload: nothing here touches the
        scheduler, and anything that cannot be scheduled raises before the
        caller has removed the running jobs.
        :meth:`_schedule_source_runners` is the start-up counterpart, which
        skips what this refuses.

        Stricter than start-up on both counts. An interval string naming no
        usable interval (``hourly``, ``@daily``) raises instead of taking
        :func:`_parse_interval`'s 2h default: at boot a conservative cadence
        beats a source that never runs, but on a reload it moves a source off
        the cadence the operator wrote while the response reports success. A
        runner whose source has no config section is dropped here rather than
        at the scheduler, so the response can be built from what was scheduled.

        Raises :class:`InvalidScheduleError`, naming the source.
        """
        planned: list[tuple[SourceRunner, CronTrigger | IntervalTrigger, str]] = []
        for runner in runners:
            schedule_str = self._source_schedule(runner)
            if schedule_str is None:
                continue
            source_name = runner.source.source_name
            try:
                trigger = _crontab_to_trigger(schedule_str, timezone=self.timezone)
            except NotCrontabError:
                seconds = _interval_seconds(schedule_str)
                if seconds is None:
                    raise InvalidScheduleError(
                        f"Source '{source_name}': schedule {schedule_str!r} is "
                        "neither a crontab expression nor an interval",
                    ) from None
                trigger = IntervalTrigger(seconds=seconds, timezone=self.timezone)
            except InvalidScheduleError as e:
                raise InvalidScheduleError(f"Source '{source_name}': {e}") from e
            planned.append((runner, trigger, schedule_str))
        return planned

    def _apply_source_runners(self, planned: list) -> None:
        """Put planned runner/trigger pairs on the scheduler (wiring
        notifications). No parsing, so nothing here can fail half-way."""
        for runner, trigger, schedule_str in planned:
            if self.notification_service is not None:
                runner.set_notification_service(self.notification_service)
            source_name = runner.source.source_name
            self.scheduler.add_job(
                self._run_source_wrapper,
                trigger,
                args=[runner],
                id=runner.job_id,
                name=f"Source: {source_name}",
                replace_existing=True,
            )
            logger.info("Scheduled source: %s (%s)", source_name, schedule_str)

    def _schedule_source_runners(self, runners: list) -> None:
        """Schedule already-built source runners, skipping the unschedulable.

        The start-up path, deliberately lenient: one source with a typo in its
        schedule must not cost the daemon the others, and an interval string the
        parser cannot use falls back to 2h rather than leaving the source
        unscheduled. A reload plans first and refuses the whole change instead
        (:meth:`_plan_source_runners`).
        """
        planned = []
        for runner in runners:
            schedule_str = self._source_schedule(runner)
            if schedule_str is None:
                continue
            try:
                trigger = _crontab_to_trigger(schedule_str, timezone=self.timezone)
            except NotCrontabError:
                seconds = _parse_interval(schedule_str)
                trigger = IntervalTrigger(seconds=seconds, timezone=self.timezone)
            except InvalidScheduleError as e:
                # Same call as the cron loop, same answer — skip this one, keep
                # the rest. Letting it reach the caller's `except Exception`
                # would abandon every source after it in the list under a single
                # "failed to register source runners" warning naming the wrong
                # problem.
                logger.error(
                    "Source '%s' will not be scheduled: %s",
                    runner.source.source_name, e,
                )
                continue
            planned.append((runner, trigger, schedule_str))
        self._apply_source_runners(planned)

    def _source_config(self) -> NerveConfig:
        """The config to build source runners from.

        The live config, except that ``sync.github.mode`` keeps the value the
        service started with: the mode is restart-only, so a reload must not
        swap the GitHub source under a running hosted runtime (or bring one up
        that does not exist). Shallow copies, so nothing else is frozen.
        """
        config = self.config
        github = getattr(getattr(config, "sync", None), "github", None)
        if self._github_mode is None or github is None or github.mode == self._github_mode:
            return config
        pinned_github = copy.copy(github)
        pinned_github.mode = self._github_mode
        pinned_sync = copy.copy(config.sync)
        pinned_sync.github = pinned_github
        pinned = copy.copy(config)
        pinned.sync = pinned_sync
        return pinned

    def _register_source_runners(self) -> None:
        """Build + schedule source runners at startup. Swallows errors so a bad
        source config never crashes the daemon boot."""
        try:
            from nerve.sources.registry import build_source_runners

            self._source_runners = build_source_runners(self._source_config(), self.db)
            self._wire_source_runners(self._source_runners)
            self._schedule_source_runners(self._source_runners)
        except Exception as e:  # noqa: BLE001 — boot must not fail on a bad source
            logger.warning("Failed to register source runners: %s", e, exc_info=True)

    def _wire_source_runners(self, runners: list) -> None:
        """Have each runner make the cursors of the jobs gated on its source
        live before it stores a batch of records
        (:meth:`_start_gate_cursors`)."""
        for runner in runners:
            runner.before_store = functools.partial(
                self._start_gate_cursors, runner.source.source_name,
            )

    async def _start_gate_cursors(self, source: str) -> None:
        """Make the cursors on *source* live that the jobs on the schedule read
        through a ``messages`` gate that names it
        (:meth:`MessagesGate.start_cursor`).

        A runner awaits this right before it stores a batch of records
        (:attr:`SourceRunner.before_store`), whatever started the run: its
        schedule, a delivery, a manual sync. A record is then unread for every
        job that is on the schedule when the record is stored. That includes a
        job added or switched on a moment ago, also while the run was going,
        and one whose cursor expired in a quiet spell: the check of the run
        that the record's delivery starts would otherwise start the cursor
        past the record. A failure raises, and the runner does not store the
        batch, so the next run fetches it again.
        """
        from nerve.cron.gates import MessagesGate

        for job in self._jobs:
            if not job.enabled or self.scheduler.get_job(job.id) is None:
                continue
            for gate in job.gates:
                if isinstance(gate, MessagesGate) and source in gate.sources:
                    await gate.start_cursor(self._gate_context(job), source)

    async def reload_sources(self) -> dict:
        """Rebuild source runners from config and reschedule them without a
        restart (picks up added/removed sources and schedule changes).

        All-or-nothing, like :meth:`reload`. Building the runners and planning
        every trigger both happen before a single job is removed, so a build
        failure or a schedule the scheduler will not take raises with the
        running sources exactly as they were. Removing first and parsing the new
        schedules afterwards is how a working ``*/15`` came to be destroyed by
        the typo meant to replace it, with the source still named under
        ``sources`` and the reload answering ``ok``.

        The returned ``sources`` are the runners that are on the scheduler, not
        the ones that were built: those are the same list only when nothing was
        dropped, and the case where they differ is the one a caller needs told.

        Runners schedule under ``source:<name>``, and the whole ``source:``
        namespace is refused to cron jobs when they are loaded, so the
        ``replace_existing=True`` below cannot take a user's job away from them.
        The reservation has to cover the namespace rather than the runners that
        happen to be live: otherwise a job could hold ``source:telegram`` while
        telegram is switched off and lose its trigger — permanently, and while
        every reload kept counting it as enabled — the moment it was switched
        back on.
        """
        from nerve.sources.registry import build_source_runners

        async with self._reload_lock:
            # -- Plan: everything that can fail, before anything is applied ----
            new_runners = build_source_runners(self._source_config(), self.db)  # may raise → caller reports
            planned = self._plan_source_runners(new_runners)

            # -- Apply: scheduler bookkeeping only -----------------------------
            old_ids = {r.job_id for r in self._source_runners}
            for jid in old_ids:
                if self.scheduler.get_job(jid) is not None:
                    self.scheduler.remove_job(jid)
            self._source_runners = new_runners
            self._wire_source_runners(new_runners)
            self._apply_source_runners(planned)
            new_ids = {runner.job_id for runner, _, _ in planned}
        self._schedule_changed()
        return {
            "sources": sorted(new_ids),
            "removed": sorted(old_ids - new_ids),
        }

    async def stop(self) -> None:
        """Stop the clock watcher, the catch-ups it started, the schedule
        listeners still running, the runs for delivered source records, the
        deferred-run scan and the lane's preemptions, and the scheduler.

        Nothing new starts once this begins: the scheduler is paused first, and
        the clock check, the catch-ups, the schedule listeners and the source
        deliveries do nothing more. The watcher, the catch-ups, the listener
        tasks, the deferred-run scan, the preemptions and the runs for
        delivered source records, pending or already going, are cancelled and
        given ``_STOP_WAIT_SECONDS`` to wind down; then the scheduler shuts
        down, which cancels the runs it has in flight. The deferred queue is
        machine-state, not a promise: after a restart the job's catch-up (or
        its next fire) decides what runs. Stopping again does nothing.
        """
        if self._stopping:
            return
        self._stopping = True
        if self.scheduler.running:
            self.scheduler.pause()
        if self._running_listener is not None:
            try:
                self.engine.sessions.remove_running_listener(self._running_listener)
            except Exception:
                logger.warning(
                    "Could not remove the cron lane's session listener",
                    exc_info=True,
                )
            self._running_listener = None
        self._deferred.clear()
        watcher, self._clock_watch_task = self._clock_watch_task, None
        pending = {
            t for t in (
                watcher, *self._catchup_tasks, *self._listener_tasks,
                *self._delivery_tasks.values(), *self._delivery_started,
                self._deferred_task, *self._preempt_tasks,
            )
            if t is not None
        }
        for task in pending:
            task.cancel()
        if pending:
            _, unfinished = await asyncio.wait(pending, timeout=_STOP_WAIT_SECONDS)
            if unfinished:
                logger.warning(
                    "%d cron task(s) did not stop within %gs of being cancelled; "
                    "stopping the scheduler anyway",
                    len(unfinished), _STOP_WAIT_SECONDS,
                )
        self._clock_sample = None
        if self.scheduler.running:
            self.scheduler.shutdown(wait=False)
        logger.info("Cron service stopped")

    # -- Pauses of the machine -------------------------------------------------
    #
    # The scheduler waits for its next run on the event loop's timer, which runs
    # on the monotonic clock, and decides what is due by the wall clock. While
    # the whole machine is paused (host sleep, suspend, a VM snapshot restore)
    # the monotonic clock stands still and the wall clock is stepped forward on
    # resume, so the timer comes back late by the length of the pause. A run
    # that came due during the pause would then start late — and be dropped as
    # missed when it is later than the misfire grace — or wait out the rest of
    # a timer armed before the pause. Instead the service notices the step,
    # moves every trigger the scheduler would drop as late past the pause, and
    # runs the jobs that want a catch-up once, as the startup catch-up does for
    # downtime.

    async def _watch_clock(self) -> None:
        """Check the clock now and every ``_CLOCK_WATCH_SECONDS`` until the
        scheduler or the service stops.

        Prompt detection. The scheduler checks the clock too, right before it
        looks for due jobs (see :class:`_ClockCheckingScheduler`), so whichever
        of the two runs first after a pause handles it. A catch-up runs as a
        task of its own, so the watcher goes on sampling while it runs.
        """
        while self.scheduler.running and not self._stopping:
            try:
                self._check_clock()
            except Exception:
                logger.exception("Handling a pause of the machine failed")
            await asyncio.sleep(_CLOCK_WATCH_SECONDS)

    def _sample_clock(self) -> tuple[datetime, datetime, float] | None:
        """Take a clock sample and compare it with the previous one.

        Returns ``(paused_from, paused_to, step)`` when the wall clock got at
        least ``_CLOCK_STEP_SECONDS`` further ahead than the monotonic clock in
        between: the pause lies after the previous sample's wall time and ends
        now, and ``step`` is how much further the wall clock went. ``None``
        otherwise, and for the first sample. A wall clock set back is not a
        pause and is left to the scheduler, as before.
        """
        wall, mono = time.time(), time.monotonic()
        previous, self._clock_sample = self._clock_sample, (wall, mono)
        if previous is None:
            return None
        step = (wall - previous[0]) - (mono - previous[1])
        if step < _CLOCK_STEP_SECONDS:
            return None
        return (
            datetime.fromtimestamp(previous[0], tz=UTC),
            datetime.fromtimestamp(wall, tz=UTC),
            step,
        )

    def _check_clock(self) -> None:
        """Take a clock sample, and handle the pause it shows, if any.

        The watcher's check, and the scheduler's hook right before it looks for
        due jobs. Runs on the event loop and never waits: the triggers move at
        once, and the catch-up runs start as a task (see :meth:`_on_clock_step`).
        Does nothing once the service is stopping.
        """
        if self._stopping:
            return
        step = self._sample_clock()
        if step is not None:
            self._on_clock_step(*step)

    def _on_clock_step(
        self, paused_from: datetime, paused_to: datetime, step: float | None = None,
    ) -> asyncio.Task | None:
        """Move the triggers past a pause now, and start running once what came
        due during it.

        ``paused_from`` and ``paused_to`` bound the pause; ``step`` is how far
        the wall clock jumped, for the log line (default: the whole window).
        The jobs join those still waiting from an earlier pause, once each, and
        run in a task of their own, which waits its turn behind any catch-up
        still running. Returns that task, or ``None`` when nothing that came
        due wants a catch-up.
        """
        due = self._rearm_after_pause(paused_from, paused_to, step)
        if not due:
            return None
        for job_id in due:
            # Counted now, so the catch-up can tell whether the job has run by
            # the time its turn comes.
            self._catchup_due[job_id] = self._runs.started(job_id)
        task = asyncio.get_running_loop().create_task(self._catch_up_after_pause())
        self._catchup_tasks.add(task)
        task.add_done_callback(self._catch_up_done)
        return task

    def _catch_up_done(self, task: asyncio.Task) -> None:
        self._catchup_tasks.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error("Catching up after a pause failed", exc_info=error)

    def _rearm_after_pause(
        self, paused_from: datetime, paused_to: datetime, step: float | None = None,
    ) -> list[str]:
        """Move every trigger that came due during a pause to its next fire time.

        Covers what this service scheduled — cron jobs, source runners, cleanup
        and the wakeup sweep — whose next run time came more than the misfire
        grace before ``paused_to``: it came due during the pause, has not run,
        and the scheduler would drop it as late. Each moves to the first fire
        time of its own trigger after ``paused_to``, so the scheduler neither
        runs it again nor reports it missed, and an interval job stays on the
        cadence its trigger was anchored to. A run that came due within the
        grace stays where it is: the scheduler runs it late, as it would have
        without the pause. Anything else on the scheduler keeps the scheduler's
        own handling.

        Synchronous, so that nothing gets to look at the old fire times in
        between. Returns the ids to run once now: the cron jobs with
        ``catchup``, the source runners and cleanup — except one with a run
        still going, which the fire that came due would have found going too
        (see :meth:`_may_start`). A job with ``catchup: false`` only moves on,
        with a ``missed`` row for the run it skips unless its gates would have
        skipped that run (see :meth:`_record_paused_run`); the wakeup sweep
        (which fires every due session wakeup on its next pass) only moves on.
        Jobs are handled one by one: one that cannot be moved is logged and
        left to the scheduler, and the rest still move.
        """
        after = paused_to + timedelta(microseconds=1)
        grace = timedelta(seconds=_MISFIRE_GRACE_SECONDS)
        rearmed = 0
        due: list[str] = []
        for sched_job in self.scheduler.get_jobs():
            try:
                func = sched_job.func
                if func == self._run_job_wrapper:
                    catchup = sched_job.args[0].catchup
                elif func in (self._run_source_wrapper, self._cleanup_expired):
                    catchup = True
                elif func == self._sweep_wakeups:
                    catchup = False
                else:
                    continue
                missed = getattr(sched_job, "next_run_time", None)
                if missed is None or missed > paused_to or paused_to - missed <= grace:
                    continue  # not due, or the scheduler still runs it late
                upcoming = sched_job.trigger.get_next_fire_time(None, after)
                if upcoming is None:
                    continue  # the trigger is done; the scheduler retires the job
                self.scheduler.modify_job(sched_job.id, next_run_time=upcoming)
                rearmed += 1
                if catchup:
                    if self._may_start(sched_job.id, "catchup"):
                        due.append(sched_job.id)
                        self._catchup_due_at[sched_job.id] = missed
                elif func == self._run_job_wrapper:
                    asyncio.create_task(
                        self._record_paused_run(sched_job.args[0], missed),
                    )
            except Exception:
                logger.exception("Could not move %s past the pause", sched_job.id)
        # Re-arm the scheduler's own timer against the stepped clock too.
        if self.scheduler.running:
            self.scheduler.wakeup()
        if step is None:
            step = (paused_to - paused_from).total_seconds()
        logger.info(
            "Clock jumped %.0fs ahead (paused between %s and %s): re-armed %d "
            "scheduled jobs, catching up %d in %ss",
            step,
            paused_from.astimezone(self.timezone).isoformat(timespec="seconds"),
            paused_to.astimezone(self.timezone).isoformat(timespec="seconds"),
            rearmed,
            len(due),
            _CATCHUP_SETTLE_SECONDS,
        )
        if rearmed:
            self._schedule_changed()
        return due

    async def _record_paused_run(self, job: CronJob, due: datetime) -> None:
        """Record the run that *job*, a job with ``catchup: false``, skipped by
        coming due at *due* during a pause of the machine.

        The run is missed, and recorded like a run the scheduler drops for
        being late, only if the job's gates would have let it run. If they
        would have skipped it, it is skipped as a scheduled run that its gates
        skip is: no ``cron_logs`` row, a log line, and the schedule listeners
        are told. The gates are asked for their forecast for *due*, as
        :meth:`next_scheduled` asks them about a run to come — the answer that
        left this run out of the next scheduled tick — and not for their
        check, which may keep state for a run it lets through (a cursor
        renewed, a fingerprint stored) when this run never happened. A
        forecast that raises lets the run through, as a check that raises does.
        """
        if job.gates:
            from nerve.cron.gates import forecast_gates

            decision = await forecast_gates(
                job.gates, self._gate_context(job, as_of=due), due,
            )
            if not decision.should_run:
                logger.debug(
                    "Skipping cron job %s, due at %s while the machine was paused: %s",
                    job.id,
                    due.astimezone(self.timezone).isoformat(timespec="seconds"),
                    decision.reason,
                )
                self._schedule_changed()
                return
        await self._record_missed_run(job.id, due, error=_PAUSED_MISS)

    async def _catch_up_after_pause(self) -> None:
        """Run once each job waiting to be caught up, concurrently, through
        the normal wrappers.

        Waits ``_CATCHUP_SETTLE_SECONDS`` for the network to come back, then
        for any earlier catch-up to finish, so two never overlap, and only
        then looks each job up as the scheduler holds it now: a job removed
        meanwhile does not run, one redefined runs as it is now, and one that
        has started a run since it was queued is not caught up on top of it.
        Gates, ``lock`` and the run log apply as for a scheduled run; the
        gates are asked about the time the job came due (see
        :attr:`nerve.cron.gates.GateContext.as_of`).
        """
        await asyncio.sleep(_CATCHUP_SETTLE_SECONDS)
        async with self._catchup_lock:
            if self._stopping or not self.scheduler.running:
                return  # stopped while waiting its turn
            queued, self._catchup_due = self._catchup_due, {}
            runs = {
                job_id: run
                for job_id, started in queued.items()
                if (run := self._catch_up_run(job_id, started)) is not None
            }
            results = await asyncio.gather(*runs.values(), return_exceptions=True)
        for job_id, result in zip(runs, results, strict=True):
            if isinstance(result, BaseException):
                logger.error("Catch-up run of %s after a pause failed: %s", job_id, result)

    def _catch_up_run(self, job_id: str, started: int) -> Awaitable[None] | None:
        """The catch-up run of *job_id*, which had started *started* runs when
        it was queued — or ``None`` when it is gone or has run since."""
        came_due = self._catchup_due_at.pop(job_id, None)
        sched_job = self.scheduler.get_job(job_id)
        if sched_job is None:
            logger.info("Not catching up %s: it is no longer scheduled", job_id)
            return None
        if self._runs.started(job_id) != started:
            logger.info("Not catching up %s: it has run since the pause", job_id)
            return None
        if sched_job.func == self._run_job_wrapper:
            return self._run_job_wrapper(
                sched_job.args[0], origin="catchup", as_of=came_due,
            )
        if sched_job.func == self._run_source_wrapper:
            return self._run_source_wrapper(sched_job.args[0], origin="catchup")
        if sched_job.func == self._cleanup_expired:
            # Once a day at a fixed time, which a machine that is mostly paused
            # may never be awake for; running it twice does no harm.
            return self._cleanup_expired()
        return None

    # -- Persistent timers -------------------------------------------------

    async def _make_trigger(self, job: CronJob) -> CronTrigger | IntervalTrigger:
        """Create an APScheduler trigger for a job.

        For interval schedules, anchors to the last successful run so
        the cadence survives restarts (persistent timer).

        Raises :class:`InvalidScheduleError` for a crontab the scheduler
        rejects; each caller decides what refusing means (see start() and
        reload()).
        """
        try:
            return _crontab_to_trigger(job.schedule, timezone=self.timezone)
        except NotCrontabError:
            pass  # not a crontab → an interval string like "4h"
        except InvalidScheduleError as e:
            # Name the job: the schedule alone doesn't say which YAML entry to
            # go and fix, and this message is what an operator sees, either in
            # the startup log or in the reload's 400.
            raise InvalidScheduleError(f"Cron job '{job.id}': {e}") from e

        seconds = _parse_interval(job.schedule)
        last_run = await self.db.get_last_successful_cron_run(job.id)
        if last_run and last_run.get("finished_at"):
            start_date = _parse_timestamp(last_run["finished_at"])
            logger.debug(
                "Aligning interval for %s: start_date=%s", job.id, start_date,
            )
            return IntervalTrigger(
                seconds=seconds,
                start_date=start_date,
                timezone=self.timezone,
            )
        return IntervalTrigger(seconds=seconds, timezone=self.timezone)

    async def _catchup_missed_jobs(self) -> None:
        """Fire jobs that should have run while the server was down.

        Each overdue job fires exactly once regardless of how many runs
        were missed.  Jobs run concurrently, and a catch-up after a pause of
        the machine waits for them (see :meth:`_catch_up_after_pause`).
        """
        now = datetime.now(timezone.utc)
        overdue: list[CronJob] = []

        for job in self._jobs:
            if not job.enabled or not job.catchup:
                continue

            last_run = await self.db.get_last_successful_cron_run(job.id)
            if not last_run or not last_run.get("finished_at"):
                continue  # first-ever run — no catch-up

            last_time = _parse_timestamp(last_run["finished_at"])
            if self._is_overdue(job, last_time, now, self.timezone):
                overdue.append(job)

        if not overdue:
            return

        logger.info(
            "Catching up %d missed jobs: %s",
            len(overdue), [j.id for j in overdue],
        )
        async with self._catchup_lock:
            await asyncio.gather(
                *(
                    self._run_job_wrapper(job, origin="catchup", as_of=now)
                    for job in overdue
                ),
            )

    @staticmethod
    def _is_overdue(
        job: CronJob,
        last_run: datetime,
        now: datetime,
        trigger_timezone: tzinfo | None = None,
    ) -> bool:
        """Check if a job should have fired between *last_run* and *now*."""
        try:
            trigger = _crontab_to_trigger(
                job.schedule, timezone=trigger_timezone or timezone.utc,
            )
            next_fire = trigger.get_next_fire_time(last_run, last_run)
            return next_fire is not None and next_fire < now
        except NotCrontabError:
            seconds = _parse_interval(job.schedule)
            return (now - last_run).total_seconds() >= seconds
        except InvalidScheduleError:
            # start() refused to schedule this job, so it has no fire times it
            # could have missed. Catching it up would run, once per restart,
            # precisely the job the daemon declined to schedule. start() already
            # logged the typo, so this stays quiet rather than reporting it
            # twice per boot.
            return False

    # -- End persistent timers ---------------------------------------------

    # -- Persistent session generations --------------------------------------
    #
    # A persistent cron runs in a "generation" chat session. Instead of
    # resetting the SDK context in place (which piles every context epoch
    # into one endless chat), rotation RETIRES the current chat — keeping it
    # and its full history as a normal browsable session — and mints a fresh
    # chat for subsequent runs. The current generation for a job is tracked
    # in channel_sessions under the key ``cron:{job_id}``.

    def _channel_key(self, job_id: str) -> str:
        return f"cron:{job_id}"

    async def _current_persistent_session_id(self, job_id: str) -> str | None:
        """Resolve the current generation session for a persistent job.

        Returns None when there is no usable current session (never ran,
        chat deleted, or mapped session archived) — the caller mints a new
        generation. Pre-generation installs used the stable id
        ``cron:{job_id}`` directly; such a legacy session is adopted as the
        current generation once, unless it was already rotated out (its
        metadata carries ``rotated_at``).
        """
        key = self._channel_key(job_id)
        row = await self.db.get_channel_session(key)
        if row and row.get("session_id"):
            session = await self.db.get_session(row["session_id"])
            if session and session.get("status") != "archived":
                return row["session_id"]
            # Mapped chat was deleted or archived → start a new generation.
            return None

        # Legacy fallback: adopt the stable-id session from installs that
        # predate generation chats, so their SDK context carries over.
        legacy = await self.db.get_session(key)
        if legacy and legacy.get("status") != "archived":
            try:
                meta = json.loads(legacy.get("metadata") or "{}")
            except (TypeError, ValueError):
                meta = {}
            if not meta.get("rotated_at"):
                await self.db.set_channel_session(key, key)
                logger.info(
                    "Adopted legacy persistent cron session %s as current "
                    "generation", key,
                )
                return key
        return None

    async def _start_new_generation(
        self, job_id: str, *, cause: CauseArg = CAUSE_FROM_ACTOR,
    ) -> str:
        """Create a fresh chat session for a persistent job and map it.

        ``cause`` is the session's cause: by default the system actor; the
        person whose "Run now" creates the generation.
        """
        session_id = f"cron:{job_id}:{new_cron_run_id()}"
        await self.engine.sessions.get_or_create(
            session_id, title=f"Cron: {job_id}", source="cron",
            actor=self.db.system_actor, cause=cause, origin=cron_origin(job_id),
        )
        await self.db.set_channel_session(self._channel_key(job_id), session_id)
        logger.info(
            "Started new chat for persistent cron %s: %s", job_id, session_id,
        )
        return session_id

    async def _retire_session(
        self, job_id: str, session_id: str, reason: str,
    ) -> None:
        """Retire a persistent cron generation, preserving its chat history.

        The session row, its messages, usage, and events are left untouched —
        the chat stays browsable (and even resumable) in the UI and ages out
        via the normal session-archival cleanup. This only:

        - schedules memU indexing of the retiring context (safety net),
        - cancels the session's pending wakeups (a retired thread must not
          resurrect itself alongside the new generation),
        - stamps ``rotated_at`` in the session metadata (prevents legacy
          re-adoption) and retitles the chat with its end date (the system
          actor's change for the session's cause).
        """
        # Scheduled, not awaited: memorization queues on a global lock and
        # awaiting it would delay the run start by the whole queue wait.
        # The lower bound is frozen at scheduling time.
        try:
            await self.engine.schedule_memorize(session_id)
        except Exception as e:
            logger.warning(
                "Pre-rotation memorize failed for %s: %s", session_id, e,
            )

        try:
            cancelled = await self.db.cancel_wakeups_for_session(session_id)
            if cancelled:
                logger.info(
                    "Cancelled %d pending wakeup(s) for retired cron "
                    "session %s", cancelled, session_id,
                )
        except Exception as e:
            logger.warning(
                "Failed to cancel wakeups for %s: %s", session_id, e,
            )

        try:
            session = await self.db.get_session(session_id) or {}
            try:
                meta = json.loads(session.get("metadata") or "{}")
            except (TypeError, ValueError):
                meta = {}
            meta["rotated_at"] = datetime.now(timezone.utc).isoformat()
            await self.db.update_session_metadata(session_id, meta)

            date_str = datetime.now(self.timezone).strftime("%Y-%m-%d")
            title = session.get("title") or f"Cron: {job_id}"
            # Nerve's change in the session, for the session's cause.
            await self.db.update_session_title(
                session_id, f"{title} (until {date_str})",
                attribution=attribution_for(
                    self.db.system_actor, session.get("caused_by_actor_id"),
                ),
                reason="cron_rotation",
            )
        except Exception as e:
            logger.warning(
                "Failed to stamp retired session %s: %s", session_id, e,
            )

        logger.info(
            "Retired persistent cron session %s (%s) — history preserved",
            session_id, reason,
        )

    def _rotation_reason(
        self, session: dict, rotate_hours: int, rotate_at: str,
    ) -> str | None:
        """Decide whether a generation is due for rotation.

        Returns a human-readable reason string, or None when the session
        should keep running. ``connected_at`` marks the start of the current
        SDK context (it is preserved across resumes), so it doubles as the
        generation's epoch.

        If rotate_at is set (e.g. "04:00"), rotation happens once per day
        at that local time instead of using the hours-based approach.
        """
        now = datetime.now(timezone.utc)

        connected_at_str = session.get("connected_at")
        if not connected_at_str:
            return None
        try:
            ts = connected_at_str
            if "T" not in ts:
                ts = ts.replace(" ", "T")
            if not ts.endswith(("Z", "+00:00")):
                ts += "+00:00"
            connected_at = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            logger.warning(
                "Invalid connected_at for cron session: %s", connected_at_str,
            )
            return None

        if rotate_at:
            # Time-of-day rotation: rotate if session started before today's
            # rotate_at and current time is past it.
            try:
                hour, minute = (int(x) for x in rotate_at.split(":"))
            except (ValueError, TypeError):
                logger.warning("Invalid context_rotate_at: %s", rotate_at)
                return None

            today_rotate = now.astimezone(self.timezone).replace(
                hour=hour, minute=minute, second=0, microsecond=0,
            )
            today_rotate_utc = today_rotate.astimezone(timezone.utc)

            if now >= today_rotate_utc and connected_at < today_rotate_utc:
                return f"rotate_at={rotate_at}"
        elif rotate_hours > 0:
            age_hours = (now - connected_at).total_seconds() / 3600
            if age_hours >= rotate_hours:
                return f"age {age_hours:.1f}h >= {rotate_hours}h"
        return None

    async def _resolve_persistent_session(
        self, job: CronJob, *, cause: CauseArg = CAUSE_FROM_ACTOR,
    ) -> tuple[str, bool]:
        """Pick the chat session for a persistent run, rotating if due.

        Returns ``(session_id, rotated)``. When rotation is due, the current
        generation is retired (chat + history preserved as its own session)
        and a brand-new chat is minted for this and subsequent runs, with
        ``cause`` as its cause. A current generation keeps its cause.
        """
        current = await self._current_persistent_session_id(job.id)
        rotated = False

        if current and (job.context_rotate_at or job.context_rotate_hours > 0):
            session = await self.db.get_session(current)
            if session:
                reason = self._rotation_reason(
                    session, job.context_rotate_hours, job.context_rotate_at,
                )
                if reason:
                    await self._retire_session(job.id, current, reason)
                    current = None
                    rotated = True

        if current is None:
            current = await self._start_new_generation(job.id, cause=cause)
        return current, rotated

    # -- End persistent session generations ----------------------------------

    def _rewrite_system_file(self) -> None:
        """``system.yaml`` gets this release's values where it holds what an
        earlier release shipped for a built-in job, so that the file shows
        what runs (:func:`nerve.setup_writer.rewrite_superseded_cron_values`):
        at the start before the jobs are loaded, at a reload once it is
        applied.

        Not under lockdown, and not in a workspace that is a git repository:
        there the file changes through the repository
        (:meth:`_in_git_workspace`). The jobs of a file that is left as it is
        have this release's values all the same (:func:`bring_up_to_date`).
        Whatever goes wrong here, the scheduler goes on: a failure to write a
        file must not cost the schedule.
        """
        system_file = self.config.cron.system_file
        try:
            path = Path(system_file)
            if self.config.lockdown or self._in_git_workspace(path):
                return
            written = rewrite_superseded_cron_values(path)
        except Exception as e:  # noqa: BLE001 — never at the cost of the schedule
            logger.warning(
                "Cron: could not write this release's values into %s: %s", system_file, e,
            )
            return
        for job_id, keys in written.items():
            logger.info(
                "Cron job %s: its %s in system.yaml %s what an earlier release shipped; "
                "the file now has this release's",
                job_id, ", ".join(keys), "was" if len(keys) == 1 else "were",
            )

    def _load_merged_jobs(self, strict: bool = False) -> list[CronJob]:
        """Load and merge jobs from system.yaml and jobs.yaml.

        System jobs come from system.yaml (managed by `nerve init`).
        User jobs come from jobs.yaml (user-defined; Nerve only switches a job there).
        If a user job has the same ID as a system job, the user version wins.

        Jobs holding an id the daemon reserves for itself are dropped here, so
        no caller can schedule, catch up or hand-run one.

        With ``strict=True`` a malformed file raises ConfigError instead of
        being silently treated as empty (used by reload()).
        """
        system_file = self.config.cron.system_file
        jobs_file = self.config.cron.jobs_file

        user_jobs = load_jobs(jobs_file, strict=strict)
        # A built-in job has the gates it ships with unless its entry states
        # some. A job that jobs.yaml replaces is not loaded for running, so
        # it is given none (and no line in the log says it runs under them).
        replaced = {j.id for j in user_jobs}
        backend = self.config.memory.backend
        system_jobs = load_jobs(
            system_file, strict=strict,
            default_run_if=lambda job_id: (
                [] if job_id in replaced else default_run_if(job_id, backend)
            ),
        )

        if not system_jobs and user_jobs:
            # Backward compat: old install with everything in jobs.yaml
            logger.info(
                "No system.yaml found — loading all crons from jobs.yaml "
                "(run 'nerve init' to split)"
            )
            # Tag all as user-sourced (no system file yet)
            for j in user_jobs:
                j.metadata["_source"] = "user"
            _say_what_jobs_yaml_keeps(user_jobs)
            if self.config.memory.backend == "loom":
                # The built-in jobs live here too on such an install.
                _reword_for_loom(user_jobs)
            kept, self._rejected_job_ids = _drop_reserved(user_jobs)
            return kept

        # Tag sources for display in CLI
        for j in system_jobs:
            j.metadata["_source"] = "system"
        for j in user_jobs:
            j.metadata["_source"] = "user"
        merged = merge_jobs(system_jobs, user_jobs)
        # The system.yaml entries that run, and before the Loom wording: that
        # is told by the memU prompt this release ships.
        bring_up_to_date([j for j in merged if j.metadata["_source"] == "system"])
        if self.config.memory.backend == "loom":
            _reword_for_loom(system_jobs)
        _say_what_jobs_yaml_keeps([j for j in merged if j.metadata["_source"] == "user"])

        # Merge: user jobs override system jobs with same ID
        system_ids = {j.id for j in system_jobs}
        for job in user_jobs:
            if job.id in system_ids:
                logger.warning(
                    "User job '%s' shadows system job — user version used",
                    job.id,
                )

        kept, self._rejected_job_ids = _drop_reserved(merged)
        return kept

    async def _run_job_wrapper(
        self, job: CronJob, attribution: Attribution | None = None,
        *, origin: RunOrigin = "schedule", as_of: datetime | None = None,
    ) -> None:
        """Wrapper to run a cron job with logging and optional lock.

        ``attribution`` names who started the run and its cause. ``None``
        (the scheduler's call) is the instance's own run. ``origin`` says how
        the run was started; the scheduler's call is ``"schedule"``. ``as_of``
        is the time a catch-up asks the gates about (see
        :meth:`_run_job_inner`). A run that
        would overlap another run of the job is skipped as :meth:`_may_start`
        says; otherwise it counts as in progress until it ends.

        However the run ends — done, failed, skipped by a gate or for
        overlapping another run — the schedule listeners hear about it: it can
        change what runs next.
        """
        try:
            if not self._may_start(job.id, origin, lock=job.lock):
                return
            if origin != "deferred":
                # A start that really goes through serves the job's deferred
                # run too: the fire (or delivery, or hand start) supersedes
                # the one that was deferred, so the resume scan does not run
                # the job twice in a minute. Only a start that got this far
                # earns that — a start _may_start refused says nothing about
                # the deferred run still waiting. A deferred start consumed
                # its queue entry before the wrapper was called.
                self._deferred.pop(job.id, None)
            with self._runs.track(job.id, origin):
                if job.lock:
                    lock = self._job_locks.setdefault(job.id, asyncio.Lock())
                    async with lock:
                        await self._run_job_inner(
                            job, attribution, origin=origin, as_of=as_of,
                        )
                else:
                    await self._run_job_inner(
                        job, attribution, origin=origin, as_of=as_of,
                    )
        finally:
            self._schedule_changed()

    def _may_start(self, job_id: str, origin: RunOrigin, *, lock: bool = False) -> bool:
        """Whether a run of *job_id* started as *origin* may start now.

        The scheduler never starts a job while its previous scheduled run is
        still going; it skips that fire. A catch-up stands in for a scheduled
        fire, so the same rule holds between the two: a catch-up is skipped
        while any run of the job is going, and a scheduled fire while a
        catch-up of the job is going. A run for delivered source records goes
        on in place of the job's scheduled run too, so a scheduled fire is
        skipped while one is going, except for a job with *lock*, whose fire
        waits for it on the lock instead. Each skip is logged. A manual run
        always starts (with ``lock`` it waits for the run before it), and so
        does a run for delivered records, which waits for the job's runs in
        flight before it starts.
        """
        if origin == "catchup" and self._runs.running(job_id):
            logger.info("Not catching up %s: a run of it is still going", job_id)
            return False
        if origin == "deferred" and self._runs.running(job_id):
            # The deferred run waited for the lane to quiet; a run of the job
            # started meanwhile (its next fire, say) stands in for it.
            logger.info(
                "Not running the deferred %s: a run of it is still going", job_id,
            )
            return False
        if origin == "schedule" and self._runs.running(job_id, "catchup"):
            logger.info(
                "Skipping the scheduled run of %s: its catch-up run is still going",
                job_id,
            )
            return False
        if origin == "schedule" and not lock and self._runs.running(job_id, "delivery"):
            logger.info(
                "Skipping the scheduled run of %s: a run for newly delivered source "
                "records is still going",
                job_id,
            )
            return False
        return True

    def _gate_context(self, job: CronJob, as_of: datetime | None = None) -> GateContext:
        """What the gates of *job* are checked and forecast with: the loaded
        jobs, and the time the check is made for when that is not now."""
        from nerve.cron.gates import GateContext

        return GateContext(
            job_id=job.id, db=self.db, jobs={j.id: j for j in self._jobs},
            as_of=as_of,
        )

    async def _run_job_inner(
        self, job: CronJob, attribution: Attribution | None = None,
        *, origin: RunOrigin = "schedule", as_of: datetime | None = None,
    ) -> None:
        """Inner implementation of job execution.

        ``origin`` says how the run was started: a manual run is checked only
        by the gates that hold for one. ``as_of`` is the time a catch-up asks
        the gates about: when the run it stands in for came due.
        """
        # The engine is draining before a shutdown. Write no log row, so the
        # catch-up after the restart sees the job as overdue.
        if not self.engine.accepting_turns:
            logger.info("Skipping cron job %s: Nerve is draining", job.id)
            return

        # The pause of the cron lane: while the person holds the model, a
        # queue job defers to the resume scan and a skip job waits for its
        # next fire (see _yield_if_interactive_busy). Ahead of the gates so
        # their record_run side effects — the watermarks they advance — wait
        # for a run that really starts.
        if await self._yield_if_interactive_busy(job, origin):
            return

        # Pre-check: skip if any configured run gate is unsatisfied. A run
        # that a person starts is checked only by the gates that say whether
        # the job has anything to act on (CronGate.checked_on_manual_runs).
        gate_notes: list[str] = []
        decision = None

        def record_run() -> None:
            """Tell the gates that the run starts (see GateDecision.record_run)."""
            if decision is not None:
                decision.record_run(job.id)

        gates = job.gates
        if origin == "manual":
            gates = [gate for gate in gates if gate.checked_on_manual_runs]
        if gates:
            from nerve.cron.gates import evaluate_gates

            ctx = self._gate_context(job, as_of)
            ctx.mcp_servers = self.engine.current_mcp_servers
            ctx.mcp_managed = self.engine.managed_mcp
            decision = await evaluate_gates(gates, ctx)
            if decision.notices:
                await self._send_gate_notices(job.id, decision.notices)
            if not decision.should_run:
                logger.info("Skipping cron job %s: %s", job.id, decision.reason)
                return
            gate_notes = decision.notes

        attribution = attribution or self._own_attribution()
        # A catch-up stands in for the run at ``as_of``: the agent_activity
        # window of the next run starts there.
        log_id = await self.db.log_cron_start(
            job.id, attribution=attribution, as_of=as_of,
        )
        logger.info("Running cron job: %s (mode=%s)", job.id, job.session_mode)

        if job.workflow is not None:
            # Workflow-run job: launch a budget-capped workflow run and
            # return — the run executes and notifies on its own, so none
            # of the cron session machinery below applies.
            await self._start_workflow_run(
                job, log_id, attribution, gate_notes=gate_notes, on_start=record_run,
            )
            return

        session_id: str | None = None

        # The lane takes an agent run's slot here, so a run queued behind the
        # cron runs ahead of it reads as this open log row waiting, not as a
        # fire that went missing. A workflow launch returned above and a
        # source runner never reaches this method: neither holds a model turn
        # of its own while it launches, and each has its own cap.
        try:
            await self._lane.acquire()
        except asyncio.CancelledError:
            # Died waiting for a slot — a shutdown with runs queued behind
            # the cap. Close the row it opened (missed, like any fire that
            # produced nothing) rather than leave it "going" forever: an
            # open row holds the restart's catch-up off the job. The lane
            # was never entered, so there is no slot to give back.
            try:
                await self.db.log_cron_finish(
                    log_id, "missed",
                    error="cancelled while waiting for a slot",
                )
            except Exception:  # a closing database may lose the row; the shutdown goes on
                logger.warning(
                    "Could not close the run log of %s, which died waiting "
                    "for a lane slot", job.id, exc_info=True,
                )
            raise
        try:
            # The pause found the lane quiet at the fire; waiting for a slot
            # takes time, and an interactive turn may have started since.
            # Re-ask before any session exists — the gates ran, but nothing
            # they record has, and the open log row closes with the reason.
            if await self._yield_if_interactive_busy(job, origin, log_id=log_id):
                return

            model = job.model or self.config.agent.cron_model
            effort = job.effort or None  # per-job effort override; None = source default (cron_effort)
            rotated = False
            base_prompt = job.resolve_prompt()

            # Determine the session id up front and link the run log to it
            # immediately, so the UI can open the chat of a *running* cron
            # instead of waiting for the run to finish.
            run_id: str | None = None
            if job.session_mode == "persistent":
                # Resolve the current generation chat, rotating to a fresh
                # one first when due (the old chat is preserved).
                session_id, rotated = await self._resolve_persistent_session(
                    job, cause=attribution.caused_by_actor_id,
                )
            else:
                # Isolated mode: per-run session. The run_id is generated
                # here (the engine would otherwise generate one of the same
                # shape) so the session id is known for the run log.
                run_id = new_cron_run_id()
                session_id = f"cron:{job.id}:{run_id}"
            try:
                await self.db.set_cron_log_session(log_id, session_id)
            except Exception as e:
                logger.warning(
                    "Failed to link cron log %s to session %s: %s",
                    log_id, session_id, e,
                )

            # Register the run with the lane: this session carries this job,
            # and the job's on_busy says whether a hand-over may stop it. Any
            # yield mark from an earlier run through a persistent session is
            # cleared before this one starts.
            self._preempted.discard(session_id)
            self._lane_sessions[session_id] = (job.id, job.on_busy)

            if job.session_mode == "persistent":
                # Determine prompt: full on first run, short reminder on subsequent
                prompt = base_prompt
                if job.reminder_mode:
                    session = await self.db.get_session(session_id)
                    is_resume = (
                        session
                        and session.get("sdk_session_id")
                        and not rotated
                    )
                    if is_resume:
                        prompt = (
                            "Scheduled run — continue with the same "
                            "task as before."
                        )
                    else:
                        prompt = base_prompt.rstrip() + (
                            "\n\n---\n"
                            "NOTE: This is a persistent cron with reminder "
                            "mode. On subsequent triggers you will receive "
                            "a short reminder instead of this full prompt. "
                            "Continue executing these instructions each time."
                        )

                record_run()
                result = await self.engine.run_persistent_cron(
                    job_id=job.id,
                    prompt=_with_gate_notes(prompt, gate_notes),
                    model=model,
                    session_id=session_id,
                    cache_ttl=job.cache_ttl,
                    effort=effort,
                    cause=attribution.caused_by_actor_id,
                    next_run=lambda: self._scheduled_next_run(job.id),
                )
            else:
                record_run()
                result = await self.engine.run_cron(
                    job_id=job.id,
                    prompt=_with_gate_notes(base_prompt, gate_notes),
                    model=model,
                    run_id=run_id,
                    cache_ttl=job.cache_ttl,
                    effort=effort,
                    cause=attribution.caused_by_actor_id,
                    next_run=lambda: self._scheduled_next_run(job.id),
                )

            response = result.text
            # Keep the tail of the response — for multi-message runs the
            # final summary lives at the end, not the beginning.
            output = response if len(response) <= 2000 else "…" + response[-2000:]
            if rotated:
                output = "[context rotated] " + output
            if session_id in self._preempted:
                # The run gave the model up on purpose for an interactive
                # turn (see _preempt_cron_runs): missed, not success (the
                # work was not done) and not error (nothing broke, no
                # health notice) — the job's next fire decides whether the
                # work still matters. The mark is checked first, before the
                # outcome: an interrupted turn can come back through any of
                # the outcome shapes, and none of them is the run's own end.
                await self.db.log_cron_finish(
                    log_id, "missed",
                    error="yielded to an interactive turn",
                    session_id=session_id,
                )
                logger.info("Cron job %s yielded to an interactive turn", job.id)
            elif result.outcome.ok:
                await self.db.log_cron_finish(
                    log_id, "success", output=output, session_id=session_id,
                )
                logger.info("Cron job %s completed (%d chars)", job.id, len(response))
                await self._send_health_notice(job.id, log_id, "success", session_id=session_id)
            else:
                error = result.outcome.describe()
                await self.db.log_cron_finish(
                    log_id, "error", output=output, error=error, session_id=session_id,
                )
                logger.warning("Cron job %s ended with %s", job.id, error)
                await self._send_health_notice(
                    job.id, log_id, "error", error=error, session_id=session_id,
                )

        except asyncio.CancelledError:
            # The run died with a cancellation instead of an outcome: either
            # a hand-over the runtime could only kill (the mark went up
            # before the stop was asked for — see _preempt_cron_runs), or the
            # daemon going down with a run still in flight. Close the row
            # either way — an open row reads as a run still going forever,
            # and holds the restart's catch-up off the job — then let the
            # cancellation travel on.
            reason = (
                "yielded to an interactive turn"
                if session_id in self._preempted
                else "cancelled while it was going"
            )
            try:
                await self.db.log_cron_finish(
                    log_id, "missed", error=reason, session_id=session_id,
                )
            except Exception:  # a closing database may lose the row; the shutdown goes on
                logger.warning(
                    "Could not close the run log of %s after its cancellation",
                    job.id, exc_info=True,
                )
            raise
        except Exception as e:
            logger.error("Cron job %s failed: %s", job.id, e, exc_info=True)
            await self.db.log_cron_finish(
                log_id, "error", error=str(e), session_id=session_id,
            )
            await self._send_health_notice(
                job.id, log_id, "error", error=str(e), session_id=session_id,
            )
        finally:
            # Whatever ended the run — done, failed, yielded, cancelled —
            # the lane forgets it and gives the slot back. The yield mark
            # goes with it: by here the run has read it (or died before it
            # could), and a mark for a session that is over would only
            # mislabel whatever next runs through that session id.
            if session_id is not None:
                self._lane_sessions.pop(session_id, None)
                self._preempted.discard(session_id)
            await self._lane.release()

    async def _send_gate_notices(self, job_id: str, notices: list) -> None:
        """Send the notices that the job's gates give about their own checks
        (:class:`nerve.cron.gates.GateNotice`).

        "Cron job <id>: run gate check failed" (high) carries the gate's
        message, "Cron job <id>: run gate check works again" (low) follows
        it. A gate gives each notice once, so this sends each one. A gate
        check is not a run: no run log row is written, and the job's run
        status and its run notices (:meth:`_send_health_notice`) stay as the
        runs left them. A notice that fails is logged.
        """
        for notice in notices:
            if notice.failed:
                logger.warning("Cron job %s: %s", job_id, notice.message)
            else:
                logger.info("Cron job %s: %s", job_id, notice.message)
            service = self.notification_service
            if service is None:
                continue
            title = f"Cron job {job_id}: run gate check " + (
                "failed" if notice.failed else "works again"
            )
            try:
                await service.send_notification(
                    session_id="system", title=title,
                    body=_failure_notice_body(notice.message) if notice.failed else notice.message,
                    priority="high" if notice.failed else "low",
                    metadata={"cron_job_id": job_id},
                )
            except Exception:
                logger.warning("Gate notice for cron job %s failed", job_id, exc_info=True)

    async def _send_health_notice(
        self, job_id: str, log_id: int, status: str, *,
        error: str | None = None, session_id: str | None = None,
    ) -> None:
        """Tell the user when an agent job starts to fail, and when it works again.

        The job's previous run decides: the latest run with a result that
        started before this one (``get_previous_cron_status``). An error after
        a success, or as the job's first recorded run, sends "Cron job <id>
        failed" (high); more errors send nothing. The first success after an error sends
        "Cron job <id> works again" (low). The notice goes through the
        notification service, so silences and channels apply, and it names the
        run's session. A notice that fails is logged and does not change the run.

        Agent jobs only: a workflow run and a source runner send their own.
        """
        service = self.notification_service
        if service is None:
            return
        try:
            previous = await self.db.get_previous_cron_status(log_id)
            if status == "error" and previous != "error":
                title = f"Cron job {job_id} failed"
                body, priority = _failure_notice_body(error), "high"
            elif status == "success" and previous == "error":
                title, body, priority = f"Cron job {job_id} works again", "", "low"
            else:
                return
            await service.send_notification(
                session_id=session_id or "system", title=title, body=body,
                priority=priority,
                metadata={"cron_job_id": job_id, "cron_log_id": log_id},
            )
        except Exception:
            logger.warning("Health notice for cron job %s failed", job_id, exc_info=True)

    async def _start_workflow_run(
        self, job: CronJob, log_id: int, attribution: Attribution | None = None,
        *, gate_notes: list[str] | None = None,
        on_start: Callable[[], None] | None = None,
    ) -> None:
        """Start the workflow run a job declares instead of a prompt.

        Fire-and-forget: the cron log records only the launch. The run
        owns its ``workflow:<run-id>`` session and sends its own budget /
        completion / failure notifications — no cron session is created
        and the job does not wait for the run to finish.

        ``attribution`` is the run log's (see :meth:`_run_job_wrapper`).
        The cron service starts the run, so its actor is the system actor;
        its cause is the cause of the cron run, and the run's turns run for
        it. ``gate_notes`` is the text of the job's gates for the run
        (:attr:`nerve.cron.gates.GateDecision.notes`), added to the prompt.
        ``on_start`` is called once the run is started, and not for a launch
        that is refused or that ``lock`` skips.
        """
        from nerve.workflows import get_workflow_run_service

        cause_id = (attribution or self._own_attribution()).caused_by_actor_id

        service = get_workflow_run_service()
        if service is None:
            logger.warning(
                "Cron job %s declares a workflow run but workflow runs "
                "are disabled", job.id,
            )
            await self.db.log_cron_finish(
                log_id, "error", error="workflow runs disabled",
            )
            return

        if job.lock:
            # ``lock`` promises no overlapping work for this job. The
            # per-job asyncio.Lock only covers the (instant) launch, so
            # extend the guarantee to run duration: skip while a previous
            # run from this job is still pending/running. Without this, a
            # schedule shorter than the run duration stacks full-budget
            # runs.
            active = await service.db.get_active_workflow_runs()
            mine = [
                r for r in active
                if r.get("created_by") == f"cron:{job.id}"
            ]
            if mine:
                await self.db.log_cron_finish(
                    log_id, "success",
                    output=(
                        f"skipped: workflow run {mine[0]['id']} from this "
                        "job is still active (lock)"
                    ),
                )
                return

        w = job.workflow or {}
        try:
            run = await service.start_run(
                engine_kind=w["engine"],
                spec={
                    "prompt": _with_gate_notes(w["prompt"], gate_notes or []),
                    "model": w.get("model") or "",
                    "effort": w.get("effort") or "",
                    "cwd": w.get("cwd") or "",
                },
                budget_usd=w["budget_usd"],
                title=w.get("title") or job.id,
                created_by=f"cron:{job.id}",
                # A scheduled job is autonomous work: system for system. A
                # run that a person started is the system's, for that person.
                attribution=attribution_for(self.db.system_actor, cause_id),
            )
            if on_start is not None:
                on_start()
            session_id = run.get("session_id") or ("workflow:" + run["id"])
            await self.db.set_cron_log_session(log_id, session_id)
            budget = float(run.get("budget_usd") or w["budget_usd"])
            await self.db.log_cron_finish(
                log_id, "success",
                output=(
                    f"workflow run {run['id']} started (budget ${budget:.2f})"
                ),
            )
            logger.info(
                "Cron job %s started workflow run %s", job.id, run["id"],
            )
        except Exception as e:
            logger.error(
                "Cron job %s failed to start workflow run: %s",
                job.id, e, exc_info=True,
            )
            await self.db.log_cron_finish(log_id, "error", error=str(e))

    async def _run_source_wrapper(
        self, runner: SourceRunner, attribution: Attribution | None = None,
        *, origin: RunOrigin = "schedule",
    ) -> None:
        """Wrapper to run a source ingestion with cron and source logging.

        ``attribution`` and ``origin`` are as for :meth:`_run_job_wrapper`, and
        so are skipping a run that would overlap another and telling the
        schedule listeners when the run is over.
        """
        try:
            if not self._may_start(runner.job_id, origin):
                return
            with self._runs.track(runner.job_id, origin):
                await self._run_source_inner(runner, attribution)
        finally:
            self._schedule_changed()

    async def _run_source_inner(
        self, runner: SourceRunner, attribution: Attribution | None = None,
    ) -> None:
        """The body of :meth:`_run_source_wrapper`."""
        log_id = await self.db.log_cron_start(
            runner.job_id, attribution=attribution or self._own_attribution(),
        )
        logger.info("Running source: %s", runner.source.source_name)

        try:
            result = await runner.run()
            summary = f"{result.records_ingested} ingested"
            if result.records_dropped:
                summary += f", {result.records_dropped} dropped by guardrail"
            if result.error:
                summary += f", error: {result.error}"

            status = "success" if result.error is None else "error"
            await self.db.log_cron_finish(
                log_id, status, output=summary[:2000],
                records=result.records_ingested + result.records_dropped,
            )
            await self.db.log_source_run(
                source=runner.source.source_name,
                records_fetched=result.records_ingested,
                records_processed=result.records_ingested,
                error=result.error,
            )
            logger.info("Source %s done: %s", runner.source.source_name, summary)
        except Exception as e:
            logger.error("Source %s failed: %s", runner.source.source_name, e, exc_info=True)
            await self.db.log_cron_finish(log_id, "error", error=str(e))
            await self.db.log_source_run(
                source=runner.source.source_name,
                error=str(e),
            )

    async def _cleanup_expired(self) -> None:
        """Clean up expired source messages, cursors, cron logs, observations,
        and old reply routes."""
        try:
            msg_count = await self.db.cleanup_expired_messages()
            cursor_count = await self.db.cleanup_expired_consumer_cursors()
            cron_log_count = await self.db.cleanup_old_cron_logs(days=14)
            obs_count = await self.db.cleanup_expired_channel_observations()
            route_count = await self.db.cleanup_old_reply_routes()
            if msg_count or cursor_count or cron_log_count or obs_count or route_count:
                logger.info(
                    "Cleanup: %d expired messages, %d expired consumer cursors, "
                    "%d cron logs older than 14 days, %d expired channel "
                    "observations, %d reply routes older than %d days",
                    msg_count, cursor_count, cron_log_count, obs_count,
                    route_count, REPLY_ROUTE_RETENTION_DAYS,
                )
        except Exception as e:
            logger.error("Cleanup failed: %s", e, exc_info=True)

    async def _sweep_wakeups(self) -> None:
        """Fire due session wakeups recorded by the ScheduleWakeup hook.

        Each due wakeup is atomically claimed (pending -> fired) so
        overlapping sweeps can't double-fire it, then re-injected into its
        session via ``engine.run(..., source="wakeup")``. The run is
        dispatched (not awaited) so one long turn can't stall the sweep; the
        per-session lock inside ``run`` serialises it behind any live turn.
        """
        # During a drain, leave due wakeups pending: a claimed wakeup whose
        # run is refused is lost. The sweep after the restart fires them.
        if not self.engine.accepting_turns:
            return
        try:
            now_iso = datetime.now(timezone.utc).isoformat()
            due = await self.db.get_due_wakeups(now_iso)
        except Exception as e:
            logger.error("Wakeup sweep query failed: %s", e, exc_info=True)
            return

        claimed_any = False
        for wakeup in due:
            session_id = wakeup["session_id"]
            # Skip sessions mid-turn; a still-running turn may itself be
            # rescheduling. Leave the wakeup pending and retry next sweep.
            if self.engine.sessions.is_running(session_id):
                continue
            try:
                claimed = await self.db.claim_wakeup(wakeup["id"])
            except Exception as e:
                logger.error(
                    "Failed to claim wakeup %s: %s", wakeup["id"], e,
                )
                continue
            if not claimed:
                continue
            claimed_any = True
            self._dispatch_wakeup(session_id, wakeup)
        if claimed_any:
            # A claimed wakeup is no longer pending, so the next tick may move.
            self._schedule_changed()

    def _dispatch_wakeup(self, session_id: str, wakeup: dict) -> None:
        """Spawn the engine run for a claimed wakeup with error logging."""
        prompt = _resolve_wakeup_prompt(wakeup["prompt"])
        # "Run later" deferrals are scheduled dispatches — fire them through
        # the cron source so they mirror plan_service/cron-dispatched runs;
        # model-requested ScheduleWakeup rows keep the "wakeup" source.
        run_later = wakeup.get("reason") == "run-later"
        source = "cron" if run_later else "wakeup"
        logger.info(
            "Firing wakeup %s for session %s", wakeup["id"], session_id[:8],
        )
        # The actor is the instance's own: a model-scheduled wakeup, or a
        # deferral this service is delivering. Who wrote a run-later message
        # is already recorded on the row the route persisted when they
        # composed it. The turn runs in the wakeup's session, so its cause
        # is the session's cause; the wakeup row keeps who scheduled it and
        # for whom.
        task = asyncio.create_task(
            self.engine.run(
                session_id=session_id,
                user_message=prompt,
                source=source,
                internal=True,
                actor=self.db.system_actor,
                # A run-later deferral is a message the user wrote and asked
                # to be delivered now, so it belongs back at the top of the
                # sidebar. A model's own ScheduleWakeup tick is the session
                # continuing its own loop — it keeps its place in the list.
                bump_updated_at=run_later,
            )
        )

        def _done(t: asyncio.Task) -> None:
            exc = t.exception() if not t.cancelled() else None
            if isinstance(exc, SessionClosedError):
                logger.info(
                    "Wakeup %s dropped: session %s is %s",
                    wakeup["id"], session_id, exc.reason,
                )
            elif exc is not None:
                logger.error(
                    "Wakeup %s run failed for session %s: %s",
                    wakeup["id"], session_id, exc,
                )

        task.add_done_callback(_done)

    async def run_job(
        self, job_id: str, *, attribution: Attribution | None = None,
    ) -> None:
        """Run a specific job manually (the CLI and the REST trigger).

        ``attribution``: the person who asked for the run through the API, as
        actor and cause. The run's turn has the system actor as actor and
        this cause. ``None`` is the instance's own run (``nerve cron <id>``).
        """
        job = next((j for j in self._jobs if j.id == job_id), None)
        if not job:
            # Try loading fresh from both files
            self._jobs = self._load_merged_jobs()
            job = next((j for j in self._jobs if j.id == job_id), None)

        if not job:
            raise ValueError(f"Job not found: {job_id}")
        # The wrapper skips a job during a drain. A manual trigger must say so.
        if not self.engine.accepting_turns:
            raise NotAcceptingTurnsError()

        await self._run_job_wrapper(job, attribution, origin="manual")

    # -- Hosted source deliveries ------------------------------------------------

    async def on_source_delivered(self, source: str) -> None:
        """Take a hosted source's newly delivered records into the inbox now,
        then run the jobs gated on that source.

        Runs the ``source:<source>`` runner at once, after any run of it that
        is in progress (that run may have fetched before the records arrived).
        A run that takes the runner first (a scheduled fire, a manual sync)
        leaves this one nothing to do; it started after the records arrived,
        so it is waited for instead. Deliveries during the drain make it run
        once more rather than start a second drain. Then every enabled,
        scheduled job whose gates include a ``messages`` gate naming
        *source*, or naming no source, gets one run
        ``cron.delivery_debounce_seconds`` after the first delivery of a
        burst: later deliveries in that window add nothing. That run waits
        for a run of the job already in flight. It does not start when the
        job's last run started less than
        ``cron.delivery_min_interval_seconds`` ago and the job's schedule is
        forecast to run it before that interval ends
        (:meth:`_left_to_schedule`): the records then wait in the inbox for
        that scheduled run. Otherwise it goes through the gates,
        ``lock`` and the run log like any other; while it goes on, the job's
        runs are skipped or wait as :meth:`_may_start` says. The drain counts
        as a run of the source runner in the same way. Jobs without such a
        gate are left to their schedule. A source without a runner (switched
        off) runs nothing, and once :meth:`stop` has begun nothing starts.

        Never takes the reload lock: it reads the job and runner lists, which a
        reload replaces in one step.
        """
        if self._stopping or not self.scheduler.running:
            return
        if source in self._draining:
            self._drain_again.add(source)
            return
        self._draining.add(source)
        try:
            while not self._stopping:
                self._drain_again.discard(source)
                runner = next(
                    (r for r in self._source_runners if r.source.source_name == source), None,
                )
                if runner is None:
                    return
                await runner.wait_until_idle()
                await self._run_source_wrapper(runner, origin="delivery")
                # The wrapper awaits before the run starts, so another run can
                # take the runner in between; this run then returns at once,
                # and the records are in only when that other run ends.
                await runner.wait_until_idle()
                if source not in self._drain_again:
                    break
        finally:
            self._draining.discard(source)
        self._schedule_delivery_runs(source)

    def _delivery_debounce(self) -> float:
        """``cron.delivery_debounce_seconds``, within 0 and its maximum."""
        from nerve.config import (
            DEFAULT_DELIVERY_DEBOUNCE_SECONDS,
            MAX_DELIVERY_DEBOUNCE_SECONDS,
        )

        seconds = getattr(getattr(self.config, "cron", None), "delivery_debounce_seconds", None)
        if not isinstance(seconds, int) or isinstance(seconds, bool):
            seconds = DEFAULT_DELIVERY_DEBOUNCE_SECONDS
        return float(min(max(seconds, 0), MAX_DELIVERY_DEBOUNCE_SECONDS))

    def _delivery_min_interval(self) -> float:
        """``cron.delivery_min_interval_seconds``, within 0 and its maximum."""
        from nerve.config import (
            DEFAULT_DELIVERY_MIN_INTERVAL_SECONDS,
            MAX_DELIVERY_MIN_INTERVAL_SECONDS,
        )

        seconds = getattr(
            getattr(self.config, "cron", None), "delivery_min_interval_seconds", None,
        )
        if not isinstance(seconds, int) or isinstance(seconds, bool):
            seconds = DEFAULT_DELIVERY_MIN_INTERVAL_SECONDS
        return float(min(max(seconds, 0), MAX_DELIVERY_MIN_INTERVAL_SECONDS))

    async def _left_to_schedule(self, job_id: str) -> datetime | None:
        """The scheduled run of *job_id* that takes newly delivered records,
        when a delivery is to start no run of the job; ``None`` when the
        delivery starts one.

        A delivery starts no run when the job's last run started less than
        ``cron.delivery_min_interval_seconds`` ago and the job's schedule is
        forecast to run it before that interval ends. The forecast is the one
        :meth:`next_scheduled` reports, so the records wait for a run that is
        coming, and no longer than the interval. When the job's next scheduled
        run comes later, or its gates will skip that run (a ``messages`` gate
        that names its sources, when the consumer's cursor expires first), the
        delivery runs the job.

        The run log is asked, so every run counts, however it was started, and
        a run that the gates skipped does not: it has no row. The times are
        wall clock times, so a pause of the machine counts as time passed. A
        last run in the future (the clock was set back) holds nothing up. The
        log keeps whole seconds, so the interval ends a second later here: a
        schedule that fires every interval, at a fraction of a second, still
        counts as within it.
        """
        interval = self._delivery_min_interval()
        if interval <= 0:
            return None
        started_at = await self.db.get_last_cron_start(job_id)
        if not started_at:
            return None
        started = _parse_timestamp(started_at)
        if not 0 <= (datetime.now(UTC) - started).total_seconds() < interval:
            return None
        sched_job = self.scheduler.get_job(job_id)
        if sched_job is None:
            return None
        until = started + timedelta(seconds=interval + 1)
        runs_at = (await self._forecast_job(sched_job, until)).runs_at
        return runs_at if runs_at is not None and runs_at <= until else None

    def _schedule_delivery_runs(self, source: str) -> None:
        """Give each job gated on *source* one pending delivery run."""
        from nerve.cron.gates import MessagesGate

        if self._stopping:
            return
        delay = self._delivery_debounce()
        for job in self._jobs:
            if not job.enabled or job.id in self._delivery_tasks:
                continue
            if self.scheduler.get_job(job.id) is None:
                continue
            if not any(
                isinstance(gate, MessagesGate) and (not gate.sources or source in gate.sources)
                for gate in job.gates
            ):
                continue
            task = asyncio.get_running_loop().create_task(
                self._run_after_delivery(job.id, delay), name=f"cron-delivery-{job.id}",
            )
            self._delivery_tasks[job.id] = task
            task.add_done_callback(functools.partial(self._delivery_run_done, job.id))

    async def _run_after_delivery(self, job_id: str, delay: float) -> None:
        """The pending delivery run of *job_id* (:meth:`_delivery_run`), under
        the keep-awake lease :data:`~nerve.platform.activity.LEASE_DELIVERY`
        from the delivery to the end of the run.

        The window before the run is not on the schedule, so a platform that
        parks an idle machine would otherwise be free to park it there, and
        the run would wait for whatever wakes the machine next.
        """
        from nerve.platform.activity import LEASE_DELIVERY, keep_awake

        with keep_awake(LEASE_DELIVERY):
            await self._delivery_run(job_id, delay)

    async def _delivery_run(self, job_id: str, delay: float) -> None:
        """Wait out the window, then run *job_id*, unless the records are left
        to the job's schedule (:meth:`_left_to_schedule`)."""
        if delay > 0:
            await asyncio.sleep(delay)
        while True:
            await self._runs.wait_until_idle(job_id)
            started = self._runs.started(job_id)
            scheduled = await self._left_to_schedule(job_id)
            # Reading the run log takes a moment. A run of the job that
            # started in it is waited for, and the log is read again.
            if scheduled is not None or self._runs.started(job_id) == started:
                break
        if scheduled is not None:
            logger.info(
                "Not running cron job %s for newly delivered source records: it ran "
                "within cron.delivery_min_interval_seconds, and its scheduled run at "
                "%s takes them",
                job_id, scheduled.astimezone(UTC).isoformat(timespec="seconds"),
            )
            return
        # From here on a new delivery schedules a run of its own: this one may
        # already have looked at the inbox by the time those records land.
        # It moves to the started runs in the same step, so stop() finds it in
        # one place or the other.
        task = asyncio.current_task()
        if self._delivery_tasks.get(job_id) is task:
            del self._delivery_tasks[job_id]
        self._delivery_started.add(task)
        job = next((j for j in self._jobs if j.id == job_id), None)
        if job is None or not job.enabled or self.scheduler.get_job(job_id) is None:
            return
        if self._stopping:
            return
        logger.info("Running cron job %s for newly delivered source records", job_id)
        await self._run_job_wrapper(job, origin="delivery")

    def _delivery_run_done(self, job_id: str, task: asyncio.Task) -> None:
        if self._delivery_tasks.get(job_id) is task:
            del self._delivery_tasks[job_id]
        self._delivery_started.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error("Delivery run of cron job %s failed: %r", job_id, error)

    async def rotate_session(self, job_id: str) -> dict:
        """Force-rotate a persistent cron to a fresh chat session.

        Retires the current generation chat (its history is preserved as a
        normal session) and starts a new empty chat that the next run — and
        the CronPage chat link — picks up immediately.

        Returns a dict with rotation details.
        Raises ValueError if job not found or not persistent.
        """
        job = next((j for j in self._jobs if j.id == job_id), None)
        if not job:
            self._jobs = self._load_merged_jobs()
            job = next((j for j in self._jobs if j.id == job_id), None)

        if not job:
            raise ValueError(f"Job not found: {job_id}")
        if job.session_mode != "persistent":
            raise ValueError(
                f"Job {job_id!r} is not persistent (mode={job.session_mode!r})"
            )

        session_id = await self._current_persistent_session_id(job_id)
        session = await self.db.get_session(session_id) if session_id else None

        # Calculate current age for the response
        session_age_hours: float | None = None
        if session and session.get("connected_at"):
            try:
                ts = session["connected_at"]
                if "T" not in ts:
                    ts = ts.replace(" ", "T")
                if not ts.endswith(("Z", "+00:00")):
                    ts += "+00:00"
                ca = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                session_age_hours = round(
                    (datetime.now(timezone.utc) - ca).total_seconds() / 3600, 2,
                )
            except (ValueError, TypeError):
                pass

        rotated = False
        new_session_id: str | None = None
        if session_id and session:
            await self._retire_session(job_id, session_id, "manual")
            new_session_id = await self._start_new_generation(job_id)
            rotated = True

        logger.info(
            "Manual rotation for %s: rotated=%s age=%.1fh new=%s",
            job_id, rotated,
            session_age_hours if session_age_hours is not None else -1,
            new_session_id,
        )
        return {
            "job_id": job_id,
            "rotated": rotated,
            "session_age_hours": session_age_hours,
            "old_session_id": session_id if rotated else None,
            "new_session_id": new_session_id,
        }

    async def list_jobs(self) -> list[dict]:
        """List all registered jobs (cron + sources) with their next run times.

        Each job also has its kind (``agent``, ``workflow`` or ``source``), its
        latest run and its run counts of the last 7 days.
        """
        last_runs = await self.db.get_last_cron_runs()
        stats = await self.db.get_cron_job_stats(_STATS_DAYS)

        def health(job_id: str) -> dict:
            return {
                "last_run": last_runs.get(job_id),
                "stats_7d": stats.get(job_id, {"runs": 0, "success": 0, "error": 0, "missed": 0}),
            }

        result = []
        for job in self._jobs:
            sched_job = self.scheduler.get_job(job.id)
            next_run = sched_job.next_run_time if sched_job else None
            try:
                last_session_id = await self.db.get_latest_cron_session_id(job.id)
            except Exception:
                last_session_id = None
            result.append({
                "id": job.id,
                "type": "cron",
                "kind": "workflow" if job.workflow is not None else "agent",
                "source": job.metadata.get("_source", "unknown"),
                "schedule": job.schedule,
                "description": job.description,
                "prompt_file": job.prompt_file,
                "enabled": job.enabled,
                "session_mode": job.session_mode,
                "lock": job.lock,
                "gates": [gate.describe() for gate in job.gates],
                "next_run": next_run.isoformat() if next_run else None,
                "last_session_id": last_session_id,
                **health(job.id),
            })

        # Include source runners
        for runner in self._source_runners:
            source_name = runner.source.source_name
            sched_job = self.scheduler.get_job(runner.job_id)
            next_run = sched_job.next_run_time if sched_job else None
            # Ask the resolver the scheduler itself used. Re-deriving this
            # from config.sync answered "?" for any source configured outside
            # that section — a channel source drain carries its own schedule
            # and has no sync.<channel> block to find — so the job ran on the
            # right trigger while the API reported no cadence for it.
            schedule = self._source_schedule(runner) or "?"
            result.append({
                "id": runner.job_id,
                "type": "source",
                "kind": "source",
                "schedule": schedule,
                "description": f"Source: {source_name} (ingestor)",
                "enabled": True,
                "next_run": next_run.isoformat() if next_run else None,
                "last_session_id": None,
                **health(runner.job_id),
            })

        return result

    def _job_file(self, job: CronJob) -> Path:
        """The YAML file that the job comes from: a job in ``jobs.yaml``
        replaces the ``system.yaml`` job with its id."""
        if job.metadata.get("_source") == "user":
            return Path(self.config.cron.jobs_file)
        return Path(self.config.cron.system_file)

    def _synced_from_config_repo(self, path: Path) -> bool:
        """Whether workspace sync owns ``path``: it is in the reviewed surface
        of a workspace that syncs. Sync refuses to merge while a file there has
        a local change, so a change must go through the config repository."""
        if not self.config.workspace_sync.enabled:
            return False
        return any(
            _is_within(path, reviewed)
            for reviewed in workspace_reviewed_paths(self.config.workspace)
        )

    def _in_git_workspace(self, path: Path) -> bool:
        """Whether ``path`` is in the reviewed surface of a workspace that is
        a git repository. A file there changes through the repository:
        workspace sync and ``nerve config sync`` refuse to merge while it has
        a local change."""
        from nerve.sync_service import is_git_repo

        workspace = self.config.workspace
        return is_git_repo(workspace) and any(
            _is_within(path, reviewed) for reviewed in workspace_reviewed_paths(workspace)
        )

    async def set_job_enabled(self, job_id: str, enabled: bool) -> dict:
        """Write ``enabled`` into the job's YAML file, then reload.

        Only the job's ``enabled:`` line changes
        (:func:`nerve.setup_writer.plan_cron_job_enabled`). Raises ValueError
        for an unknown job, CronToggleRefused under lockdown, for a file that
        workspace sync owns or for a file in which that one line cannot be
        changed, and the reload's ConfigError. A reload
        that fails leaves the schedule as it was, so the file gets its old
        text back before the error goes on. Returns the reload summary, as
        :meth:`reload` does.
        """
        async with self._reload_lock:
            job = next((j for j in self._jobs if j.id == job_id), None)
            if job is None:
                raise ValueError(f"Unknown cron job: {job_id}")
            if self.config.lockdown:
                raise CronToggleRefused(_TOGGLE_LOCKDOWN)
            path = self._job_file(job)
            if self._synced_from_config_repo(path):
                raise CronToggleRefused(_TOGGLE_SYNCED)
            plan = plan_cron_job_enabled(path, job_id, enabled)
            if not plan.ok:
                raise CronToggleRefused(_toggle_refusal(plan.problem, path))
            original = path.read_text(encoding="utf-8")
            plan.publish()
            try:
                summary = await self._reload_locked()
            except BaseException:
                if plan.changes_anything:
                    publish_text(path, original)
                raise
        self._schedule_changed()
        logger.info("Cron job %s %s", job_id, "enabled" if enabled else "disabled")
        return summary

    # -- What runs next --------------------------------------------------------

    def add_schedule_listener(self, callback: Callable[[], object]) -> None:
        """Call *callback* whenever what runs next may have changed.

        A plain or async callable taking no arguments. It is called after
        :meth:`start`, :meth:`reload` and :meth:`reload_sources`; whenever a
        job or source run ends, also when a gate skipped it or the scheduler
        dropped or skipped a fire; when a sweep claims a session wakeup; when
        triggers are moved past a pause; and when a source is synced by hand
        (see :meth:`notify_schedule_changed`). An async callback runs as a task
        of its own. Errors are logged, never raised.

        Not every change is announced. A session that records a wakeup
        (``ScheduleWakeup``) does so inside its turn, which has no reference to
        this service; tasks created, moved or edited from a chat turn, the
        web UI or the API change what a ``tasks`` gate forecasts without any
        call here; a turn, or a message stored in a session, changes what an
        ``agent_activity`` gate forecasts without one; a plan that is proposed
        or decided changes what a ``plans_in_review`` gate forecasts without
        one; and a message a channel
        buffers for its
        ``<channel>:observed`` drain makes that drain count (see
        :meth:`_undrained`) without one. Those count from the next
        :meth:`next_scheduled` on, so a caller that keeps the answer should
        also refresh it periodically, and when a turn ends.
        """
        self._schedule_listeners.append(callback)

    def remove_schedule_listener(self, callback: Callable[[], object]) -> None:
        """Stop calling *callback*. One that was never added is ignored."""
        with contextlib.suppress(ValueError):
            self._schedule_listeners.remove(callback)

    def _scheduled_next_run(self, job_id: str) -> datetime | None:
        """The next time the scheduler fires ``job_id``, for the time notes
        of a run of it; ``None`` for a job the scheduler does not hold. The
        notes read it again each time, because the scheduler moves the time
        on when it fires the job or skips a fire."""
        try:
            sched_job = self.scheduler.get_job(job_id)
        except Exception:  # noqa: BLE001 (a note never stops a run)
            return None
        return getattr(sched_job, "next_run_time", None) if sched_job else None

    def notify_schedule_changed(self) -> None:
        """Tell the schedule listeners that what runs next may have changed,
        after work done outside this service — a source synced by hand, say."""
        self._schedule_changed()

    def _schedule_changed(self) -> None:
        """Tell every schedule listener; a failing one never stops the rest.

        Nobody is told once the service is stopping: a run that the shutdown
        cancels still ends here, and a listener task started then would
        outlive the service.
        """
        if self._stopping:
            return
        for callback in list(self._schedule_listeners):
            try:
                result = callback()
            except Exception:
                logger.exception("Schedule listener %r failed", callback)
                continue
            if inspect.isawaitable(result):
                task = asyncio.ensure_future(result)
                self._listener_tasks.add(task)
                task.add_done_callback(self._schedule_listener_done)

    def _schedule_listener_done(self, task: asyncio.Future) -> None:
        self._listener_tasks.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error("Schedule listener failed", exc_info=error)

    async def next_scheduled(
        self, now: datetime | None = None, horizon: timedelta = _SCHEDULE_HORIZON,
    ) -> ScheduledTick | None:
        """The earliest work the instance will start on its own within *horizon*.

        The earliest of: the first run of each scheduled cron job that its
        gates forecast to happen (judged from what is known now, see
        :func:`nerve.cron.gates.forecast_gates`) — its next run, or, when that
        is forecast to skip, one of its next few runs (see
        :meth:`_forecast_job`); the next run of each source runner, except
        one whose source reads a buffer only the running instance writes
        (``Source.push_fed``: the hosted sources, the channel drains) while
        nothing delivered waits in it; the earliest pending session
        wakeup. Cleanup and the wakeup sweep are housekeeping and never
        count. ``None`` when nothing falls within *horizon* of *now*
        (default: the current time), which must be
        timezone-aware: a naive *now* raises ``ValueError``.

        The tick can lie before *now*: a session wakeup that came due but has
        not fired yet — the sweep runs every ``_WAKEUP_SWEEP_SECONDS`` and
        waits while its session is in a turn — is reported at its due time.
        """
        if now is None:
            now = datetime.now(UTC)
        elif now.utcoffset() is None:
            raise ValueError(f"next_scheduled() needs a timezone-aware now, not {now!r}")
        return self._earliest(
            await self._forecast_scheduled(now + horizon),
            await self._next_wakeup(),
            now,
            horizon,
        )

    async def schedule_report(self) -> dict:
        """The next tick and each job's forecast, for the API and the CLI.

        ``{"next": tick or None, "jobs": [{"id", "next_run", "forecast",
        "reason"}]}``, with the jobs :meth:`list_jobs` lists, in its order.
        ``forecast`` is ``"run"`` or ``"skip"`` for a job with a next run and
        ``None`` for one without (disabled, or not scheduled); ``reason`` says
        why a run is forecast to be skipped.
        """
        now = datetime.now(UTC)
        forecasts = await self._forecast_scheduled(now + _SCHEDULE_HORIZON)
        tick = self._earliest(
            forecasts, await self._next_wakeup(), now, _SCHEDULE_HORIZON,
        )
        job_ids = [job.id for job in self._jobs]
        job_ids += [runner.job_id for runner in self._source_runners]
        jobs = []
        for job_id in job_ids:
            forecast = forecasts.get(job_id)
            if forecast is None or forecast.next_run is None:
                jobs.append(
                    {"id": job_id, "next_run": None, "forecast": None, "reason": None},
                )
                continue
            jobs.append({
                "id": job_id,
                "next_run": forecast.next_run.isoformat(),
                "forecast": "run" if forecast.runs else "skip",
                "reason": None if forecast.runs else forecast.reason,
            })
        return {"next": tick.as_dict() if tick else None, "jobs": jobs}

    async def job_health(self) -> JobHealth:
        """Which scheduled jobs fail now, and since when.

        An agent job fails while its latest finished run failed; its streak
        comes from ``cron_logs`` (:meth:`Database.get_failing_cron_streaks`).
        A source runner fails while its circuit breaker counts failures:
        a source that backs off logs its skipped runs as successes that found
        nothing, so the logs cannot tell. Its streak is the breaker's, which
        lives in memory and starts again with the process. A workflow job
        counts in the total but is never judged here: its run log says only
        that the run was launched. The housekeeping jobs never count.
        """
        jobs = [job for job in self._jobs if job.enabled]
        agent_jobs = {job.id for job in jobs if job.workflow is None}
        streaks = await self.db.get_failing_cron_streaks()

        failing: list[FailingJob] = []
        for job_id, streak in streaks.items():
            if job_id not in agent_jobs:
                continue
            failing.append(FailingJob(
                job_id=job_id,
                since=_stored_time(streak["since"]),
                failures=int(streak["failures"]),
                last_run_at=_stored_time(streak["last_run"]),
            ))
        for runner in self._source_runners:
            health = runner.health
            if health.consecutive_failures < 1:
                continue
            last = health.last_error_at or datetime.now(UTC)
            failing.append(FailingJob(
                job_id=runner.job_id,
                since=health.failing_since or last,
                failures=health.consecutive_failures,
                last_run_at=last,
            ))
        return JobHealth(
            running=bool(getattr(self.scheduler, "running", False)),
            total=len(jobs) + len(self._source_runners),
            failing=tuple(failing),
        )

    async def _forecast_scheduled(self, limit: datetime) -> dict[str, _Forecast]:
        """Every cron job and source runner on the scheduler, by id, with
        what its gates forecast for its next run, looking no further than
        *limit* for a later one."""
        forecasts: dict[str, _Forecast] = {}
        for sched_job in self.scheduler.get_jobs():
            next_run = getattr(sched_job, "next_run_time", None)
            if sched_job.func == self._run_source_wrapper:
                runner = sched_job.args[0]
                push_fed = getattr(runner.source, "push_fed", False) is True
                if push_fed and not await self._undrained(runner):
                    # Only the running instance writes the source's buffer,
                    # and nothing delivered waits in it, so the scheduled run
                    # is not work the instance will start on its own.
                    forecasts[sched_job.id] = _Forecast(
                        "source", next_run, runs=False, reason=_PUSH_FED_REASON,
                    )
                else:
                    forecasts[sched_job.id] = _Forecast(
                        "source", next_run, runs=True, runs_at=next_run,
                    )
            elif sched_job.func == self._run_job_wrapper:
                forecasts[sched_job.id] = await self._forecast_job(sched_job, limit)
        return forecasts

    async def _undrained(self, runner) -> bool:
        """Whether a push-fed runner's source has delivered records waiting
        past the runner's cursor (:meth:`Source.has_undrained`), so its
        scheduled run is work and counts. A source without the check, or a
        check that fails, answers no: a forecast never fails for it."""
        check = getattr(runner.source, "has_undrained", None)
        if check is None:
            return False
        try:
            cursor = await self.db.get_sync_cursor(runner.source.source_name)
            return bool(await check(cursor))
        except Exception:  # the forecast must not fail for a buffer check
            logger.debug(
                "Forecast: the buffer check of %s failed", runner.job_id, exc_info=True,
            )
            return False

    async def _forecast_job(self, sched_job, limit: datetime) -> _Forecast:
        """What the gates of a scheduled cron job forecast for its next run.

        A gate that keeps the default forecast answers from what it sees now,
        whatever the time, so it is asked once; if it says no, no later run
        will differ. When those gates let the job through but a gate with a
        forecast of its own skips the next run, a later run may still happen —
        an age threshold reached, a cooldown over — so up to
        ``_FORECAST_MORE_FIRES`` more of the job's fire times, up to *limit*,
        are tried, asking only the gates with a forecast of their own: a
        gate's real check never runs more than once per forecast.
        """
        from nerve.cron.gates import forecast_gates, has_own_forecast

        job = sched_job.args[0]  # the job the scheduler will run, gates included
        next_run = getattr(sched_job, "next_run_time", None)
        if next_run is None or not job.gates:
            return _Forecast("cron", next_run, runs=True, runs_at=next_run)
        ctx = self._gate_context(job)
        steady = [gate for gate in job.gates if not has_own_forecast(gate)]
        timed = [gate for gate in job.gates if has_own_forecast(gate)]
        decision = await forecast_gates(steady, ctx, next_run)
        if not decision.should_run:
            return _Forecast("cron", next_run, runs=False, reason=decision.reason or None)
        decision = await forecast_gates(timed, ctx, next_run)
        if decision.should_run:
            return _Forecast("cron", next_run, runs=True, runs_at=next_run)
        at, runs_at = next_run, None
        for _ in range(_FORECAST_MORE_FIRES):
            later = sched_job.trigger.get_next_fire_time(at, at + timedelta(microseconds=1))
            if later is None or later.timestamp() <= at.timestamp() or later > limit:
                break
            at = later
            if (await forecast_gates(timed, ctx, at)).should_run:
                runs_at = at
                break
        return _Forecast(
            "cron", next_run, runs=False, reason=decision.reason or None, runs_at=runs_at,
        )

    async def _next_wakeup(self) -> ScheduledTick | None:
        """The earliest pending session wakeup, as a tick."""
        try:
            pending = await self.db.list_pending_wakeups()
        except Exception as e:  # noqa: BLE001 — the rest of the schedule stands
            logger.warning("Could not read pending wakeups for the schedule: %s", e)
            return None
        ticks = []
        for row in pending:
            try:
                at = _parse_timestamp(row["fire_at"]).astimezone(UTC)
            except (KeyError, TypeError, ValueError):
                continue
            prefix = str(row.get("session_id") or "")[:_TICK_SESSION_PREFIX]
            ticks.append(ScheduledTick(at, _tick_name(f"wakeup:{prefix}"), "wakeup"))
        return min(ticks, key=lambda tick: tick.at, default=None)

    @staticmethod
    def _earliest(
        forecasts: dict[str, _Forecast],
        wakeup: ScheduledTick | None,
        now: datetime,
        horizon: timedelta,
    ) -> ScheduledTick | None:
        """The earliest run forecast to happen, or *wakeup*, up to *horizon*."""
        limit = now + horizon
        ticks = [
            ScheduledTick(forecast.runs_at.astimezone(UTC), _tick_name(job_id), forecast.kind)
            for job_id, forecast in forecasts.items()
            if forecast.runs_at is not None and forecast.runs_at <= limit
        ]
        if wakeup is not None and wakeup.at <= limit:
            ticks.append(wakeup)
        return min(ticks, key=lambda tick: tick.at, default=None)

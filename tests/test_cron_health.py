"""Cron job health: run counts, latest runs and source record counts."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from nerve.agent.engine import TurnOutcome, TurnResult
from nerve.cron.jobs import CronJob
from nerve.cron.service import CronService
from nerve.db.migrations import v064_cron_log_records
from nerve.sources.models import IngestResult
from tests.actor_rows import ensure_system_principal

pytestmark = pytest.mark.asyncio

OK = TurnResult("done", TurnOutcome())
FAILED = TurnResult("partial", TurnOutcome("failed", "max turns (50) exhausted"))


@pytest_asyncio.fixture
async def db(db):  # noqa: F811 - the conftest database, with an identity
    await ensure_system_principal(db)
    return db


@pytest_asyncio.fixture
async def svc(db):
    config = MagicMock()
    config.timezone = "UTC"
    config.agent.cron_model = "test-model"
    engine = AsyncMock()
    engine.run_cron = AsyncMock(return_value=OK)
    return CronService(config, engine, db)


def _job(job_id: str = "digest", **kwargs) -> CronJob:
    return CronJob(id=job_id, schedule="1h", prompt="write the digest", **kwargs)


async def _run(svc: CronService, result: TurnResult | Exception, job: CronJob | None = None):
    if isinstance(result, Exception):
        svc.engine.run_cron = AsyncMock(side_effect=result)
    else:
        svc.engine.run_cron = AsyncMock(return_value=result)
    await svc._run_job_inner(job or _job())


async def _logs(db, job_id: str) -> list[dict]:
    return sorted(await db.get_cron_logs(job_id), key=lambda row: row["id"])


async def _add_log(db, job_id: str, status: str | None, *, started: str, records=None) -> int:
    result = await db._write(
        "INSERT INTO cron_logs (job_id, started_at, finished_at, status, records) "
        "VALUES (?, ?, ?, ?, ?)",
        (job_id, started, started if status else None, status, records),
    )
    return result.lastrowid


# --------------------------------------------------------------------------- #
#  Source record counts and the "no new items" filter                          #
# --------------------------------------------------------------------------- #


async def test_a_source_run_records_what_it_fetched(svc, db):
    runner = MagicMock()
    runner.job_id = "source:mail"
    runner.source.source_name = "mail"
    runner.run = AsyncMock(return_value=IngestResult(records_ingested=3, records_dropped=2))
    await svc._run_source_inner(runner)
    runner.run = AsyncMock(return_value=IngestResult(records_ingested=0, records_dropped=4))
    await svc._run_source_inner(runner)
    runner.run = AsyncMock(return_value=IngestResult(records_ingested=0))
    await svc._run_source_inner(runner)

    # A run whose records the guardrail all dropped is not an empty run.
    assert [log["records"] for log in await _logs(db, "source:mail")] == [5, 4, 0]


async def test_hide_empty_leaves_out_only_successful_runs_with_no_records(db):
    empty = await _add_log(db, "source:mail", "success", started="2030-01-01 00:00:00", records=0)
    new = await _add_log(db, "source:mail", "success", started="2030-01-01 00:05:00", records=2)
    failed = await _add_log(db, "source:mail", "error", started="2030-01-01 00:10:00", records=0)
    agent = await _add_log(db, "digest", "success", started="2030-01-01 00:15:00")
    running = await _add_log(db, "source:mail", None, started="2030-01-01 00:20:00", records=None)

    shown = await db.get_cron_logs(hide_empty=True)

    assert [row["id"] for row in shown] == [running, agent, failed, new]
    assert empty not in [row["id"] for row in shown]
    assert await db.count_cron_logs(hide_empty=True) == 4
    assert await db.count_cron_logs() == 5
    assert await db.count_empty_cron_logs() == 1
    assert await db.count_empty_cron_logs("source:mail") == 1
    assert await db.count_empty_cron_logs("digest") == 0
    assert [row["id"] for row in await db.get_cron_logs("source:mail", hide_empty=True)] == [
        running, failed, new,
    ]


async def test_the_migration_counts_the_records_of_older_source_runs(db):
    await db.db.execute("ALTER TABLE cron_logs DROP COLUMN records")
    for job_id, output in (
        ("source:mail", "0 ingested"),
        ("source:mail", "12 ingested, 1 dropped by guardrail"),
        ("source:mail", "0 ingested, 4 dropped by guardrail, error: timeout"),
        ("source:mail", "0 ingested, error: 2 dropped by guardrail"),
        ("source:mail", None),
        ("digest", "3 ingested"),
    ):
        await db.db.execute(
            "INSERT INTO cron_logs (job_id, status, output) VALUES (?, 'success', ?)",
            (job_id, output),
        )

    await v064_cron_log_records.up(db.db)
    await v064_cron_log_records.up(db.db)

    async with db.db.execute("SELECT records FROM cron_logs ORDER BY id") as cursor:
        assert [row[0] for row in await cursor.fetchall()] == [0, 13, 4, 0, None, None]


# --------------------------------------------------------------------------- #
#  Latest run and 7-day counts                                                 #
# --------------------------------------------------------------------------- #


async def test_the_counts_cover_seven_days_in_one_query(db):
    recent = "datetime('now', '-1 days')"
    for status in ("success", "success", "error", "missed", None):
        await db._write(
            f"INSERT INTO cron_logs (job_id, started_at, status) VALUES ('digest', {recent}, ?)",
            (status,),
        )
    await db._write(
        "INSERT INTO cron_logs (job_id, started_at, status) "
        "VALUES ('digest', datetime('now', '-8 days'), 'error')",
    )

    stats = await db.get_cron_job_stats(7)

    assert stats == {"digest": {"runs": 5, "success": 2, "error": 1, "missed": 1}}


async def test_the_latest_run_of_each_job(db):
    await _add_log(db, "digest", "success", started="2030-01-01 08:00:00")
    await _add_log(db, "digest", "success", started="2030-01-02 08:00:00")
    await _add_log(db, "digest", "error", started="2030-01-02 08:00:00")
    await _add_log(db, "digest", "missed", started="2030-01-01 12:00:00")
    await _add_log(db, "triage", None, started="2030-01-03 08:00:00")

    last = await db.get_last_cron_runs()

    # Two runs in the same second: the later row is the latest run.
    assert last["digest"]["status"] == "error"
    assert last["digest"]["started_at"] == "2030-01-02 08:00:00"
    assert last["triage"] == {
        "status": None, "started_at": "2030-01-03 08:00:00", "finished_at": None,
        "session_id": None,
    }


async def test_the_cleanup_keeps_the_latest_finished_run_of_each_job(db):
    async def old(job_id: str, status: str | None, days: int) -> int:
        result = await db._write(
            "INSERT INTO cron_logs (job_id, started_at, status) "
            f"VALUES (?, datetime('now', '-{days} days'), ?)",
            (job_id, status),
        )
        return result.lastrowid

    await old("monthly", "error", 60)
    kept = await old("monthly", "error", 30)
    await old("monthly", "missed", 20)
    await old("hourly", "success", 30)
    recent = await _add_log(db, "hourly", "success", started="2030-01-01 00:00:00")

    assert await db.cleanup_old_cron_logs(days=14) == 3

    async with db.db.execute("SELECT id FROM cron_logs ORDER BY id") as cursor:
        assert [row[0] for row in await cursor.fetchall()] == [kept, recent]


async def test_the_job_list_has_kind_latest_run_and_counts(svc, db, tmp_path):
    svc.config.lockdown = False
    svc.config.cron.jobs_file = tmp_path / "jobs.yaml"
    svc.config.cron.system_file = tmp_path / "system.yaml"
    svc._jobs = [
        _job("digest"),
        CronJob(id="audit", schedule="1h",
                workflow={"engine": "claude-workflow", "prompt": "audit", "budget_usd": 1}),
    ]
    await _run(svc, FAILED)

    rows = {row["id"]: row for row in await svc.list_jobs()}

    assert rows["digest"]["kind"] == "agent"
    assert rows["audit"]["kind"] == "workflow"
    assert rows["digest"]["last_run"]["status"] == "error"
    assert rows["digest"]["stats_7d"] == {"runs": 1, "success": 0, "error": 1, "missed": 0}
    assert rows["audit"]["last_run"] is None
    assert rows["audit"]["stats_7d"] == {"runs": 0, "success": 0, "error": 0, "missed": 0}


async def test_the_job_list_places_a_prompt_file_in_the_workspace(svc, tmp_path):
    workspace = tmp_path / "workspace"
    cron_dir = workspace / "config" / "cron"
    (cron_dir / "prompts").mkdir(parents=True)
    (cron_dir / "private").mkdir()
    for path in (cron_dir / "prompts" / "digest.md", cron_dir / "private" / "digest.md",
                 tmp_path / "outside.md"):
        path.write_text("write the digest")
    svc.config.workspace = workspace
    svc.config.files.patterns = ["private/"]
    prompt_files = {
        "relative": "prompts/digest.md",
        "absolute": str(cron_dir / "prompts" / "digest.md"),
        "missing": "prompts/none.md",
        "excluded": "private/digest.md",
        "outside": str(tmp_path / "outside.md"),
    }
    svc._jobs = [_job("inline")] + [
        CronJob.from_dict({"id": job_id, "schedule": "1h", "prompt_file": path}, base_dir=cron_dir)
        for job_id, path in prompt_files.items()
    ]

    rows = {row["id"]: row["prompt_workspace_path"] for row in await svc.list_jobs()}

    assert rows == {
        "inline": None,
        "relative": "config/cron/prompts/digest.md",
        "absolute": "config/cron/prompts/digest.md",
        "missing": None,
        "excluded": None,
        "outside": None,
    }


# --------------------------------------------------------------------------- #
#  Failing jobs: streaks from the logs, the breaker of the sources            #
# --------------------------------------------------------------------------- #


async def test_a_streak_is_the_failures_after_the_latest_success(db):
    await _add_log(db, "digest", "error", started="2030-01-01 00:00:00")
    await _add_log(db, "digest", "success", started="2030-01-01 01:00:00")
    await _add_log(db, "digest", "error", started="2030-01-01 02:00:00")
    await _add_log(db, "digest", "error", started="2030-01-01 03:00:00")
    await _add_log(db, "audit", "error", started="2030-01-01 00:00:00")
    await _add_log(db, "audit", "success", started="2030-01-01 01:00:00")

    streaks = await db.get_failing_cron_streaks()

    assert streaks == {
        "digest": {"failures": 2, "since": "2030-01-01 02:00:00", "last_run": "2030-01-01 03:00:00"},
    }


async def test_missed_and_running_rows_neither_count_nor_end_a_streak(db):
    await _add_log(db, "digest", "error", started="2030-01-01 02:00:00")
    await db.log_cron_missed("digest", "2030-01-01 03:00:00")
    await _add_log(db, "digest", "error", started="2030-01-01 04:00:00")
    await _add_log(db, "digest", None, started="2030-01-01 05:00:00")

    streaks = await db.get_failing_cron_streaks()

    assert streaks["digest"] == {
        "failures": 2, "since": "2030-01-01 02:00:00", "last_run": "2030-01-01 04:00:00",
    }


async def test_a_success_at_the_same_start_ends_the_streak_by_id(db):
    await _add_log(db, "digest", "error", started="2030-01-01 02:00:00")
    await _add_log(db, "digest", "success", started="2030-01-01 02:00:00")
    assert await db.get_failing_cron_streaks() == {}

    await _add_log(db, "digest", "error", started="2030-01-01 02:00:00")
    assert (await db.get_failing_cron_streaks())["digest"]["failures"] == 1


async def test_job_health_names_agent_jobs_and_sources_that_fail(svc, db):
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from nerve.sources.runner import SourceHealth

    svc._jobs = [
        _job("digest"),
        _job("review"),
        _job("paused-job", enabled=False),
        CronJob(id="audit", schedule="1h",
                workflow={"engine": "claude-workflow", "prompt": "audit", "budget_usd": 1}),
    ]
    await _add_log(db, "digest", "error", started="2030-01-01 02:00:00")
    await _add_log(db, "review", "success", started="2030-01-01 02:00:00")
    # A disabled job, a workflow job and a job no longer configured are not
    # judged from the logs.
    await _add_log(db, "paused-job", "error", started="2030-01-01 02:00:00")
    await _add_log(db, "audit", "error", started="2030-01-01 02:00:00")
    await _add_log(db, "gone", "error", started="2030-01-01 02:00:00")
    # A source in backoff logs successes that found nothing: the logs say it
    # works, the breaker says it fails.
    await _add_log(db, "source:mail", "success", started="2030-01-01 02:00:00", records=0)
    failing_source = SourceHealth()
    failing_source.record_failure("refused")
    failing_source.record_failure("refused again")
    working_source = SourceHealth()
    working_source.record_failure("refused")
    working_source.record_success()
    svc._source_runners = [
        SimpleNamespace(job_id="source:mail", health=failing_source),
        SimpleNamespace(job_id="source:chat", health=working_source),
    ]

    health = await svc.job_health()

    assert health.total == 5  # digest, review, audit, and the two sources
    assert health.running is False  # the service was never started
    by_id = {job.job_id: job for job in health.failing}
    assert set(by_id) == {"digest", "source:mail"}
    assert by_id["digest"].failures == 1
    assert by_id["digest"].since == datetime(2030, 1, 1, 2, 0, tzinfo=UTC)
    assert by_id["digest"].last_run_at == datetime(2030, 1, 1, 2, 0, tzinfo=UTC)
    mail = by_id["source:mail"]
    assert mail.failures == 2
    assert mail.since == failing_source.failing_since
    assert mail.last_run_at == failing_source.last_error_at
    assert mail.since <= mail.last_run_at


async def test_a_source_streak_starts_at_its_first_failure_and_ends_with_a_success():
    from nerve.sources.runner import SourceHealth

    health = SourceHealth()
    assert health.failing_since is None
    health.record_failure("refused")
    first = health.failing_since
    assert first == health.last_error_at
    health.record_failure("refused again")
    assert health.failing_since == first
    health.record_success()
    assert health.failing_since is None


# --------------------------------------------------------------------------- #
#  The jobs with their latest runs                                            #
# --------------------------------------------------------------------------- #


async def _in_session(db, log_id: int, session_id: str, cost: float | None = None) -> None:
    """Link a run to a session, which exists only when it has a *cost*."""
    await db.set_cron_log_session(log_id, session_id)
    if cost is not None:
        await db._write(
            "INSERT INTO sessions (id, total_cost_usd) VALUES (?, ?) "
            "ON CONFLICT (id) DO UPDATE SET total_cost_usd = excluded.total_cost_usd",
            (session_id, cost),
        )


async def test_the_finished_runs_of_each_job_are_the_newest_oldest_first(db):
    for hour in range(5):
        await _add_log(db, "digest", "success", started=f"2030-01-01 0{hour}:00:00")
    await _add_log(db, "digest", "error", started="2030-01-01 04:00:00")
    await _add_log(db, "digest", "stopped", started="2030-01-01 05:00:00")
    # A missed run, a run that goes on, a run without an end and the source
    # runs that found nothing take the place of no other run.
    await db.log_cron_missed("digest", "2030-01-01 06:00:00")
    await _add_log(db, "digest", None, started="2030-01-01 07:00:00")
    await db._write(
        "INSERT INTO cron_logs (job_id, started_at, status) "
        "VALUES ('digest', '2030-01-01 08:00:00', 'success')",
    )
    await _add_log(db, "source:mail", "success", started="2030-01-01 01:00:00", records=2)
    await _add_log(db, "source:mail", "error", started="2030-01-01 02:00:00", records=0)
    for hour in range(3, 9):
        await _add_log(db, "source:mail", "success", started=f"2030-01-01 0{hour}:00:00", records=0)
    await _add_log(db, "other", "success", started="2030-01-01 01:00:00")

    runs = await db.get_finished_cron_runs(["digest", "source:mail", "never-ran"], 4)

    assert {
        job_id: [(run["status"], run["started_at"][11:13]) for run in logged]
        for job_id, logged in runs.items()
    } == {
        "digest": [("success", "03"), ("success", "04"), ("error", "04"), ("stopped", "05")],
        "source:mail": [("success", "01"), ("error", "02")],
    }
    assert runs["digest"][0] == {
        "status": "success", "started_at": "2030-01-01 03:00:00",
        "finished_at": "2030-01-01 03:00:00", "cost_usd": None,
    }


async def test_a_run_has_a_cost_only_when_its_session_exists_and_is_its_own(db):
    async def run(hour: int, status: str | None = "success") -> int:
        return await _add_log(db, "digest", status, started=f"2030-01-01 {hour:02d}:00:00")

    # The older run of this session is not among the runs that are asked for.
    await _in_session(db, await run(1), "cron:digest:shared", 5.0)
    await _in_session(db, await run(2), "cron:digest:shared", 5.0)
    await _in_session(db, await run(3), "cron:digest:own", 0.25)
    await _in_session(db, await run(4), "cron:digest:deleted")
    await run(5)  # failed before it had a session
    # A run that goes on in the same session spends too.
    await _in_session(db, await run(6), "cron:digest:goes-on", 1.0)
    await _in_session(db, await run(7, None), "cron:digest:goes-on", 1.0)

    runs = await db.get_finished_cron_runs(["digest"], 5)

    assert [run["cost_usd"] for run in runs["digest"]] == [None, 0.25, None, None, None]


async def test_scheduled_jobs_have_their_next_time_and_their_runs(svc, db):
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from nerve.cron.service import FinishedRun, ScheduledJob

    svc._jobs = [
        _job("digest"),
        _job("review", session_mode="persistent"),
        _job("paused-job", enabled=False),
        CronJob(id="audit", schedule="1h",
                workflow={"engine": "claude-workflow", "prompt": "audit", "budget_usd": 1}),
    ]
    svc._source_runners = [SimpleNamespace(job_id="source:mail")]
    due = datetime(2030, 1, 2, tzinfo=UTC)
    svc.scheduler = MagicMock()
    svc.scheduler.get_job = lambda job_id: (
        None if job_id == "review" else SimpleNamespace(next_run_time=due)
    )
    for job_id in ("digest", "review", "paused-job", "audit", "source:mail"):
        log_id = await _add_log(db, job_id, "success", started="2030-01-01 02:00:00")
        if job_id != "source:mail":
            await _in_session(db, log_id, f"cron:{job_id}:run", 0.5)

    jobs = await svc.scheduled_jobs(14)

    ran = datetime(2030, 1, 1, 2, tzinfo=UTC)
    assert set(jobs) == {
        ScheduledJob("digest", due, (FinishedRun(ran, ran, "success", 0.5),)),
        # The only run so far in the session that its next runs go on in.
        ScheduledJob("review", None, (FinishedRun(ran, ran, "success", None),)),
        ScheduledJob("audit", due, None),
        ScheduledJob("source:mail", due, (FinishedRun(ran, ran, "success", None),)),
    }


async def test_a_job_id_that_is_configured_twice_is_one_scheduled_job(svc, db):
    from types import SimpleNamespace

    svc._jobs = [
        _job("digest", session_mode="persistent"),
        _job("digest"),
        _job("digest", enabled=False),
    ]
    svc._source_runners = [SimpleNamespace(job_id="source:mail")] * 2
    for hour in range(3):
        log_id = await _add_log(db, "digest", "success", started=f"2030-01-01 0{hour}:00:00")
        await _in_session(db, log_id, f"cron:digest:{hour}", 0.5)

    jobs = await svc.scheduled_jobs(2)

    assert [job.job_id for job in jobs] == ["digest", "source:mail"]
    # The last enabled entry is the one that the scheduler runs.
    assert [run.cost_usd for run in jobs[0].runs] == [0.5, 0.5]

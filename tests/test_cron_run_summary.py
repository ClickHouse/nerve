"""The result of a cron run in one line, and what the job list and a job's
chats tell of its runs."""

from __future__ import annotations

import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio

from nerve.agent.engine import TurnOutcome, TurnResult
from nerve.cron.jobs import CronJob
from nerve.cron.service import CronService
from nerve.cron.summary import MAX_SUMMARY_CHARS, final_text, one_line
from nerve.db.migrations import v081_cron_log_summary
from tests.actor_rows import ensure_system_principal

FAILED = TurnResult("partial", TurnOutcome("failed", "max turns (50) exhausted"))


# --------------------------------------------------------------------------- #
#  The first sentence of a text                                                #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(("text", "line"), [
    ("Three reports checked: two are fine. The third needs a fix.", "Three reports checked: two are fine"),
    ("Nothing to do.", "Nothing to do"),
    ("Is the report late? It is.", "Is the report late?"),
    ("Done!\n\nMore text.", "Done!"),
    ("No full stop at the end", "No full stop at the end"),
    # A line break ends the sentence as well.
    ("The list follows:\n- one\n- two", "The list follows"),
    # No end inside a number, a version or an abbreviation.
    ("Release 2.5 is out, e.g. on the mirror. Next line.", "Release 2.5 is out, e.g. on the mirror"),
    ("Moved approx. 30 items to the archive. Done.", "Moved approx. 30 items to the archive"),
    ("Closed three issues (e.g. #12 and #15). Two stay open.", "Closed three issues (e.g. #12 and #15)"),
    ("Compared a vs. B in the report. Done.", "Compared a vs. B in the report"),
    # "divs." is no abbreviation, though it ends as "vs." does.
    ("Removed two divs. The page is lighter.", "Removed two divs"),
    # A sentence starts with a capital letter: a text that is cut too late
    # reads better than one that is cut in the middle.
    ("Checked 3 files. 2 need work. The rest is fine.", "Checked 3 files. 2 need work"),
    ("Done. `make test` passes now.", "Done"),
    ("Wait... Then go.", "Wait..."),
    ("Готово. Всё проверено.", "Готово"),
    ("完了しました。次へ。", "完了しました"),
])
def test_one_line_is_the_first_sentence(text, line):
    assert one_line(text) == line


@pytest.mark.parametrize(("text", "line"), [
    ("- **Sent** the digest to `#news`. Then slept.", "Sent the digest to #news"),
    ("1. Read [the report](https://example.com/r) first", "Read the report first"),
    ("> ~~Old~~ __new__ result", "Old new result"),
    ("**`nested` marks** stay as words.", "nested marks stay as words"),
    # The marks in code are no emphasis, and a full stop in code ends no sentence.
    ("Changed `__init__.py` and `a. B`. Then ran the tests.", "Changed __init__.py and a. B"),
    ("  spaces   and\ttabs   collapse  ", "spaces and tabs collapse"),
])
def test_one_line_is_plain_words(text, line):
    assert one_line(text) == line


def test_a_heading_is_passed_over_when_text_follows_it():
    assert one_line("## Summary\n\nTwo items moved. One stayed.") == "Two items moved"
    assert one_line("# Only a title") == "Only a title"
    assert one_line("---\n\n***\nAfter the rules.") == "After the rules"


@pytest.mark.parametrize(("text", "line"), [
    ("**Summary**\n\nTwo items moved. One stayed.", "Two items moved"),
    ("**Summary:**\nTwo items moved.", "Two items moved"),
    ("__Result__:\nAll sent.", "All sent"),
    ("**Only a bold title**", "Only a bold title"),
    # A sentence that is set in bold is the answer, not a title.
    ("**All 12 checks passed.**\n\nThe details follow.", "All 12 checks passed"),
    # Two bold spans with words between them are a sentence.
    ("**Sent** the digest **today**\nMore.", "Sent the digest today"),
    # No sentence under the title: the title is all the words there are.
    ("**All 14 checks passed**\n\n| check | result |\n|---|---|", "All 14 checks passed"),
    ("## Report\n```\ncode\n```", "Report"),
])
def test_a_line_that_is_one_bold_span_is_a_title(text, line):
    assert one_line(text) == line


@pytest.mark.parametrize("text", [
    "!" * 200_000, "[" * 200_000, "__a" * 70_000, "a." * 100_000, "word. " * 50_000,
])
def test_a_long_line_is_read_only_at_its_start(text):
    started = time.perf_counter()

    line = one_line(text)

    assert len(line) <= MAX_SUMMARY_CHARS
    # Each pattern reads a bounded part of the line. Without the bound, the
    # time grows with the square of the line's length.
    assert time.perf_counter() - started < 2


@pytest.mark.parametrize("text", [
    "", "   \n\n", "```\ncode\n```", "~~~\ncode\n~~~", "| a | b |\n|---|---|\n| 1 | 2 |",
    "---\n```\ncode\n```",
])
def test_a_text_that_starts_with_no_sentence_has_no_line(text):
    assert one_line(text) == ""


def test_a_long_sentence_is_cut_at_a_word():
    line = one_line("word " * 100)

    assert len(line) <= MAX_SUMMARY_CHARS
    assert line.endswith("word…")
    assert one_line("x" * 500) == "x" * (MAX_SUMMARY_CHARS - 1) + "…"


def test_the_final_text_is_what_follows_the_last_tool_call():
    blocks = [
        {"type": "text", "content": "Looking at the reports."},
        {"type": "tool_call", "tool": "Bash", "input": {"command": "ls"}},
        {"type": "thinking", "content": "two are fine"},
        {"type": "text", "content": "Two reports "},
        {"type": "text", "content": "are fine."},
    ]

    assert final_text(blocks) == "Two reports are fine."
    assert final_text(json.dumps(blocks)) == "Two reports are fine."
    # A message that ends with a tool call has no answer.
    assert final_text(blocks[:2]) == ""


@pytest.mark.parametrize("blocks", [None, "", "not json", "{}", 7, [None, "text", {"type": "text"}]])
def test_blocks_of_another_shape_give_no_text(blocks):
    assert final_text(blocks) == ""


# --------------------------------------------------------------------------- #
#  A run stores its result                                                     #
# --------------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def db(db):  # noqa: F811 - the conftest database, with an identity
    await ensure_system_principal(db)
    return db


@pytest_asyncio.fixture
async def svc(db):
    config = MagicMock()
    config.timezone = "UTC"
    config.agent.cron_model = "test-model"
    config.agent.resolved_cron_backend = "claude"
    return CronService(config, AsyncMock(), db)


def _job(job_id: str = "digest", **kwargs) -> CronJob:
    return CronJob(id=job_id, schedule="1h", prompt="write the digest", **kwargs)


async def _run(svc: CronService, db, result: TurnResult, blocks: list | None = None, job: CronJob | None = None):
    """Run the job once. The engine stands in for a turn: it stores the
    answer with ``blocks`` as the last message of the run's session."""
    job = job or _job()

    async def turn(**kwargs):
        session_id = kwargs.get("session_id") or f"cron:{kwargs['job_id']}:{kwargs['run_id']}"
        if blocks is not None:
            if await db.get_session(session_id) is None:
                await db.create_session(session_id, source="cron", actor=db.system_actor)
            await db.add_message(
                session_id, "assistant", result.text, blocks=blocks, actor=db.system_actor,
            )
        return result

    async def session(session_id: str, **_kwargs):
        if await db.get_session(session_id) is None:
            await db.create_session(session_id, source="cron", actor=db.system_actor)

    svc.engine.run_cron = AsyncMock(side_effect=turn)
    svc.engine.run_persistent_cron = AsyncMock(side_effect=turn)
    # A persistent job makes the chat of a generation before its first run.
    svc.engine.sessions.get_or_create = AsyncMock(side_effect=session)
    await svc._run_job_inner(job)


async def _last(db, job_id: str = "digest") -> dict:
    return (await db.get_cron_logs(job_id, limit=1))[0]


@pytest.mark.asyncio
async def test_a_run_stores_the_first_sentence_of_its_answer(svc, db):
    text = "Reading the reports.Two reports are fine. The third is late."
    await _run(svc, db, TurnResult(text, TurnOutcome()), blocks=[
        {"type": "text", "content": "Reading the reports."},
        {"type": "tool_call", "tool": "Bash", "tool_use_id": "t1", "input": {"command": "ls"}, "result": "a b c"},
        {"type": "text", "content": "Two reports are fine. The third is late."},
    ])

    row = await _last(db)

    # Not "Reading the reports": that is a note before the tool call.
    assert row["summary"] == "Two reports are fine"
    assert row["output"] == text


@pytest.mark.asyncio
async def test_a_run_without_a_stored_message_takes_the_sentence_from_its_text(svc, db):
    await _run(svc, db, TurnResult("All quiet. Nothing sent.", TurnOutcome()))

    assert (await _last(db))["summary"] == "All quiet"


@pytest.mark.asyncio
async def test_a_run_that_ends_with_a_tool_call_or_a_table_has_no_summary(svc, db):
    await _run(svc, db, TurnResult("Sending.", TurnOutcome()), blocks=[
        {"type": "text", "content": "Sending."},
        {"type": "tool_call", "tool": "notify", "tool_use_id": "t1", "input": {}},
    ])
    assert (await _last(db))["summary"] is None

    await _run(svc, db, TurnResult("| a |\n|---|", TurnOutcome()), blocks=[
        {"type": "text", "content": "| a |\n|---|"},
    ])
    assert (await _last(db))["summary"] is None


@pytest.mark.asyncio
async def test_a_failed_run_has_no_summary(svc, db):
    await _run(svc, db, FAILED, blocks=[{"type": "text", "content": "Half of an answer."}])

    row = await _last(db)

    assert (row["status"], row["summary"]) == ("error", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["last_message_id", "last_message_after"])
async def test_a_session_that_cannot_be_read_does_not_fail_the_run(svc, db, monkeypatch, method):
    monkeypatch.setattr(db, method, AsyncMock(side_effect=RuntimeError("locked")))

    await _run(svc, db, TurnResult("All quiet.", TurnOutcome()),
               blocks=[{"type": "text", "content": "All quiet."}])

    row = await _last(db)
    assert (row["status"], row["summary"]) == ("success", None)


@pytest.mark.asyncio
async def test_a_persistent_job_takes_the_answer_of_its_latest_run(svc, db):
    job = _job(session_mode="persistent", context_rotate_hours=0)
    await _run(svc, db, TurnResult("First answer.", TurnOutcome()),
               blocks=[{"type": "text", "content": "First answer."}], job=job)
    await _run(svc, db, TurnResult("Second answer.", TurnOutcome()),
               blocks=[{"type": "text", "content": "Second answer."}], job=job)

    rows = await db.get_cron_logs("digest")

    assert [row["summary"] for row in rows] == ["Second answer", "First answer"]
    assert rows[0]["session_id"] == rows[1]["session_id"]


@pytest.mark.asyncio
async def test_a_run_that_wrote_nothing_does_not_take_the_answer_of_the_run_before_it(svc, db):
    job = _job(session_mode="persistent", context_rotate_hours=0)
    await _run(svc, db, TurnResult("First answer.", TurnOutcome()),
               blocks=[{"type": "text", "content": "First answer."}], job=job)
    # The second run of the same chat only calls a tool: its message has no text.
    await _run(svc, db, TurnResult("", TurnOutcome()),
               blocks=[{"type": "tool_call", "tool": "notify", "tool_use_id": "t1", "input": {}}], job=job)

    rows = await db.get_cron_logs("digest")

    assert rows[0]["session_id"] == rows[1]["session_id"]
    assert [row["summary"] for row in rows] == [None, "First answer"]


@pytest.mark.asyncio
async def test_the_last_message_after_an_id_counts_a_message_without_content(db):
    await db.create_session("s1", source="cron", actor=db.system_actor)
    assert await db.last_message_id("s1") == 0
    assert await db.last_message_id("no such session") == 0

    first = await db.add_message("s1", "assistant", "An answer.", actor=None)
    await db.add_message("s1", "user", "Again.", actor=db.system_actor)
    assert await db.last_message_id("s1") == first + 1
    # Nothing of the assistant after the user's message.
    assert await db.last_message_after("s1", "assistant", first) is None

    empty = await db.add_message("s1", "assistant", "", actor=None)
    assert (await db.last_message_after("s1", "assistant", first))["id"] == empty
    # last_message_of_role skips a message with no content.
    assert (await db.last_message_of_role("s1", "assistant"))["id"] == first


@pytest.mark.asyncio
async def test_the_migration_adds_the_column_once(db):
    await db.db.execute("ALTER TABLE cron_logs DROP COLUMN summary")

    await v081_cron_log_summary.up(db.db)
    await v081_cron_log_summary.up(db.db)

    async with db.db.execute("PRAGMA table_info(cron_logs)") as cursor:
        assert [row[1] for row in await cursor.fetchall()].count("summary") == 1


# --------------------------------------------------------------------------- #
#  The job list: the latest run with a result                                  #
# --------------------------------------------------------------------------- #


async def _add(db, job_id: str, status: str | None, started: str, *, session: str | None = None,
               summary: str | None = None, error: str | None = None) -> int:
    result = await db._write(
        "INSERT INTO cron_logs (job_id, started_at, finished_at, status, session_id, summary, error) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (job_id, started, f"{started[:17]}59" if status else None, status, session, summary, error),
    )
    return result.lastrowid


async def _session(db, session_id: str, cost: float | None = None) -> None:
    await db.create_session(session_id, source="cron", actor=db.system_actor)
    if cost is not None:
        await db.update_session_fields(session_id, {"total_cost_usd": cost})


@pytest.mark.asyncio
async def test_the_latest_finished_run_is_the_one_before_a_run_that_goes_on(db):
    await _session(db, "cron:digest:a")
    await _session(db, "cron:digest:b")
    await _add(db, "digest", "success", "2030-01-01 08:00:00", session="cron:digest:a", summary="Two sent")
    await _add(db, "digest", "missed", "2030-01-01 09:00:00")
    await _add(db, "digest", None, "2030-01-01 10:00:00", session="cron:digest:b")
    await _add(db, "audit", "success", "2030-01-01 08:00:00", summary="Old")
    await _add(db, "audit", "error", "2030-01-01 08:00:00", error="turn failed: boom")
    await _add(db, "fresh", None, "2030-01-01 08:00:00")

    finished = await db.get_last_finished_cron_runs()

    assert finished["digest"] == {
        "status": "success", "started_at": "2030-01-01 08:00:00",
        "finished_at": "2030-01-01 08:00:59", "summary": "Two sent", "error": None,
        "session_id": "cron:digest:a",
    }
    # Two runs in the same second: the later row is the latest.
    assert (finished["audit"]["status"], finished["audit"]["error"]) == ("error", "turn failed: boom")
    assert "fresh" not in finished
    assert (await db.get_last_cron_runs())["digest"]["session_id"] == "cron:digest:b"


@pytest.mark.asyncio
async def test_a_run_whose_chat_was_deleted_names_no_chat(db):
    await _session(db, "cron:digest:b")
    await _add(db, "digest", "success", "2030-01-01 08:00:00", session="cron:digest:gone", summary="Two sent")
    await _add(db, "digest", None, "2030-01-01 10:00:00", session="cron:digest:b")

    finished = await db.get_last_finished_cron_runs()
    last = await db.get_last_cron_runs()

    # The run is told, its chat is not: a link to it would open nothing.
    assert (finished["digest"]["summary"], finished["digest"]["session_id"]) == ("Two sent", None)
    assert last["digest"]["session_id"] == "cron:digest:b"


@pytest.mark.asyncio
async def test_the_runs_in_progress_are_counted_and_the_latest_of_them_is_named(db):
    first = await _add(db, "digest", None, "2030-01-01 10:00:00", session="cron:digest:a")
    # A run that started later and has ended: the latest run of the job.
    await _add(db, "digest", "success", "2030-01-01 10:05:00", session="cron:digest:b")
    one = await _add(db, "audit", None, "2030-01-01 09:00:00", session="cron:audit:a")
    two = await _add(db, "audit", None, "2030-01-01 09:30:00", session="cron:audit:b")
    await _add(db, "quiet", "success", "2030-01-01 09:00:00")
    # A row without a result that no run in progress owns: a process that
    # stopped during the run left it behind.
    left = await _add(db, "crashed", None, "2030-01-01 11:00:00", session="cron:crashed:a")
    closed = await _add(db, "late", "success", "2030-01-01 11:00:00")

    running = await db.get_running_cron_runs({first, one, two, closed})

    assert (await db.get_last_cron_runs())["digest"]["status"] == "success"
    assert running == {
        "digest": {"runs": 1, "started_at": "2030-01-01 10:00:00", "session_id": "cron:digest:a"},
        "audit": {"runs": 2, "started_at": "2030-01-01 09:30:00", "session_id": "cron:audit:b"},
    }
    assert left not in {first, one, two}
    assert await db.get_running_cron_runs(set()) == {}


@pytest.mark.asyncio
async def test_the_job_list_tells_the_last_result_and_the_streak(svc, db, tmp_path):
    svc.config.lockdown = False
    svc.config.cron.jobs_file = tmp_path / "jobs.yaml"
    svc.config.cron.system_file = tmp_path / "system.yaml"
    svc._jobs = [_job("digest"), _job("audit"), _job("fresh")]
    await _session(db, "cron:digest:a")
    await _session(db, "cron:digest:b")
    await _add(db, "digest", "success", "2030-01-01 08:00:00", session="cron:digest:a", summary="Two sent")
    going = await _add(db, "digest", None, "2030-01-01 10:00:00", session="cron:digest:b")
    await _add(db, "audit", "success", "2030-01-01 07:00:00")
    await _add(db, "audit", "error", "2030-01-01 08:00:00", error="turn failed: boom")
    await _add(db, "audit", "error", "2030-01-01 09:00:00", error="turn failed: boom")

    # Without a run in progress, the open row is one that was left behind.
    assert {row["id"]: row["running"] for row in await svc.list_jobs()}["digest"] is None

    with svc._runs.track("digest", "schedule") as run:
        run.logged(going)
        rows = {row["id"]: row for row in await svc.list_jobs()}
        assert svc.runs_in_progress() == {going}
    assert svc.runs_in_progress() == set()

    assert rows["digest"]["last_run"]["status"] is None
    assert rows["digest"]["last_run"]["session_id"] == "cron:digest:b"
    assert rows["digest"]["running"] == {
        "runs": 1, "started_at": "2030-01-01 10:00:00", "session_id": "cron:digest:b",
    }
    assert (rows["audit"]["running"], rows["fresh"]["running"]) == (None, None)
    assert rows["digest"]["last_finished"]["summary"] == "Two sent"
    assert rows["digest"]["failures"] == 0
    assert rows["audit"]["last_finished"]["error"] == "turn failed: boom"
    assert rows["audit"]["failures"] == 2
    assert (rows["fresh"]["last_finished"], rows["fresh"]["failures"]) == (None, 0)


# --------------------------------------------------------------------------- #
#  The chats of a job                                                          #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_job_with_a_session_per_run_has_one_run_in_each_chat(db):
    await _session(db, "cron:digest:a", cost=0.25)
    await _session(db, "cron:digest:b", cost=1.5)
    await _add(db, "digest", "success", "2030-01-01 08:00:00", session="cron:digest:a", summary="Two sent")
    await _add(db, "digest", "error", "2030-01-01 09:00:00", session="cron:digest:b", error="turn failed: boom")
    await _add(db, "digest", "missed", "2030-01-01 10:00:00")
    await _add(db, "other", "success", "2030-01-01 11:00:00", session="cron:digest:a")

    chats = await db.get_cron_chats("digest")

    assert [(c["session_id"], c["status"], c["runs"], c["cost_usd"]) for c in chats] == [
        ("cron:digest:b", "error", 1, 1.5),
        ("cron:digest:a", "success", 1, 0.25),
    ]
    assert (chats[0]["error"], chats[1]["summary"]) == ("turn failed: boom", "Two sent")
    assert chats[1]["first_started_at"] == chats[1]["started_at"] == "2030-01-01 08:00:00"


@pytest.mark.asyncio
async def test_a_persistent_job_has_all_the_runs_of_a_generation_in_one_chat(db):
    await _session(db, "cron:digest:old", cost=3.0)
    await _session(db, "cron:digest:new", cost=0.5)
    for hour in (6, 7, 8):
        await _add(db, "digest", "success", f"2030-01-01 0{hour}:00:00", session="cron:digest:old",
                   summary=f"Run at {hour}")
    await _add(db, "digest", "success", "2030-01-02 06:00:00", session="cron:digest:new", summary="Fresh")
    going = await _add(db, "digest", None, "2030-01-02 07:00:00", session="cron:digest:new")

    chats = await db.get_cron_chats("digest")

    assert [(c["session_id"], c["runs"]) for c in chats] == [("cron:digest:new", 2), ("cron:digest:old", 3)]
    # The row of a chat is its latest run.
    assert (chats[0]["id"], chats[0]["status"], chats[0]["finished_at"]) == (going, None, None)
    assert chats[0]["first_started_at"] == "2030-01-02 06:00:00"
    assert (chats[1]["summary"], chats[1]["first_started_at"]) == ("Run at 8", "2030-01-01 06:00:00")


@pytest.mark.asyncio
async def test_a_chat_that_was_deleted_is_not_listed_and_the_limit_keeps_the_newest(db):
    for name in "abcd":
        await _session(db, f"cron:digest:{name}")
    for hour, name in enumerate("abcd"):
        await _add(db, "digest", "success", f"2030-01-01 0{hour}:00:00", session=f"cron:digest:{name}")
    await _add(db, "digest", "success", "2030-01-01 09:00:00", session="cron:digest:gone")

    assert [c["session_id"] for c in await db.get_cron_chats("digest", limit=2)] == [
        "cron:digest:d", "cron:digest:c",
    ]
    assert await db.get_cron_chats("nobody") == []


@pytest.mark.asyncio
async def test_the_chats_route_names_the_job_and_bounds_the_limit(db, monkeypatch):
    from fastapi import FastAPI

    from nerve.gateway.auth import require_auth
    from nerve.gateway.routes import cron as cron_routes

    await _session(db, "cron:digest:a")
    await _add(db, "digest", "success", "2030-01-01 06:00:00", session="cron:digest:a")
    chats = AsyncMock(side_effect=db.get_cron_chats)
    monkeypatch.setattr(db, "get_cron_chats", chats)
    monkeypatch.setattr(cron_routes, "get_deps", lambda: SimpleNamespace(db=db))
    app = FastAPI()
    app.include_router(cron_routes.router)
    app.dependency_overrides[require_auth] = lambda: MagicMock()

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        body = (await client.get("/api/cron/jobs/digest/chats")).json()
        await client.get("/api/cron/jobs/digest/chats?limit=5000")
        await client.get("/api/cron/jobs/digest/chats?limit=0")

    assert body["job_id"] == "digest"
    assert [(c["session_id"], c["runs"], c["going"], c["interrupted"]) for c in body["chats"]] == [
        ("cron:digest:a", 1, False, False),
    ]
    assert [call.kwargs["limit"] for call in chats.call_args_list] == [5, 50, 1]
    assert chats.call_args.args == ("digest",)



def test_the_routes_say_of_a_run_without_a_result_what_the_service_knows(monkeypatch, svc):
    import nerve.gateway.server as server
    from nerve.gateway.routes import cron as cron_routes

    def marked(before=frozenset()):
        runs = [
            {"id": 12, "status": None, "started_at": "2030-01-01 10:00:00"},
            {"id": 13, "status": None, "started_at": "2000-01-01 10:00:00"},
            {"id": 14, "status": None, "started_at": "2999-01-01 10:00:00"},
            {"id": 15, "status": "success", "started_at": "2000-01-01 10:00:00"},
        ]
        return [(run["going"], run["interrupted"]) for run in cron_routes._mark_runs(runs, before)]

    # No cron service: nothing is in progress, and nothing is known of a row without a result.
    monkeypatch.setattr(server, "_cron_service", None)
    assert marked() == [(False, False)] * 4

    monkeypatch.setattr(server, "_cron_service", svc)
    with svc._runs.track("digest", "schedule") as run:
        run.logged(12)
        run.logged(15)
        # 12 goes on. 13 was opened before this service started: a process
        # that stopped left it behind. 14 was opened after and is no run of
        # this service: another process can be running it. 15 has its result
        # already, though its run has not left the wrapper.
        assert marked() == [(True, False), (False, True), (False, False), (False, False)]
    # The run ended while the rows were read: they have no result yet, the
    # service has no run. What was in progress before the read still counts.
    assert marked(before=frozenset({12})) == [(True, False), (False, True), (False, False), (False, False)]
    assert marked() == [(False, False), (False, True), (False, False), (False, False)]


def test_a_row_from_before_the_service_started_was_left_behind(svc):
    assert svc.left_behind("2000-01-01 00:00:00") is True
    assert svc.left_behind("2999-01-01 00:00:00") is False
    assert svc.left_behind(None) is False


# --------------------------------------------------------------------------- #
#  A run tells the web clients when it starts and when it has ended            #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_run_is_in_progress_and_announced_from_its_log_row_to_its_end(svc, db, monkeypatch):
    from nerve.cron import service as service_module

    events: list[dict] = []

    async def broadcast(channel: str, event: dict) -> None:
        assert channel == "__global__"
        # What a list reads when it loads on the event.
        running = (await db.get_running_cron_runs(svc.runs_in_progress())).get("digest")
        events.append({
            **event, "seen_running": bool(running), "status": (await _last(db))["status"],
            "in_progress": set(svc.runs_in_progress()),
        })

    monkeypatch.setattr(service_module.broadcaster, "broadcast", broadcast)
    seen: dict = {}

    async def turn(**kwargs):
        session_id = f"cron:{kwargs['job_id']}:{kwargs['run_id']}"
        seen["in_progress"] = set(svc.runs_in_progress())
        seen["row"] = (await _last(db))["id"]
        await db.create_session(session_id, source="cron", actor=db.system_actor)
        await db.add_message(session_id, "assistant", "All sent.", actor=None)
        return TurnResult("All sent.", TurnOutcome())

    svc.engine.run_cron = AsyncMock(side_effect=turn)

    await svc._run_job_wrapper(_job(), None, origin="manual")

    assert seen["in_progress"] == {seen["row"]}
    assert svc.runs_in_progress() == set()
    row = await _last(db)
    assert [(e["type"], e["job_id"], e["running"], e["session_id"]) for e in events] == [
        ("cron_run", "digest", True, row["session_id"]), ("cron_run", "digest", False, None),
    ]
    # At the start the run is in the run log and in progress; at the end
    # its row is closed and nothing is in progress.
    assert [(e["seen_running"], e["status"]) for e in events] == [(True, None), (False, "success")]
    assert [e["in_progress"] for e in events] == [{row["id"]}, set()]


@pytest.mark.asyncio
async def test_a_run_that_does_not_start_is_not_announced(svc, db, monkeypatch):
    from nerve.cron import service as service_module

    broadcast = AsyncMock()
    monkeypatch.setattr(service_module.broadcaster, "broadcast", broadcast)
    # The engine is draining before a shutdown: no row is written.
    svc.engine.accepting_turns = False

    await svc._run_job_wrapper(_job(), None, origin="manual")

    assert await db.get_cron_logs("digest") == []
    broadcast.assert_not_called()


@pytest.mark.asyncio
async def test_an_announcement_that_fails_does_not_fail_the_run(svc, db, monkeypatch):
    from nerve.cron import service as service_module

    monkeypatch.setattr(
        service_module.broadcaster, "broadcast", AsyncMock(side_effect=RuntimeError("no socket")),
    )
    svc.engine.run_cron = AsyncMock(return_value=TurnResult("All sent.", TurnOutcome()))

    await svc._run_job_wrapper(_job(), None, origin="manual")

    assert (await _last(db))["status"] == "success"

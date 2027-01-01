"""The two rules that move a task with its pull requests, and when Nerve looks at them.

The tests use the real engine, routes, handlers and database, and a ``gh``
process that stands in for GitHub (``tests/fake_gh.py``).
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from nerve.agent.streaming import broadcaster
from nerve.agent.tools.handlers import tasks as task_handlers
from nerve.config import NerveConfig, set_config
from nerve.cron.service import CronService
from nerve.gateway import server
from nerve.gateway.live_events import TaskUpdatedEvent
from nerve.session_origin import task_origin
from nerve.sources.models import IngestResult, SourceRecord
from nerve.tasks import links, moves
from nerve.tasks.links import pull_requests as reader
from nerve.tasks.locks import task_mutation
from tests.test_task_comments import install  # noqa: F401 - fixture
from tests.test_task_links import gh, nerve, settled  # noqa: F401 - fixtures

OPENED, MERGED = "rule:pull_request_opened", "rule:pull_requests_merged"
CHAT = "chat-for-the-task"


def _at(**delta) -> str:
    """A time as GitHub writes it, for example ``_at(hours=-1)``."""
    return (datetime.now(UTC) + timedelta(**delta)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@pytest_asyncio.fixture
async def board(nerve):  # noqa: F811
    """The calls of a person and of GitHub, and the last state of a task."""
    async def merge(*numbers: int, at: str | None = None) -> None:
        for number in numbers:
            when = at or _at()
            nerve.gh.pull(f"acme/widgets#{number}", state="MERGED", mergedAt=when, closedAt=when)

    async def look(*, again: bool = True) -> None:
        """A run of the GitHub source, 15 minutes after the last one."""
        if again:
            await nerve.db._write("UPDATE pull_requests SET tried_at = '2026-01-01T00:00:00+00:00'")
        reader.source_ran("github")
        await settled()

    async def drag(task_id: str, status: str) -> None:
        async with nerve.install.client() as client:
            response = await client.patch(
                f"/api/tasks/{task_id}", headers=nerve.install.headers("alice"),
                json={"status": status},
            )
        assert response.status_code == 200, response.text

    async def status(task_id: str) -> str:
        return (await nerve.db.get_task(task_id))["status"]

    async def moved(task_id: str) -> list[str]:
        """The actors of the changes of the status that a rule made."""
        return [
            event["actor"] for event in await nerve.db.list_task_events(task_id)
            if event["actor"].startswith("rule:")
        ]

    async def task(status: str = "in_progress", *numbers: int) -> str:
        """A task in ``status``, and then a note with open pull requests."""
        task_id = await nerve.create()
        if status != "pending":
            await drag(task_id, status)
        urls = [nerve.gh.pull(f"acme/widgets#{number}") for number in numbers]
        if urls:
            await nerve.call("task_update", task_id=task_id, note=" ".join(urls))
        return task_id

    return SimpleNamespace(
        merge=merge, look=look, drag=drag, status=status, moved=moved, task=task,
        db=nerve.db, gh=nerve.gh, call=nerve.call, engine=nerve.engine, nerve=nerve,
    )


@pytest.fixture
def events(monkeypatch) -> list[dict]:
    """The ``task_updated`` events, as a client gets them."""
    sent = []

    async def record(session_id, message):
        if message["type"] == "task_updated":
            TaskUpdatedEvent.model_validate(message)
            sent.append(message)

    monkeypatch.setattr(broadcaster, "broadcast", record)
    return sent


# ── The two moves and their Undo ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_open_then_merged_then_undo(board, events):
    task_id = await board.task("in_progress", 12, 13)
    assert await board.status(task_id) == "pr_open"
    move = next(event for event in events if "move" in event)
    assert (move["event"], move["task"]["status"]) == ("updated", "pr_open")
    assert move["move"] == {"rule": "pull_request_opened", "from_status": "in_progress"}

    await board.merge(12)
    await board.look()
    assert await board.status(task_id) == "pr_open"
    events.clear()
    await board.merge(13)
    await board.look()
    assert await board.status(task_id) == "done"
    (move,) = [event for event in events if "move" in event]
    assert (move["event"], move["task"]["status"]) == ("done", "done")
    assert move["move"] == {"rule": "pull_requests_merged", "from_status": "pr_open"}
    row = await board.db.get_task(task_id)
    text = (board.nerve.install.config.workspace / row["file_path"]).read_text()
    assert row["file_path"].startswith("memory/tasks/done/")
    assert " DONE " in text.splitlines()[-1]
    assert text.endswith(" 2 pull requests are merged (acme/widgets#12, #13)")
    system = board.db.system_actor.actor_id
    assert [
        (e["actor"], e["from_status"], e["to_status"], e["actor_id"], e["caused_by_actor_id"])
        for e in (await board.db.list_task_events(task_id))[-2:]
    ] == [
        (OPENED, "in_progress", "pr_open", system, system),
        (MERGED, "pr_open", "done", system, system),
    ]

    # An Undo is a newer change of the status. The same facts do not move the
    # task again: not in the next look, not after a restart, and not with a
    # new answer of GitHub about the same pull request.
    await board.drag(task_id, "pr_open")
    await board.look()
    await reader.stop()
    await reader.start(board.db, board.engine)
    await board.look()
    await board.call(
        "task_update", task_id=await board.task("pending"),
        note="https://github.com/acme/widgets/pull/13",
    )
    assert await board.status(task_id) == "pr_open"
    assert await board.moved(task_id) == [OPENED, MERGED]

    # One more pull request is news.
    url = board.gh.pull("acme/widgets#14")
    await board.call("task_update", task_id=task_id, note=url)
    await board.merge(14)
    await board.look()
    assert await board.status(task_id) == "done"


@pytest.mark.asyncio
async def test_undo_of_the_first_move(board):
    task_id = await board.task("in_progress", 12)
    await board.drag(task_id, "in_progress")
    await board.look()
    assert await board.status(task_id) == "in_progress"
    await board.call(
        "task_update", task_id=task_id, note=board.gh.pull("acme/widgets#13", isDraft=True),
    )
    assert await board.moved(task_id) == [OPENED, OPENED]


@pytest.mark.asyncio
async def test_an_undo_stays_when_the_clock_of_github_is_ahead(board):
    task_id = await board.task("in_progress", 12)
    await board.merge(12, at=_at(hours=1))
    await board.look()
    assert await board.status(task_id) == "done"
    await board.drag(task_id, "pr_open")
    reader.wake(["https://github.com/acme/widgets/pull/12"])
    await board.look()
    assert await board.status(task_id) == "pr_open"


@pytest.mark.asyncio
async def test_a_merge_that_nerve_knew_before_the_link_is_no_news(board):
    """Also when the clock of GitHub is ahead."""
    waiting = await board.task("pr_open")
    await board.task("in_progress", 12)
    await board.merge(12, at=_at(hours=1))
    await board.look()
    await board.call(
        "task_update", task_id=waiting, note="https://github.com/acme/widgets/pull/12",
    )
    await board.look()
    assert (await board.nerve.linked(waiting))["acme/widgets#12"] == ("closes", "note")
    assert await board.status(waiting) == "pr_open"


@pytest.mark.asyncio
async def test_a_merge_that_is_older_than_the_move_to_pr_open(board, monkeypatch):
    """The first rule can act on a state that is some minutes old."""
    with monkeypatch.context() as patch:
        patch.setattr(links, "move_tasks", MagicMock(side_effect=RuntimeError("stopped")))
        task_id = await board.task("in_progress", 12)
    await board.merge(12)
    await board.look(again=False)
    assert await board.status(task_id) == "pr_open"
    await board.look()
    assert await board.status(task_id) == "done"


@pytest.mark.asyncio
async def test_a_stop_between_the_state_and_the_move(board, monkeypatch, caplog):
    task_id = await board.task("in_progress", 12)
    await board.merge(12)
    with monkeypatch.context() as patch:
        patch.setattr(links, "move_tasks", MagicMock(side_effect=RuntimeError("stopped")))
        await board.look()
    assert "Could not apply the rules" in caplog.text
    assert await board.status(task_id) == "pr_open"
    requests = len(board.gh.requests)
    await reader.stop()
    await reader.start(board.db, board.engine)
    await board.look(again=False)
    assert await board.status(task_id) == "done"
    assert len(board.gh.requests) == requests


@pytest.mark.asyncio
async def test_a_refresh_applies_the_rules_to_its_task_only(board):
    first, second = await board.task("in_progress", 12), await board.task("in_progress", 12)
    await board.merge(12)
    await board.db._write("UPDATE pull_requests SET tried_at = NULL")
    detail = await board.nerve.post(f"/api/tasks/{first}/links/refresh")
    assert detail["status"] == "done"
    assert await board.status(second) == "pr_open"


@pytest.mark.asyncio
async def test_a_task_without_a_file_moves_too(board):
    task_id = await board.task("in_progress", 12)
    board.nerve.install.task_file(task_id).unlink()
    await board.merge(12)
    await board.look()
    assert await board.status(task_id) == "done"


# ── What never moves a task ──────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "backlog", "plan_review", "deferred", "blocked"])
async def test_only_the_two_statuses_of_the_table(board, status):
    await board.db.create_task_status("blocked", "Blocked", "#888888")
    task_id = await board.task(status, 12)
    await board.merge(12)
    await board.look()
    assert await board.status(task_id) == status


@pytest.mark.asyncio
@pytest.mark.parametrize("fields", [
    {"viewerDidAuthor": False}, {"state": "CLOSED", "closedAt": _at(days=1)},
    {"state": "MERGED", "mergedAt": _at(days=1), "closedAt": _at(days=1)},
])
async def test_what_does_not_move_a_task_to_pr_open(board, fields):
    url = board.gh.pull("acme/widgets#12", **fields)
    task_id = await board.task("in_progress")
    await board.call("task_update", task_id=task_id, note=url)
    await board.look()
    assert await board.status(task_id) == "in_progress"


@pytest.mark.asyncio
async def test_a_status_in_the_same_call_wins(board):
    url = board.gh.pull("acme/widgets#12")
    task_id = await board.nerve.create()
    await board.call("task_update", task_id=task_id, status="in_progress", note=url)
    await board.look()
    assert await board.status(task_id) == "in_progress"


@pytest.mark.asyncio
@pytest.mark.parametrize("second", [
    {}, {"isDraft": True}, {"state": "CLOSED", "closedAt": _at(days=1)},
])
async def test_all_pull_requests_must_be_merged(board, second):
    task_id = await board.task("in_progress", 12, 13)
    await board.merge(12)
    board.gh.pull("acme/widgets#13", **second)
    await board.look()
    assert await board.status(task_id) == "pr_open"
    await board.call(
        "task_update", task_id=task_id, pull_requests="-https://github.com/acme/widgets/pull/13",
    )
    await board.look()
    assert await board.status(task_id) == "done"


@pytest.mark.asyncio
async def test_a_merge_from_before_the_link_or_the_status_is_no_news(board):
    before_link = await board.nerve.create(status="pr_open")
    await board.merge(12)
    await board.db._write("UPDATE tasks SET created_at = '2026-01-01T00:00:00+00:00'")
    note = "https://github.com/acme/widgets/pull/12"
    await board.call("task_update", task_id=before_link, note=note)
    assert (await board.nerve.linked(before_link))["acme/widgets#12"] == ("closes", "note")

    before_status = await board.task("pending", 13)
    await board.merge(13)
    await board.drag(before_status, "pr_open")
    await board.look()
    assert await board.status(before_link) == await board.status(before_status) == "pr_open"


@pytest.mark.asyncio
async def test_a_link_that_nobody_can_read_or_that_has_no_role_yet(board):
    unread, lost = await board.task("in_progress", 12), await board.task("in_progress", 13)
    private = "https://github.com/acme/private/pull/7"
    await board.call("task_update", task_id=unread, note=private)
    await board.merge(12, 13)
    await board.look()
    assert await board.status(lost) == "done"
    assert await board.status(unread) == "pr_open"

    await board.drag(lost, "in_progress")
    await board.call("task_update", task_id=lost, pull_requests=f"+{private}", note="One more")
    await board.db._write("UPDATE pull_requests SET state = 'open' WHERE url = ?", (private,))
    await board.look()
    assert await board.status(lost) == "in_progress"

    await board.call("task_update", task_id=unread, pull_requests=f"-{private}")
    await board.look()
    assert await board.status(unread) == "done"


@pytest.mark.asyncio
async def test_links_of_an_update_are_no_news_but_their_merge_is(board):
    working, waiting, old = [await board.task("in_progress", n) for n in (12, 13, 14)]
    await board.merge(14)
    await board.look()
    await board.db._write("UPDATE task_links SET found_by = 'old'")
    await board.drag(working, "in_progress")
    await board.drag(old, "pr_open")
    now = datetime.now(UTC).isoformat()
    await board.db._write("UPDATE task_links SET created_at = ?", (now,))
    await board.look()
    assert await board.status(working) == "in_progress"
    assert await board.status(old) == "pr_open"
    await board.merge(13)
    await board.look()
    assert await board.status(waiting) == "done"


@pytest.mark.asyncio
async def test_a_task_without_an_event_does_not_stop_the_others(board):
    """A row that the history does not know has no last change to compare with."""
    unknown, task_id = await board.task("in_progress", 12), await board.task("in_progress", 12)
    await board.db._write("DELETE FROM task_events WHERE task_id = ?", (unknown,))
    await board.merge(12)
    await board.look()
    assert await board.status(unknown) == "pr_open"
    assert await board.status(task_id) == "done"


@pytest.mark.asyncio
async def test_without_the_status_no_rule_acts(board, caplog):
    caplog.set_level("INFO")
    await board.db.delete_task_status_def("pr_open")
    task_id = await board.task("in_progress", 12)
    assert await board.status(task_id) == "in_progress"
    assert "was not moved" not in caplog.text


@pytest.mark.asyncio
async def test_the_switch_stops_the_moves_and_not_the_state(board):
    config = board.nerve.install.config
    assert config.tasks.pull_request_moves
    set_config(NerveConfig.from_dict({"tasks": {"pull_request_moves": False}}))  # as a reload
    task_id = await board.task("in_progress", 12)
    (pull,) = (await board.db.get_task(task_id))["pull_requests"]
    assert (await board.status(task_id), pull["state"]) == ("in_progress", "open")
    text = await board.call("task_update", task_id=task_id, status="pr_open")
    assert text == f"Task {task_id} updated."
    await board.merge(12)
    await board.look()
    assert await board.status(task_id) == "pr_open"

    set_config(config)
    await board.look(again=False)
    assert await board.status(task_id) == "done"


# ── What stops the move to done ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_plan_in_review_stops_the_move_to_done(board):
    task_id = await board.task("in_progress", 12)
    await board.db.create_plan("plan-1", task_id, "text")
    await board.merge(12)
    await board.look()
    assert await board.status(task_id) == "pr_open"
    await board.db.update_plan("plan-1", status="declined")
    await board.look()
    assert await board.status(task_id) == "done"


@pytest.mark.asyncio
async def test_a_plan_that_comes_during_the_move_is_not_closed_with_the_task(board, monkeypatch):
    task_id = await board.task("in_progress", 12)
    await board.merge(12)
    why_not_done, proposals = moves._why_not_done, []

    async def then_a_plan_comes(*args):
        reason = await why_not_done(*args)
        proposals.append(asyncio.create_task(
            board.call("plan_propose", task_id=task_id, content="One more step"),
        ))
        await asyncio.sleep(0.1)
        return reason

    monkeypatch.setattr(moves, "_why_not_done", then_a_plan_comes)
    await board.look()
    await proposals[0]
    assert await board.status(task_id) == "done"
    (plan,) = await board.db.get_plans_for_task(task_id)
    assert plan["status"] == "pending"


@pytest.mark.asyncio
async def test_a_new_version_of_a_plan_leaves_no_gap_for_the_move(board, monkeypatch):
    task_id = await board.task("in_progress", 12)
    await board.db.create_plan("plan-1", task_id, "text")
    await board.merge(12)
    create_plan, looks = board.db.create_plan, []

    async def then_nerve_looks(**kwargs):
        looks.append(asyncio.create_task(moves.move_tasks(board.db, board.engine)))
        await asyncio.sleep(0.1)
        await create_plan(**kwargs)

    await board.look()
    monkeypatch.setattr(board.db, "create_plan", then_nerve_looks)
    await board.call("plan_update", plan_id="plan-1", content="A better text")
    await looks[0]
    assert await board.status(task_id) == "pr_open"


@pytest.mark.asyncio
@pytest.mark.parametrize("started_by", ["work", "plan"])
async def test_a_chat_that_works_or_asks_stops_the_move_to_done(board, monkeypatch, started_by):
    task_id = await board.task()
    await board.db.create_session(
        CHAT, actor=board.db.system_actor,
        **({"origin": task_origin(task_id)} if started_by == "work" else {}),
    )
    if started_by == "plan":
        await board.db.create_plan("plan-1", task_id, "text")
        await board.db.update_plan("plan-1", status="implementing", impl_session_id=CHAT)
    board.engine.sessions.mark_running(CHAT)
    # The work of a chat does not stop the first move.
    await board.call("task_update", task_id=task_id, note=board.gh.pull("acme/widgets#12"))
    assert await board.status(task_id) == "pr_open"
    await board.merge(12)
    await board.look()
    assert await board.status(task_id) == "pr_open"

    board.engine.sessions.mark_not_running(CHAT)
    with monkeypatch.context() as patch:  # the turn ended, a shell of it still runs
        patch.setattr(board.engine, "has_live_background_tasks", lambda chat: chat == CHAT)
        await board.look()
    assert await board.status(task_id) == "pr_open"

    await board.db.create_notification("n1", CHAT, type="question", title="Which one?")
    await board.look()
    assert await board.status(task_id) == "pr_open"

    await board.db._write("UPDATE notifications SET status = 'answered'")
    await board.look()
    assert await board.status(task_id) == "done"


# ── At the same time ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_person_moves_the_task_while_nerve_reads(board):
    task_id = await board.task("in_progress", 12)
    await board.merge(12)
    async with task_mutation(task_id):  # the change of the person has begun
        await board.db._write("UPDATE pull_requests SET tried_at = NULL")
        reader.source_ran("github")
        while (await board.db.list_task_links(task_id))[0]["state"] != "merged":
            await asyncio.sleep(0.01)
        await board.db.transition_task(task_id, "in_progress", actor="web")
    await settled()
    assert await board.status(task_id) == "in_progress"


@pytest.mark.asyncio
async def test_an_answer_that_is_on_its_way_counts_before_the_move(board, monkeypatch):
    """#13 was closed before the task was made, so it was only related. It is open again."""
    closed = board.gh.pull("acme/widgets#13", state="CLOSED", closedAt=_at(hours=-1))
    task_id = await board.task("in_progress", 12)
    await board.call("task_update", task_id=task_id, note=closed)
    assert (await board.nerve.linked(task_id))["acme/widgets#13"] == ("related", "note")
    await board.merge(12)
    with monkeypatch.context() as patch:
        patch.setattr(links, "move_tasks", MagicMock(side_effect=RuntimeError("stopped")))
        await board.look()

    asked, answer, read = asyncio.Event(), asyncio.Event(), links.read_pull_requests

    async def slow(urls):
        asked.set()
        await answer.wait()
        return await read(urls)

    board.gh.pull("acme/widgets#13")
    monkeypatch.setattr(links, "read_pull_requests", slow)
    await board.db._write("UPDATE pull_requests SET tried_at = NULL")
    refresh = asyncio.create_task(reader.refresh(board.db, task_id))
    await asked.wait()
    move = asyncio.create_task(reader._move())
    await asyncio.sleep(0.1)
    answer.set()
    await asyncio.gather(refresh, move)
    assert (await board.nerve.linked(task_id))["acme/widgets#13"] == ("closes", "note")
    assert await board.status(task_id) == "pr_open"


@pytest.mark.asyncio
async def test_an_agent_corrects_a_link_while_the_move_waits(board, monkeypatch):
    """A link does not write the row of the task, so only the lock protects it."""
    task_id = await board.task("in_progress", 12)
    await board.merge(12)
    with monkeypatch.context() as patch:
        patch.setattr(links, "move_tasks", MagicMock(side_effect=RuntimeError("stopped")))
        await board.look()
    async with task_mutation(task_id):
        move = asyncio.create_task(moves.move_tasks(board.db, board.engine))
        await asyncio.sleep(0.1)
        await board.db._write("UPDATE task_links SET role = 'related'")
    await move
    assert await board.status(task_id) == "pr_open"


@pytest.mark.asyncio
async def test_a_state_is_as_old_as_the_question(board, monkeypatch):
    """So a change of the status while GitHub answers is newer than the state."""
    await board.task("in_progress", 12)
    answered, read = [], links.read_pull_requests

    async def slow(urls):
        pulls = await read(urls)
        answered.append(datetime.now(UTC).isoformat())
        return pulls

    monkeypatch.setattr(links, "read_pull_requests", slow)
    await board.look()
    async with board.db.db.execute("SELECT seen_at, tried_at FROM pull_requests") as cursor:
        seen_at, tried_at = await cursor.fetchone()
    assert seen_at < answered[0] < tried_at


@pytest.mark.asyncio
async def test_a_write_after_the_last_look_refuses_the_move(board, monkeypatch, caplog):
    task_id = await board.task("in_progress", 12)
    await board.merge(12)
    with monkeypatch.context() as patch:
        async def another_process(db, engine, task_id):
            await db.transition_task(task_id, "deferred", actor="web")

        patch.setattr(moves, "_why_not_done", another_process)
        caplog.set_level("INFO")
        await board.look()
    assert await board.status(task_id) == "deferred"
    assert f"Task {task_id} was not moved" in caplog.text


@pytest.mark.asyncio
async def test_two_looks_at_the_same_time_move_a_task_once(board, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(links, "move_tasks", MagicMock(side_effect=RuntimeError("stopped")))
        task_id = await board.task("in_progress", 12)
    await asyncio.gather(*(moves.move_tasks(board.db, board.engine) for _ in range(3)))
    assert await board.moved(task_id) == [OPENED]


@pytest.mark.asyncio
async def test_one_bad_task_does_not_stop_the_others(board, monkeypatch, caplog):
    first, second = await board.task("in_progress", 12), await board.task("in_progress", 12)
    await board.merge(12)
    done = task_handlers.task_done_handler

    async def fails_once(ctx, args):
        if args["task_id"] == min(first, second):
            raise OSError("disk full")
        return await done(ctx, args)

    monkeypatch.setattr(task_handlers, "task_done_handler", fails_once)
    await board.look()
    assert await board.status(max(first, second)) == "done"
    assert await board.status(min(first, second)) == "pr_open"
    assert "disk full" in caplog.text


@pytest.mark.asyncio
async def test_a_stop_waits_for_a_move_that_has_begun(board, monkeypatch):
    task_id = await board.task("in_progress", 12)
    await board.merge(12)
    began, move_file = asyncio.Event(), task_handlers.move_task_file
    loop = asyncio.get_running_loop()

    def slow(*args):
        loop.call_soon_threadsafe(began.set)
        asyncio.run_coroutine_threadsafe(asyncio.sleep(0.1), loop).result()
        move_file(*args)

    monkeypatch.setattr(task_handlers, "move_task_file", slow)
    await board.db._write("UPDATE pull_requests SET tried_at = NULL")
    reader.source_ran("github")
    await began.wait()
    await reader.stop()
    row = await board.db.get_task(task_id)
    assert row["status"] == "done"
    assert (board.nerve.install.config.workspace / row["file_path"]).exists()


# ── When Nerve looks, and what it reads ──────────────────────────────────


@pytest.mark.asyncio
async def test_what_a_look_reads(board, monkeypatch):
    task_id = await board.task("pending", 12, 13)
    done = await board.task("pending", 14)
    await board.call("task_done", task_id=done)
    await board.merge(13)

    async def read(*, minutes: int, source: str = "github") -> list[int]:
        then = (datetime.now(UTC) - timedelta(minutes=minutes)).isoformat()
        await board.db._write("UPDATE pull_requests SET tried_at = ?", (then,))
        before = len(board.gh.requests)
        reader.source_ran(source)
        await settled()
        return [
            number for request in board.gh.requests[before:]
            for key, number in request["body"]["variables"].items() if key.startswith("number")
        ]

    assert await read(minutes=13) == []
    assert await read(minutes=15, source="telegram") == []
    assert await read(minutes=15) == [12, 13]
    assert await read(minutes=15, source="github_repos") == [12]  # 13 is merged now
    assert await read(minutes=15, source="github_events") == [12]

    urls = " ".join(board.gh.pull(f"acme/widgets#{number}") for number in range(20, 25))
    await board.call("task_update", task_id=task_id, note=urls)
    monkeypatch.setattr(links, "MAX_READ_AGAIN", 3)
    assert await read(minutes=15) == [12, 20, 21]


@pytest.mark.asyncio
async def test_a_look_without_a_pull_request_costs_nothing(board, monkeypatch):
    processes = MagicMock(side_effect=OSError("no process here"))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", processes)
    writes, atomic = [], board.db._atomic
    await board.task("in_progress")
    monkeypatch.setattr(board.db, "_atomic", lambda: writes.append(1) or atomic())
    before = asyncio.all_tasks()
    for source in ("github", "github_repos", "github_events"):
        reader.source_ran(source)
    await settled()
    assert [processes.call_count, writes, asyncio.all_tasks()] == [0, [], before]


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", [False, True])
async def test_each_run_of_a_source_makes_the_reader_look(board, monkeypatch, fails):
    ran = []
    monkeypatch.setattr(reader, "source_ran", ran.append)
    runner = MagicMock(job_id="source:github")
    runner.source.source_name = "github"

    async def run():
        if fails:
            raise RuntimeError("GitHub is down")
        return IngestResult(records_ingested=1)

    runner.run = run
    config = board.nerve.install.config
    await CronService(config, board.engine, board.db)._run_source_inner(runner)
    assert ran == ["github"]


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/api/sources/github/sync", "/api/sources/sync-all"])
async def test_a_sync_by_hand_makes_the_reader_look(board, monkeypatch, path):
    task_id = await board.task("in_progress", 12)
    await board.merge(12)
    await board.db._write("UPDATE pull_requests SET tried_at = NULL")
    runner = MagicMock(run=AsyncMock(return_value=IngestResult(records_ingested=0)))
    runner.source.source_name = "github"
    monkeypatch.setattr(server, "_cron_service", MagicMock(_source_runners=[runner]))
    await board.nerve.post(path)
    await settled()
    assert await board.status(task_id) == "done"


# ── What an agent reads ──────────────────────────────────────────────────

WORDS = (
    "\nNerve closes the task when its pull requests are merged. "
    "If work is left after the merge, use another status."
)


@pytest.mark.asyncio
async def test_the_result_says_what_pr_open_means(board):
    task_id = await board.task("in_progress")
    url, other = board.gh.pull("acme/widgets#12"), board.gh.pull("acme/widgets#13")
    update = {"task_id": task_id, "status": " PR_open"}
    assert not (await board.call("task_update", **update)).endswith(WORDS)  # no pull request
    await board.call("task_update", task_id=task_id, pull_requests=f"-{other}")
    assert not (await board.call("task_update", **update)).endswith(WORDS)  # only a related one
    text = await board.call("task_update", **update, note=f"Opened {url}")
    assert text == (
        f"Task {task_id} updated.\nPull requests linked to the task: acme/widgets#12.{WORDS}"
    )
    assert (await board.call("task_update", **update)) == f"Task {task_id} updated.{WORDS}"
    assert WORDS not in await board.call("task_update", task_id=task_id, note=f"{url} is green")

    args = {"title": "Wait for the review", "source_url": url}
    assert (await board.call("task_create", **args, content="", status="pr_open")).endswith(WORDS)


# ── Records of the hosted GitHub source ──────────────────────────────────


@pytest.fixture
def record(board):
    async def store(number: int, state: str, *, review: str = "", told_at: str | None = None) -> None:
        await board.db.insert_source_messages([SourceRecord(
            id=f"pr:acme/widgets#{number}", source="github", record_type="github_pr_activity",
            summary="s", content="c", timestamp=told_at or _at(),
            metadata={"state": state, "review_decision": review, "number": str(number)},
        )], "github")

    return store


@pytest.mark.asyncio
async def test_records_move_a_task_without_gh(board, record):
    board.gh.fail("no login")
    task_id = await board.task()
    note = "https://github.com/acme/widgets/pull/12"
    await board.call("task_update", task_id=task_id, note=note)
    await record(12, "OPEN", review="APPROVED")
    async with board.db.db.execute("SELECT created_at FROM source_messages") as cursor:
        told = await cursor.fetchone()
    await board.look(again=False)
    assert await board.status(task_id) == "pr_open"
    (pull,) = (await board.db.get_task(task_id))["pull_requests"]
    assert (pull["state"], pull["review"], pull["error"]) == ("open", "approved", "gh_unavailable")

    await record(12, "SOMETHING_NEW")
    await board.look(again=False)
    (same,) = (await board.db.get_task(task_id))["pull_requests"]
    assert (same["review"], same["seen_at"]) == ("approved", pull["seen_at"])
    assert pull["seen_at"] == told[0]

    await record(12, "MERGED")
    await board.look(again=False)
    assert await board.status(task_id) == "done"
    await board.drag(task_id, "pr_open")
    requests = len(board.gh.requests)
    await record(12, "MERGED", review="APPROVED")  # the same news one more time
    await board.look()
    assert await board.status(task_id) == "pr_open"
    assert await board.moved(task_id) == [OPENED, MERGED]
    assert len(board.gh.requests) == requests


@pytest.mark.asyncio
async def test_a_record_from_before_the_link(board, record):
    board.gh.fail("no login")
    await record(12, "MERGED", told_at=_at(seconds=-1))
    task_id = await board.task("pr_open")
    await board.db._write("UPDATE tasks SET created_at = '2026-01-01T00:00:00+00:00'")
    await board.call(
        "task_update", task_id=task_id, note="https://github.com/acme/widgets/pull/12",
    )
    await board.look(again=False)
    (pull,) = (await board.db.get_task(task_id))["pull_requests"]
    assert pull["state"] == "merged"
    assert await board.status(task_id) == "pr_open"


@pytest.mark.asyncio
async def test_a_record_that_comes_late_does_not_open_a_pull_request_again(board, record):
    task_id = await board.task("in_progress")
    url = board.gh.pull("acme/widgets#12", state="CLOSED", closedAt=_at())
    await board.call("task_update", task_id=task_id, pull_requests=f"+{url}")
    board.gh.fail("no login")
    await record(12, "OPEN", told_at=_at(days=-1))
    await board.look()
    (pull,) = (await board.db.get_task(task_id))["pull_requests"]
    assert (pull["state"], await board.status(task_id)) == ("closed", "in_progress")
    await record(12, "OPEN", review="APPROVED", told_at=_at(minutes=1))
    await board.look()
    assert await board.status(task_id) == "pr_open"


@pytest.mark.asyncio
async def test_a_pull_request_that_github_does_not_show(board, record):
    """Only the record tells its state. A merge is final; an open one can have
    changed, and it stays so when GitHub gives no answer at all."""
    working, waiting = await board.task("in_progress"), await board.task("pr_open")
    for task_id, number in ((working, 12), (waiting, 13)):
        url = f"https://github.com/acme/widgets/pull/{number}"
        await board.call("task_update", task_id=task_id, pull_requests=f"+{url}")
    await record(12, "OPEN")
    await record(13, "MERGED", told_at=_at(seconds=1))
    await board.look()
    assert await board.status(waiting) == "done"
    board.gh.fail("no login")
    await board.look()
    (pull,) = (await board.db.get_task(working))["pull_requests"]
    assert (pull["state"], pull["error"]) == ("open", "no_access")
    assert await board.status(working) == "in_progress"


@pytest.mark.asyncio
async def test_github_is_asked_for_the_rest_of_a_newer_record(board, record):
    await record(12, "OPEN", review="APPROVED")
    task_id = await board.task("in_progress", 12)
    requests = len(board.gh.requests)
    await board.look(again=False)
    assert len(board.gh.requests) == requests  # the record is older than the read
    (pull,) = (await board.db.get_task(task_id))["pull_requests"]
    assert pull["review"] is None

    when = _at()
    await board.merge(12, at=when)
    await record(12, "MERGED", told_at=_at(minutes=4))
    await board.look(again=False)
    await board.look()
    assert len(board.gh.requests) == requests + 1
    async with board.db.db.execute("SELECT merged_at FROM pull_requests") as cursor:
        assert (await cursor.fetchone())[0] == when
    assert await board.status(task_id) == "done"

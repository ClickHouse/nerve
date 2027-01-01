"""Moves a task when the state of its pull requests makes its status out of date.

Two rules, for the pull requests that the task ends with (role ``closes``):

- :data:`OPENED`: one is open. From ``in_progress`` to ``pr_open``.
- :data:`MERGED`: all are merged. From ``pr_open`` to ``done``.

The rules look at what is stored, not at a message, so a message that is lost
or comes two times changes nothing. They act only on news: a pull request that
was linked, or merged, after the last change of the status. To put a task back
is a newer change, so the same facts never move it again, also after a restart.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from nerve.config import get_config
from nerve.db.task_links import CLOSES
from nerve.db.task_relations import wait_name
from nerve.db.task_statuses import PR_OPEN_STATUS, TERMINAL_STATUS
from nerve.tasks.locks import task_mutation
from nerve.utils.github_pulls import NO_ACCESS, pull_name

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine
    from nerve.db import Database

logger = logging.getLogger(__name__)

# The names of the rules. A status event of a rule has the actor ``rule:<name>``.
OPENED = "pull_request_opened"
MERGED = "pull_requests_merged"


async def move_tasks(db: Database, engine: AgentEngine, task_id: str | None = None) -> None:
    """Apply the rules to all tasks with pull requests, or to ``task_id``."""
    if not get_config().tasks.pull_request_moves:
        return
    if PR_OPEN_STATUS not in await db.task_status_names():
        return
    for task in await _read(db, task_id):
        if rule_for(task) is None:
            continue
        try:
            async with task_mutation(task["id"]):
                await _move(db, engine, task["id"])
        except Exception:
            logger.exception("The rules for pull requests failed for task %s", task["id"])


async def _read(db: Database, task_id: str | None) -> list[dict]:
    # A move by OPENED does not count as a change of the status: its state of
    # the pull request can be some minutes old, and the merge older than the move.
    return await db.list_tasks_for_rules(
        ("in_progress", PR_OPEN_STATUS), except_actor=f"rule:{OPENED}", task_id=task_id,
    )


def rule_for(task: dict) -> str | None:
    """The rule that moves a task of ``list_tasks_for_rules`` now, or ``None``."""
    since, links = task["since"], task["links"]
    closes = [link for link in links if link["role"] == CLOSES]
    if since is None or any(
        link["error"] == NO_ACCESS and link["state"] != "merged" for link in closes
    ):
        return None
    if task["status"] == "in_progress":
        opened = any(
            link["state"] in ("open", "draft") and link["linked_at"] > since
            and link["found_by"] != "old"  # the update that made the link is no news
            for link in closes
        )
        return OPENED if opened else None
    if any(link["role"] is None for link in links) or any(
        link["state"] != "merged" for link in closes
    ):
        return None
    # ``seen_at``, when Nerve learned of the merge, is a time of this machine.
    # So an old merge is no news also when the clock of GitHub is ahead.
    merged = any(
        min(link["merged_at"] or 0, link["seen_at"]) > max(since, link["linked_at"])
        for link in closes
    )
    return MERGED if merged else None


async def _why_not_done(db: Database, engine: AgentEngine, task_id: str) -> str | None:
    """Why :data:`MERGED` must leave the task open now, or ``None``. The next
    look at the pull requests asks again."""
    from nerve.agent.plan_service import started_chats

    task = await db.get_committed_task(task_id)
    if task["subtasks_done"] < task["subtasks_total"]:
        return "a sub-task is open"
    if task["waits_for"]:
        return f"it waits for {', '.join(map(wait_name, task['waits_for']))}"
    plans = await db.get_plans_for_task(task_id)
    if any(plan["status"] == "pending" for plan in plans):
        return "a plan waits for review"
    asking = await db.count_pending_by_session()
    for chat in await started_chats(db, task_id, plans):
        if chat in asking:
            return "a chat of the task waits for an answer"
        if engine.sessions.has_running_work(chat) or engine.has_live_background_tasks(chat):
            return "a chat works on the task"
    return None


async def _move(db: Database, engine: AgentEngine, task_id: str) -> None:
    """Move one task, with a new look at it. The caller holds its lock.

    ``expect_revision`` refuses the move when the row changed since this look.
    """
    from nerve.agent.tools.handlers.tasks import task_done_handler, task_update_handler
    from nerve.agent.tools.registry import ToolContext

    task = next(iter(await _read(db, task_id)), None)
    rule = rule_for(task) if task else None
    if rule is None:
        return
    ctx = ToolContext(
        session_id=f"rule:{rule}", workspace=engine.config.workspace, db=db, engine=engine,
        config=engine.config, actor=db.system_actor, cause=db.system_actor,
        runtime_metadata={"move": {"rule": rule, "from_status": task["status"]}},
    )
    args = {"task_id": task_id, "expect_revision": task["revision"]}
    if rule == OPENED:
        to_status = PR_OPEN_STATUS
        result = await task_update_handler(ctx, {**args, "status": to_status})
    else:
        if reason := await _why_not_done(db, engine, task_id):
            logger.info("All pull requests of task %s are merged, but %s", task_id, reason)
            return
        to_status = TERMINAL_STATUS
        urls = [link["url"] for link in task["links"] if link["role"] == CLOSES]
        result = await task_done_handler(ctx, {**args, "note": _merged_note(urls)})
    if result.is_error:
        logger.info("Task %s was not moved: %s", task_id, result.text_content)
    else:
        logger.info("Task %s moved from %s to %s (%s)", task_id, task["status"], to_status, rule)


def _merged_note(urls: list[str]) -> str:
    """``2 pull requests are merged (acme/widgets#12, #13)``, for URLs sorted by repository."""
    names, last = [], ""
    for url in urls:
        repo, number = pull_name(url).split("#")
        names.append(f"#{number}" if repo == last else f"{repo}#{number}")
        last = repo
    what = "the pull request is" if len(urls) == 1 else f"{len(urls)} pull requests are"
    return f"{what} merged ({', '.join(names)})"

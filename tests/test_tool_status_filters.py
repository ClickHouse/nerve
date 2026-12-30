"""The status filters of plan_list, task_list and task_search, and the status
that task_read shows.

A filter value that names no status is refused with the values that the tool
takes, so that a caller does not read "nothing found" for a typo.
"""

from __future__ import annotations

import jsonschema
import pytest

from nerve.agent.tools.handlers.plans import _PLAN_LIST_LIMIT, plan_list_handler
from nerve.agent.tools.handlers.tasks import (
    task_create_handler,
    task_list_handler,
    task_read_handler,
    task_search_handler,
    task_update_handler,
)
from nerve.agent.tools.registry import ToolContext
from nerve.agent.tools.schemas import PLAN_LIST_SCHEMA, PLAN_STATUSES
from nerve.db import Database


@pytest.fixture
def workspace(tmp_path):
    (tmp_path / "memory" / "tasks" / "active").mkdir(parents=True)
    (tmp_path / "memory" / "tasks" / "done").mkdir(parents=True)
    return tmp_path


@pytest.fixture
def ctx(workspace, db: Database) -> ToolContext:
    return ToolContext(session_id="test", workspace=workspace, db=db, actor=db.system_actor)


async def _plan(db: Database, plan_id: str, status: str) -> None:
    await db.create_plan(plan_id, f"task-{plan_id}", "Do the work.")
    await db.update_plan(plan_id, status=status)


async def _task(ctx: ToolContext, title: str) -> str:
    result = await task_create_handler(
        ctx, {"title": title, "content": "Body.", "confirm_duplicate": True},
    )
    return result.structured["task_id"]


@pytest.mark.asyncio
class TestPlanList:
    async def test_all_lists_every_plan(self, ctx, db):
        for status in PLAN_STATUSES:
            await _plan(db, f"plan-{status}", status)

        result = await plan_list_handler(ctx, {"status": "all"})

        assert not result.is_error
        assert f"Found {len(PLAN_STATUSES)} plan(s)" in result.text_content
        assert all(f"plan plan-{status} " in result.text_content for status in PLAN_STATUSES)

    async def test_no_status_lists_pending_and_implementing_plans(self, ctx, db):
        for status in PLAN_STATUSES:
            await _plan(db, f"plan-{status}", status)

        text = (await plan_list_handler(ctx, {})).text_content

        assert "Found 2 plan(s)" in text
        assert "plan plan-pending " in text and "plan plan-implementing " in text

    async def test_a_status_lists_its_plans(self, ctx, db):
        await _plan(db, "plan-a", "failed")
        await _plan(db, "plan-b", "done")

        text = (await plan_list_handler(ctx, {"status": "failed"})).text_content

        assert "plan plan-a " in text and "plan plan-b " not in text

    async def test_an_unknown_status_is_refused(self, ctx, db):
        await _plan(db, "plan-a", "pending")

        result = await plan_list_handler(ctx, {"status": "every"})

        assert result.is_error
        assert "Unknown plan status: 'every'" in result.text_content
        assert all(f"'{status}'" in result.text_content for status in PLAN_STATUSES)
        assert "'all' for every plan" in result.text_content

    async def test_a_full_page_says_that_there_can_be_more(self, ctx, db):
        for n in range(_PLAN_LIST_LIMIT + 1):
            await _plan(db, f"plan-{n}", "declined")

        for status in ("all", "declined"):
            text = (await plan_list_handler(ctx, {"status": status})).text_content
            assert text.startswith(f"The newest {_PLAN_LIST_LIMIT} plans (there can be more):")



def test_the_plan_list_schema_names_the_values():
    """The MCP endpoint checks the arguments against the schema, so it
    refuses another value before the handler runs."""
    for value in ("", "all", *PLAN_STATUSES):
        jsonschema.validate({"status": value}, PLAN_LIST_SCHEMA)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({"status": "every"}, PLAN_LIST_SCHEMA)


@pytest.mark.asyncio
class TestTaskFilters:
    @pytest.mark.parametrize("handler", [task_list_handler, task_search_handler])
    async def test_an_unknown_status_is_refused(self, ctx, handler):
        await _task(ctx, "Water the plants")

        result = await handler(ctx, {"query": "plants", "status": "every"})

        assert result.is_error
        assert "Invalid task status filter: 'every'" in result.text_content
        assert "  - pending:" in result.text_content

    @pytest.mark.parametrize("handler", [task_list_handler, task_search_handler])
    async def test_the_known_filters_work(self, ctx, handler):
        task_id = await _task(ctx, "Water the plants")
        await task_update_handler(ctx, {"task_id": task_id, "status": "in_progress"})

        for status in ("", "open", "active", "all", "any", "in_progress"):
            result = await handler(ctx, {"query": "plants", "status": status})
            assert not result.is_error
            assert task_id in result.text_content, status
        assert task_id not in (await handler(ctx, {"query": "plants", "status": "pending"})).text_content


@pytest.mark.asyncio
async def test_task_read_shows_the_status(ctx):
    task_id = await _task(ctx, "Water the plants")
    await task_update_handler(ctx, {"task_id": task_id, "status": "in_progress"})

    read = await task_read_handler(ctx, {"task_id": task_id})

    assert read.structured["status"] == "in_progress"
    assert read.text_content.endswith(
        f"<!-- nerve: revision={read.structured['revision']} status=in_progress "
        "(index metadata, not file content) -->"
    )

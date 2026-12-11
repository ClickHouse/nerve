"""Tests for ``Database.get_message_page`` and ``Database.get_history_calls``."""

from __future__ import annotations

import pytest

from nerve.db import Database

SAME_TIME = "2026-01-01 10:00:00"


async def _add(db: Database, sid: str, text: str, *, created_at: str = SAME_TIME,
               blocks: list | None = None, role: str = "assistant") -> int:
    return await db.add_message(
        sid, role, text, blocks=blocks, created_at=created_at, actor=None,
    )


def _texts(rows: list[dict]) -> list[str]:
    return [row["content"] for row in rows]


def _tool(name: str, tool_input: dict, use_id: str) -> dict:
    return {"type": "tool_call", "tool": name, "input": tool_input, "tool_use_id": use_id}


@pytest.mark.asyncio
class TestMessagePage:
    async def test_newest_rows_oldest_first(self, db: Database):
        await db.create_session("s1", actor=None)
        for i in range(5):
            await _add(db, "s1", f"m{i}", created_at=f"2026-01-01 10:00:0{i}")

        rows, has_more = await db.get_message_page("s1", limit=3)

        assert _texts(rows) == ["m2", "m3", "m4"]
        assert has_more is True

    async def test_all_rows_fit(self, db: Database):
        await db.create_session("s1", actor=None)
        for i in range(3):
            await _add(db, "s1", f"m{i}")

        rows, has_more = await db.get_message_page("s1", limit=3)

        assert _texts(rows) == ["m0", "m1", "m2"]
        assert has_more is False

    async def test_cursor_pages_rows_with_the_same_created_at(self, db: Database):
        await db.create_session("s1", actor=None)
        for i in range(7):
            await _add(db, "s1", f"m{i}")

        seen: list[str] = []
        before = None
        while True:
            rows, has_more = await db.get_message_page("s1", limit=3, before=before)
            seen = _texts(rows) + seen
            if not has_more:
                break
            before = rows[0]["id"]

        assert seen == [f"m{i}" for i in range(7)]

    async def test_cursor_uses_created_at_before_id(self, db: Database):
        # A row with a smaller id can come later: it has a later created_at.
        await db.create_session("s1", actor=None)
        late = await _add(db, "s1", "late", created_at="2026-01-01 12:00:00")
        await _add(db, "s1", "early", created_at="2026-01-01 08:00:00")
        await _add(db, "s1", "middle", created_at="2026-01-01 10:00:00")

        rows, has_more = await db.get_message_page("s1", limit=10, before=late)

        assert _texts(rows) == ["early", "middle"]
        assert has_more is False

    async def test_block_budget_stops_before_the_row_that_does_not_fit(self, db: Database):
        await db.create_session("s1", actor=None)
        text = {"type": "text", "content": "x"}
        await _add(db, "s1", "four", blocks=[text] * 4)
        await _add(db, "s1", "three", blocks=[text] * 3)
        await _add(db, "s1", "two", blocks=[text] * 2)

        rows, has_more = await db.get_message_page("s1", limit=10, max_blocks=5)

        assert _texts(rows) == ["three", "two"]
        assert has_more is True
        assert rows[0]["blocks"] == [text] * 3

    async def test_a_row_without_blocks_counts_as_one_block(self, db: Database):
        await db.create_session("s1", actor=None)
        for i in range(4):
            await _add(db, "s1", f"m{i}", role="user")

        rows, has_more = await db.get_message_page("s1", limit=10, max_blocks=3)

        assert _texts(rows) == ["m1", "m2", "m3"]
        assert has_more is True

    async def test_byte_budget(self, db: Database):
        await db.create_session("s1", actor=None)
        await _add(db, "s1", "a" * 100)
        await _add(db, "s1", "b" * 100)
        await _add(db, "s1", "c" * 100)

        rows, has_more = await db.get_message_page("s1", limit=10, max_bytes=250)

        assert [row["content"][0] for row in rows] == ["b", "c"]
        assert has_more is True

    async def test_always_at_least_one_row(self, db: Database):
        await db.create_session("s1", actor=None)
        await _add(db, "s1", "small")
        big = await _add(db, "s1", "x" * 1000,
                         blocks=[{"type": "text", "content": "y"}] * 50)

        rows, has_more = await db.get_message_page(
            "s1", limit=10, max_blocks=5, max_bytes=10,
        )

        assert [row["id"] for row in rows] == [big]
        assert has_more is True

    async def test_unknown_or_foreign_before_gives_an_empty_page(self, db: Database):
        await db.create_session("s1", actor=None)
        await db.create_session("s2", actor=None)
        await _add(db, "s1", "mine")
        foreign = await _add(db, "s2", "theirs")

        assert await db.get_message_page("s1", limit=10, before=foreign) == ([], False)
        assert await db.get_message_page("s1", limit=10, before=999999) == ([], False)

    async def test_empty_session(self, db: Database):
        await db.create_session("s1", actor=None)

        assert await db.get_message_page("s1", limit=10) == ([], False)

    async def test_other_sessions_stay_out(self, db: Database):
        await db.create_session("s1", actor=None)
        await db.create_session("s2", actor=None)
        await _add(db, "s1", "mine")
        await _add(db, "s2", "theirs")

        rows, has_more = await db.get_message_page("s1", limit=10, max_blocks=100)

        assert _texts(rows) == ["mine"]
        assert has_more is False


@pytest.mark.asyncio
class TestHistoryCalls:
    async def test_calls_before_the_position_oldest_first(self, db: Database):
        await db.create_session("s1", actor=None)
        todo = _tool("TodoWrite", {"todos": [{"content": "a", "status": "pending"}]}, "t1")
        create = _tool("TaskCreate", {"subject": "b"}, "t2")
        other = _tool("Bash", {"command": "ls"}, "t3")
        subagent = _tool("Task", {"prompt": "c"}, "t4")
        await _add(db, "s1", "one", blocks=[todo, other])
        await _add(db, "s1", "two", blocks=[subagent, create])
        page_start = await _add(db, "s1", "page", blocks=[_tool("TaskUpdate", {}, "t5")])

        calls = await db.get_history_calls("s1", (SAME_TIME, page_start))

        assert calls == [todo, create]

    async def test_only_the_newest_scope_messages(self, db: Database):
        await db.create_session("s1", actor=None)
        old = _tool("TodoWrite", {"todos": []}, "old")
        recent = _tool("TaskList", {}, "recent")
        await _add(db, "s1", "out of scope", blocks=[old])
        await _add(db, "s1", "in scope", blocks=[recent])
        page_start = await _add(db, "s1", "page")

        calls = await db.get_history_calls("s1", (SAME_TIME, page_start), scope=2)

        assert calls == [recent]

    async def test_user_rows_and_text_mentions_are_left_out(self, db: Database):
        await db.create_session("s1", actor=None)
        mention = {"type": "text", "content": 'the "tool": "TodoWrite" call'}
        await _add(db, "s1", "said", blocks=[mention])
        await _add(db, "s1", "asked", role="user",
                   blocks=[_tool("TodoWrite", {"todos": []}, "u1")])
        page_start = await _add(db, "s1", "page")

        assert await db.get_history_calls("s1", (SAME_TIME, page_start)) == []

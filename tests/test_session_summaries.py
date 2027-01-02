"""The written summaries of chats."""

from __future__ import annotations

import pytest
import pytest_asyncio

from nerve.identity import Actor
from tests.actor_rows import ensure_actor_row

ALICE = Actor(actor_id="4f1e2d3c-1b2a-4c5d-8e9f-0a1b2c3d4e5f", kind="human", display_name="Alice")
BOB = Actor(actor_id="5b2c3d4e-2c3b-4d6e-9f0a-1b2c3d4e5f60", kind="human", display_name="Bob")
PULL = "https://github.com/example/fence/pull/7"
GATE_PULL = "https://github.com/example/gate/pull/9"
SID = "chat-1"
OTHER = "chat-2"


def wait(wait_id: str = "w1", **fields) -> dict:
    return {
        "id": wait_id, "text": "Choose the colour of the fence.", "ref": "1", "context": "The fence is new.",
        "if_waiting": "", "advice": None, "undoable": True, "links": [], "settled": None, **fields,
    }


def summary(**fields) -> dict:
    return {
        "work": "Paint the fence", "now": "The fence is half painted.", "waits": [],
        "parts": [{
            "id": "p1", "from": "1", "to": "2:0", "at": "2026-12-01T09:00:00+00:00", "title": "The start",
            "summary": "The agent bought paint.", "links": [],
        }],
        "notes": [], **fields,
    }


async def save(db, session_id: str = SID, value: dict | None = None, **fields) -> bool:
    return await db.save_session_summary(
        session_id, value or summary(),
        **{"through": (2, 0), "last_id": 3, "links": [], "model": "made-up-model", **fields},
    )


@pytest_asyncio.fixture
async def chats(db):
    await ensure_actor_row(db, ALICE, BOB)
    await db.create_session(SID, source="web", actor=ALICE)
    await db.create_session(OTHER, source="web", actor=None)
    return db


@pytest.mark.asyncio
class TestTheStore:
    async def test_the_migration_makes_the_table_and_can_run_again(self, tmp_path):
        import aiosqlite

        from nerve.db.migrations import v090_session_summaries

        async with aiosqlite.connect(tmp_path / "raw.db") as conn:
            await conn.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY)")
            await v090_session_summaries.up(conn)
            await v090_session_summaries.up(conn)
            async with conn.execute("PRAGMA table_info(session_summaries)") as cursor:
                columns = {row[1] for row in await cursor.fetchall()}
        assert columns == {
            "session_id", "summary", "partial", "through_message_id", "through_block", "last_id", "links",
            "work", "open_waits", "model", "updated_at", "error",
        }

    async def test_one_row_for_each_chat_and_a_save_forgets_the_error(self, chats):
        assert await chats.get_session_summary(SID) is None
        await chats.set_session_summary_error(SID, "No answer in time.")
        row = await chats.get_session_summary(SID)
        assert (row["summary"], row["error"], row["links"]) == (None, "No answer in time.", [])
        assert await chats.session_summary_heads([SID]) == {}

        value = summary(waits=[wait(), wait("w2", settled={"how": "merged", "at": None})])
        assert await save(chats, value=value, links=["/plans/plan-1"])
        row = await chats.get_session_summary(SID)
        assert row["summary"] == value
        assert (row["error"], row["partial"], row["links"]) == (None, False, ["/plans/plan-1"])
        assert (row["through_message_id"], row["through_block"], row["last_id"]) == (2, 0, 3)
        assert await chats.session_summary_heads([SID, OTHER]) == {SID: {"work": "Paint the fence", "waits": 1}}
        assert await chats.session_summary_heads([]) == {}

        await chats.set_session_summary_error(SID, "The model did not answer.")
        row = await chats.get_session_summary(SID)
        assert (row["summary"], row["error"]) == (value, "The model did not answer.")
        await chats.set_session_summary_error(SID, None)
        assert (await chats.get_session_summary(SID))["error"] is None

    async def test_a_partial_summary_counts_no_open_point(self, chats):
        await save(chats, value=summary(waits=[wait()]), partial=True)
        assert (await chats.session_summary_heads([SID]))[SID]["waits"] == 0
        assert await chats.settle_summary_waits(SID, {"w1": {"how": "merged", "at": None}}, links={"w1": []}) == {
            "work": "Paint the fence", "waits": 0,
        }

    async def test_nothing_is_kept_for_a_session_that_does_not_exist(self, chats):
        assert not await save(chats, "no-such-chat")
        await chats.set_session_summary_error("no-such-chat", "x")
        assert await chats.get_session_summary("no-such-chat") is None

    async def test_settled_points_stay_in_the_summary(self, chats):
        await save(chats, value=summary(waits=[wait(), wait("w2")]))
        merged = {"how": "merged", "at": "2026-12-01T10:00:00Z"}
        links = {"w1": [], "w9": []}
        assert await chats.settle_summary_waits(SID, {"w1": merged, "w9": merged}, links=links) == {
            "work": "Paint the fence", "waits": 1,
        }
        waits = (await chats.get_session_summary(SID))["summary"]["waits"]
        assert [w["settled"] for w in waits] == [merged, None]
        # A settled point keeps what it has.
        assert await chats.settle_summary_waits(SID, {"w1": {"how": "closed", "at": None}}, links=links) is None
        assert await chats.settle_summary_waits(OTHER, {"w1": merged}, links=links) is None

    async def test_a_late_check_settles_no_other_point(self, chats):
        old, new = [{"url": PULL, "label": "fence #7"}], [{"url": GATE_PULL, "label": "gate #9"}]
        await save(chats, value=summary(waits=[wait(links=new)]))
        merged = {"w1": {"how": "merged", "at": None}}
        assert await chats.settle_summary_waits(SID, merged, links={"w1": old}) is None
        assert await chats.settle_summary_waits(SID, merged, links={"w1": new}) is not None

    async def test_the_row_goes_with_the_session(self, chats):
        await save(chats)
        await save(chats, OTHER)
        await chats.delete_session(SID)
        assert await chats.get_session_summary(SID) is None
        assert await chats.get_session_summary(OTHER) is not None

    async def test_the_messages_from_a_place_on(self, chats):
        late = await chats.add_message(SID, "user", "third", actor=ALICE, created_at="2026-12-01 09:00:03")
        first = await chats.add_message(SID, "user", "first", actor=ALICE, created_at="2026-12-01 09:00:01")
        answer = await chats.add_message(
            SID, "assistant", "", blocks=[{"type": "text", "content": "second"}], actor=None,
            created_at="2026-12-01 09:00:02",
        )
        await chats.add_message(OTHER, "user", "another chat", actor=ALICE)
        assert [m["id"] for m in await chats.messages_to_summarize(SID, None)] == [first, answer, late]
        rest = await chats.messages_to_summarize(SID, answer)
        assert [m["id"] for m in rest] == [answer, late]
        assert (rest[1]["actor_kind"], rest[1]["actor_id"]) == ("human", ALICE.actor_id)
        assert set(rest[0]) == {"id", "role", "content", "blocks", "created_at", "actor_id", "actor_kind"}

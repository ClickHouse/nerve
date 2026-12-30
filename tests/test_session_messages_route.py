"""HTTP tests for ``GET /api/sessions/{id}/messages``.

Harness mirrors test_session_parent_patch.py: a minimal FastAPI app with the
real sessions router and auth replaced by ``bypass_auth``.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
import pytest_asyncio

from nerve.agent.sessions import SessionManager
from nerve.db import Database

from tests.actor_rows import ensure_actor_row
from tests.conftest import TEST_ACTOR


@pytest.mark.asyncio
class TestSessionMessagesRoute:
    @pytest_asyncio.fixture
    async def setup(self, db: Database, bypass_auth):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        import nerve.config as cfg_mod
        from nerve.config import NerveConfig
        from nerve.gateway.routes._deps import init_deps
        from nerve.gateway.routes.sessions import router as sessions_router

        cfg = NerveConfig()
        cfg_mod._config = cfg
        await ensure_actor_row(db, TEST_ACTOR)

        sm = SessionManager(db)
        engine = SimpleNamespace(
            config=cfg, sessions=sm,
            has_live_background_tasks=lambda sid: False,
        )
        init_deps(engine=engine, db=db)  # type: ignore[arg-type]

        app = FastAPI()
        app.include_router(sessions_router)
        bypass_auth(app)
        yield SimpleNamespace(client=TestClient(app), db=db, sm=sm)

        cfg_mod._config = None

    async def test_thinking_column_is_not_sent(self, setup):
        await setup.sm.get_or_create("s1", source="web", actor=None)
        await setup.db.add_message("s1", "user", "hello", actor=None)
        await setup.db.add_message(
            "s1", "assistant", "the answer",
            thinking="a long chain of thought",
            blocks=[
                {"type": "thinking", "content": "a long chain of thought"},
                {"type": "text", "content": "the answer"},
            ],
            actor=None,
        )

        r = setup.client.get("/api/sessions/s1/messages")

        assert r.status_code == 200
        messages = r.json()["messages"]
        assert [m["role"] for m in messages] == ["user", "assistant"]
        assert all("thinking" not in m for m in messages)
        assistant = messages[1]
        assert assistant["content"] == "the answer"
        assert assistant["blocks"][0] == {
            "type": "thinking", "content": "a long chain of thought",
        }

    async def _history(self, setup, count: int) -> list[int]:
        await setup.sm.get_or_create("s1", source="web", actor=None)
        ids = []
        for i in range(count):
            blocks = [{"type": "text", "content": f"reply {i}"}]
            if i == 0:
                blocks.append({
                    "type": "tool_call", "tool": "TodoWrite", "tool_use_id": "t0",
                    "input": {"todos": [{"content": "step", "status": "pending"}]},
                })
            ids.append(await setup.db.add_message(
                "s1", "assistant", f"reply {i}", blocks=blocks, actor=None,
            ))
        return ids

    async def test_without_page_parameters_the_answer_keeps_its_shape(self, setup):
        await self._history(setup, 3)

        r = setup.client.get("/api/sessions/s1/messages?limit=2")

        assert r.status_code == 200
        body = r.json()
        assert set(body) == {"messages", "last_usage"}
        assert [m["content"] for m in body["messages"]] == ["reply 1", "reply 2"]

    async def test_first_page_has_more_and_the_older_history_calls(self, setup):
        await self._history(setup, 4)

        r = setup.client.get("/api/sessions/s1/messages?limit=2&max_blocks=400&max_bytes=1500000")

        assert r.status_code == 200
        body = r.json()
        assert [m["content"] for m in body["messages"]] == ["reply 2", "reply 3"]
        assert all("thinking" not in m for m in body["messages"])
        assert body["has_more"] is True
        assert [c["tool_use_id"] for c in body["history_calls"]] == ["t0"]

    async def test_a_page_with_all_messages_has_no_history_calls(self, setup):
        await self._history(setup, 2)

        body = setup.client.get("/api/sessions/s1/messages?limit=30&max_blocks=400").json()

        assert len(body["messages"]) == 2
        assert body["has_more"] is False
        assert body["history_calls"] == []

    async def test_earlier_pages_by_the_before_cursor(self, setup):
        ids = await self._history(setup, 5)

        body = setup.client.get(f"/api/sessions/s1/messages?limit=2&before={ids[3]}").json()

        assert [m["id"] for m in body["messages"]] == ids[1:3]
        assert body["has_more"] is True
        assert "history_calls" not in body

        last = setup.client.get(f"/api/sessions/s1/messages?limit=2&before={ids[1]}").json()
        assert [m["id"] for m in last["messages"]] == ids[:1]
        assert last["has_more"] is False

    async def test_unknown_before_gives_an_empty_page(self, setup):
        await self._history(setup, 2)

        r = setup.client.get("/api/sessions/s1/messages?limit=2&before=999999")

        assert r.status_code == 200
        assert r.json()["messages"] == []
        assert r.json()["has_more"] is False

    async def test_a_budget_below_one_is_refused(self, setup):
        await self._history(setup, 1)

        assert setup.client.get("/api/sessions/s1/messages?max_blocks=0").status_code == 422
        assert setup.client.get("/api/sessions/s1/messages?max_bytes=0").status_code == 422

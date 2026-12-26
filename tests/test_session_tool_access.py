"""The MCP servers and tools that a person chooses for a chat (``tool_access``)."""

from __future__ import annotations

import pytest

from nerve.agent.backends import events as ev
from nerve.agent.backends.base import TurnRefusedError
from nerve.agent.mcp_selection import (
    ALL_SERVERS,
    METADATA_KEY,
    NOTHING,
    McpSelection,
    parse_access,
    selection_from_metadata,
)
from nerve.agent.sessions import SessionManager
from tests.conftest import TEST_ACTOR
from tests.test_context_window import TestRoutes as _ContextRoutes
from tests.test_context_window import _build, _engine, _meta
from tests.test_session_effort import SID, _live_agent

STRICT = McpSelection(only=frozenset({"mail"}), tools=frozenset())
ACCESS = {"mcp_only": ["mail"], "tools_only": []}


def test_the_api_value():
    assert parse_access(ACCESS) == STRICT and STRICT.to_access() == ACCESS
    assert parse_access(None) == parse_access({}) == ALL_SERVERS
    assert ALL_SERVERS.to_access() is None
    for bad in ([], "mail", {"tool_only": []}, {"mcp_only": "mail"},
                {"mcp_only": [], "mcp_exclude": []}):
        with pytest.raises(ValueError):
            parse_access(bad)


@pytest.mark.asyncio
class TestStorage:
    @pytest.mark.parametrize("stored", [STRICT.to_metadata(), "damaged"])
    async def test_a_metadata_write_cannot_change_a_limit(self, db, stored):
        sm = SessionManager(db)
        await sm.get_or_create("s", source="web", metadata={METADATA_KEY: stored}, actor=None)
        await db.update_session_metadata("s", {"x": 1})
        assert await _meta(db, "s") == {"x": 1, METADATA_KEY: stored}

    async def test_a_metadata_write_cannot_bring_a_lifted_limit_back(self, db):
        await SessionManager(db).get_or_create("s", source="web", actor=None)
        await db.update_session_metadata("s", {METADATA_KEY: STRICT.to_metadata()})
        assert await _meta(db, "s") == {}

    @pytest.mark.parametrize("source", ["web", "cron"])
    async def test_a_fork_keeps_the_limit(self, db, source):
        sm = SessionManager(db)
        await sm.get_or_create("src", source=source, actor=None)
        await db.update_session_fields("src", {"sdk_session_id": "native"})
        await db.set_session_tool_access("src", STRICT)
        fork = await sm.fork_session("src", actor=None)
        assert await _meta(db, fork["id"]) == {METADATA_KEY: STRICT.to_metadata()}


@pytest.mark.asyncio
async def test_a_change_rebuilds_the_client_of_a_chat(db, tmp_path):
    engine, stub = _engine(db, tmp_path)
    stub.capabilities = type(stub.capabilities)(supports_tool_limit=True)
    first = await _build(engine, "s")
    assert await _build(engine, "s") is first and first.spec.mcp == ALL_SERVERS
    await db.set_session_tool_access("s", STRICT)
    second = await _build(engine, "s")
    assert second is not first and second.spec.mcp == STRICT


@pytest.mark.asyncio
async def test_a_change_while_agents_run_starts_no_turn(db, tmp_path):
    """A cron run writes its job's choice before its turn, also while agents
    of an earlier turn run: the runtime they run on keeps the old servers and
    tools, so the turn must not start on it."""
    engine, stub = _engine(db, tmp_path)
    stub.capabilities = type(stub.capabilities)(supports_tool_limit=True)
    first = await _build(engine)
    rec = await _live_agent(engine)
    await db.set_session_tool_access(SID, STRICT)
    with pytest.raises(TurnRefusedError, match=r"1 background agent\(s\) are still running"):
        await engine._get_or_create_client(SID, "web", None)
    assert engine.sessions.get_client(SID) is first and len(stub.built) == 1
    assert rec.status == "running"

    # A turn ends as failed, and the runtime and its agent stay.
    result = await engine.run_turn(SID, "go", source="cron", actor=None)
    assert result.outcome.status == "failed"
    assert "background agent(s) are still running" in (result.outcome.error or "")
    assert engine.sessions.get_client(SID) is first and len(stub.built) == 1
    assert rec.status == "running"

    await engine.agents.on_system_event(SID, ev.SystemEvent(
        "task_notification", {"task_id": rec.task_id, "status": "completed"},
    ))
    switched = await engine._get_or_create_client(SID, "web", None)
    assert switched is not first and switched.spec.mcp == STRICT


async def _damage(db, sid):
    await db.db.execute(
        "UPDATE sessions SET metadata = ? WHERE id = ?", ('{"mcp_selection": {"only"', sid),
    )
    await db.db.commit()


@pytest.mark.asyncio
class TestUnreadableMetadata:
    """Metadata that cannot be read may hold a limit: it gives nothing."""

    async def test_the_runtime_gets_no_server_and_no_tool(self, db, tmp_path):
        engine, stub = _engine(db, tmp_path)
        stub.capabilities = type(stub.capabilities)(supports_tool_limit=True)
        await engine.sessions.get_or_create(SID, source="web", backend="claude", actor=None)
        await _damage(db, SID)
        client = await engine._get_or_create_client(SID, "web", None)
        assert client.spec.mcp == NOTHING

    async def test_a_fork_gets_nothing_either(self, db):
        sm = SessionManager(db)
        await sm.get_or_create("src", source="web", actor=None)
        await db.update_session_fields("src", {"sdk_session_id": "native"})
        await _damage(db, "src")
        fork = await sm.fork_session("src", actor=None)
        assert await _meta(db, fork["id"]) == {METADATA_KEY: NOTHING.to_metadata()}

    async def test_a_new_choice_replaces_it(self, db):
        await SessionManager(db).get_or_create("s", source="web", actor=None)
        await _damage(db, "s")
        assert not await db.set_session_tool_access("s", NOTHING)
        assert await db.set_session_tool_access("s", ALL_SERVERS)
        assert await _meta(db, "s") == {}


@pytest.mark.asyncio
class TestRoutes:
    setup = _ContextRoutes.setup

    @pytest.fixture(autouse=True)
    def _limits(self, setup):
        from nerve.gateway.routes._deps import get_deps

        claude = get_deps().engine._backends["claude"]
        claude.capabilities = type(claude.capabilities)(supports_tool_limit=True)

    async def test_create_and_patch(self, setup):
        created = setup.client.post("/api/sessions", json={"tool_access": ACCESS}).json()
        sid = created["id"]
        assert created["tool_access"] == ACCESS
        assert selection_from_metadata((await setup.db.get_session(sid))["metadata"]) == STRICT

        def patch(value):
            r = setup.client.patch(f"/api/sessions/{sid}", json={"tool_access": value})
            assert r.status_code == 200, r.text
            return r.json()["tool_access"]

        assert patch(ACCESS) == ACCESS  # no change, no event
        assert patch({"mcp_exclude": ["chrome"]}) == {"mcp_exclude": ["chrome"]}
        assert patch(None) is None
        assert setup.client.get(f"/api/sessions/{sid}").json()["tool_access"] is None
        events = [
            e for e in await setup.db.get_session_events(sid)
            if e["event_type"] == "tool_access_changed"
        ]
        assert len(events) == 2
        assert all(e["actor_id"] == TEST_ACTOR.actor_id for e in events)

    async def test_refusals(self, setup, tmp_path):
        folder = tmp_path / "not-made"
        for body in (
            {"tool_access": {"tool_only": []}},
            {"tool_access": {"tools_only": []}, "backend": "codex"},
        ):
            r = setup.client.post("/api/sessions", json={**body, "cwd": str(folder)})
            assert r.status_code == 400, r.text
        assert not folder.exists()

        await setup.sm.get_or_create("cx", source="web", backend="codex", actor=TEST_ACTOR)
        await setup.sm.get_or_create("cr", source="cron", backend="claude", actor=TEST_ACTOR)

        def patch(sid, value):
            return setup.client.patch(f"/api/sessions/{sid}", json={"tool_access": value})

        assert patch("cx", {"tools_only": []}).status_code == 400
        assert patch("cx", {"mcp_only": ["mail"]}).status_code == 200
        assert "cron job" in patch("cr", ACCESS).json()["detail"]

        sid = setup.client.post("/api/sessions", json={"tool_access": ACCESS}).json()["id"]
        setup.live["n"] = 1
        assert patch(sid, None).status_code == 409
        assert patch(sid, ACCESS).status_code == 200
        assert (await _meta(setup.db, sid))[METADATA_KEY] == STRICT.to_metadata()

"""A session's Langfuse tracing switch (``langfuse.sessions: opt_in``).

The switch is session metadata (``langfuse_trace``). These tests cover where
it is read and written: the database query that loads the switched-on
sessions at startup, the engine setter that stores it and tells the span
filter, the PATCH field, and the session payloads. The span filter itself is
tested in ``test_observability_langfuse.py``.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import HTTPException

from nerve.agent import engine as engine_module
from nerve.agent.engine import AgentEngine
from nerve.config import NerveConfig
from nerve.observability import langfuse as lf
from tests.actor_rows import ensure_actor_row
from tests.conftest import TEST_ACTOR


@pytest.fixture(autouse=True)
def _reset_traced_sessions():
    lf._traced_sessions = frozenset()
    yield
    lf._traced_sessions = frozenset()


def _engine(tmp_path, db) -> AgentEngine:
    cfg = NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "codex": {"home_dir": str(tmp_path / "codex-home"), "model": "gpt-6-sol"},
    })
    return AgentEngine(cfg, db)


async def _metadata(db, session_id: str) -> dict:
    return json.loads((await db.get_session(session_id)).get("metadata") or "{}")


@pytest.fixture
def broadcasts(monkeypatch):
    sent = AsyncMock()
    monkeypatch.setattr(engine_module.broadcaster, "broadcast", sent)
    return sent


@pytest.mark.asyncio
class TestDatabase:
    async def test_only_sessions_with_the_flag_true(self, db):
        await db.create_session("on-1", metadata={"langfuse_trace": True, "x": 1}, actor=None)
        await db.create_session("on-2", metadata={"langfuse_trace": True}, actor=None)
        await db.create_session("false", metadata={"langfuse_trace": False}, actor=None)
        await db.create_session("text", metadata={"langfuse_trace": "true"}, actor=None)
        await db.create_session("nested", metadata={"inner": {"langfuse_trace": True}}, actor=None)
        await db.create_session("plain", metadata={"last_usage": {}}, actor=None)
        await db.create_session("none", actor=None)
        await db.create_session("broken", actor=None)
        await db.db.execute(
            "UPDATE sessions SET metadata = ? WHERE id = 'broken'",
            ('{"langfuse_trace": true',),
        )
        await db.db.commit()

        ids = await db.session_ids_with_metadata_flag("langfuse_trace")

        assert sorted(ids) == ["on-1", "on-2"]

    async def test_loaded_into_the_span_filter(self, db):
        """What startup does (``load_traced_sessions`` in the gateway)."""
        await db.create_session("on-1", metadata={"langfuse_trace": True}, actor=None)
        await db.create_session("off-1", actor=None)

        await lf.load_traced_sessions(db)

        assert lf._traced_sessions == {"on-1"}


@pytest.mark.asyncio
class TestEngine:
    async def test_on_and_off(self, tmp_path, db, broadcasts):
        engine = _engine(tmp_path, db)
        await db.create_session("s1", metadata={"last_usage": {"t": 1}}, actor=None)

        assert await engine.set_langfuse_trace("s1", True) is True
        assert await _metadata(db, "s1") == {"last_usage": {"t": 1}, "langfuse_trace": True}
        assert lf._traced_sessions == {"s1"}

        assert await engine.set_langfuse_trace("s1", False) is True
        assert await _metadata(db, "s1") == {"last_usage": {"t": 1}}
        assert lf._traced_sessions == frozenset()

        assert [c.args for c in broadcasts.await_args_list] == [
            ("__global__", {"type": "session_langfuse", "session_id": "s1", "langfuse_trace": True}),
            ("__global__", {"type": "session_langfuse", "session_id": "s1", "langfuse_trace": False}),
        ]

    async def test_repeated(self, tmp_path, db, broadcasts):
        engine = _engine(tmp_path, db)
        await db.create_session("s1", actor=None)

        await engine.set_langfuse_trace("s1", True)
        await engine.set_langfuse_trace("s1", True)
        assert await _metadata(db, "s1") == {"langfuse_trace": True}
        assert lf._traced_sessions == {"s1"}
        await engine.set_langfuse_trace("s1", False)
        await engine.set_langfuse_trace("s1", False)
        assert await _metadata(db, "s1") == {}

    async def test_unknown_session(self, tmp_path, db, broadcasts):
        engine = _engine(tmp_path, db)

        assert await engine.set_langfuse_trace("nope", True) is False
        assert lf._traced_sessions == frozenset()
        broadcasts.assert_not_awaited()

    async def test_does_not_wait_for_a_running_turn(self, tmp_path, db, broadcasts):
        """A running turn holds the session's lock; the switch must not."""
        engine = _engine(tmp_path, db)
        await db.create_session("s1", actor=None)

        async with engine.sessions.get_lock("s1"):
            assert await engine.set_langfuse_trace("s1", True) is True
        assert lf._traced_sessions == {"s1"}

    async def test_keeps_a_metadata_write_of_the_turn(self, tmp_path, db, broadcasts):
        """The end of a turn writes its usage under the metadata lock: the
        switch waits for it and keeps what it wrote."""
        engine = _engine(tmp_path, db)
        await db.create_session("s1", actor=None)

        async with engine._metadata_lock("s1"):
            task = asyncio.ensure_future(engine.set_langfuse_trace("s1", True))
            await asyncio.sleep(0)
            assert not task.done()
            await db.update_session_metadata("s1", {"last_usage": {"t": 2}})
        await task

        assert await _metadata(db, "s1") == {"last_usage": {"t": 2}, "langfuse_trace": True}


@pytest_asyncio.fixture
async def api(tmp_path, db, monkeypatch, broadcasts):
    """The session routes on a real engine."""
    import nerve.config as cfg_mod
    from nerve.gateway.routes import sessions as routes

    engine = _engine(tmp_path, db)
    engine._backends["codex"].preflight = AsyncMock(return_value={
        "available": True, "models": ["gpt-6-sol"], "daybreak_programs": {},
    })
    monkeypatch.setattr(cfg_mod, "_config", engine.config)
    monkeypatch.setattr(routes, "get_deps", lambda: SimpleNamespace(engine=engine, db=db))
    await ensure_actor_row(db, TEST_ACTOR)

    async def create(**fields) -> dict:
        return await routes.create_session(
            routes.SessionCreateRequest(**fields), actor=TEST_ACTOR,
        )

    async def patch(session_id: str, **fields) -> dict:
        return await routes.update_session(session_id, fields, actor=TEST_ACTOR)

    return SimpleNamespace(
        engine=engine, db=db, routes=routes, create=create, patch=patch,
        broadcasts=broadcasts,
    )


@pytest.mark.asyncio
class TestSessionApi:
    async def test_a_new_session_starts_off(self, api):
        session = await api.create()
        assert session["langfuse_trace"] is False
        assert "langfuse_trace" not in await _metadata(api.db, session["id"])

    async def test_turn_it_on_and_off(self, api):
        session = await api.create()

        on = await api.patch(session["id"], langfuse_trace=True)
        assert on["langfuse_trace"] is True
        assert (await _metadata(api.db, session["id"]))["langfuse_trace"] is True
        assert lf._traced_sessions == {session["id"]}

        off = await api.patch(session["id"], langfuse_trace=False)
        assert off["langfuse_trace"] is False
        assert "langfuse_trace" not in await _metadata(api.db, session["id"])
        assert lf._traced_sessions == frozenset()
        events = [c.args[1] for c in api.broadcasts.await_args_list
                  if c.args[1].get("type") == "session_langfuse"]
        assert [e["langfuse_trace"] for e in events] == [True, False]

    async def test_repeated_on(self, api):
        session = await api.create()
        await api.patch(session["id"], langfuse_trace=True)
        again = await api.patch(session["id"], langfuse_trace=True)
        assert again["langfuse_trace"] is True
        assert lf._traced_sessions == {session["id"]}

    async def test_with_other_fields(self, api):
        session = await api.create()
        updated = await api.patch(session["id"], title="Traced", langfuse_trace=True)
        assert (updated["title"], updated["langfuse_trace"]) == ("Traced", True)

    async def test_unknown_session(self, api):
        with pytest.raises(HTTPException) as missing:
            await api.patch("nope", langfuse_trace=True)
        assert missing.value.status_code == 404
        assert lf._traced_sessions == frozenset()

    @pytest.mark.parametrize("value", ["true", 1, None, "yes"])
    async def test_only_a_boolean_sets_it(self, api, value):
        session = await api.create()
        with pytest.raises(HTTPException) as refused:
            await api.patch(session["id"], langfuse_trace=value)
        assert refused.value.status_code == 400
        assert "langfuse_trace" not in await _metadata(api.db, session["id"])

    async def test_a_codex_chat_has_no_switch(self, api):
        session = await api.create(backend="codex", model="gpt-6-sol")
        assert "langfuse_trace" not in session
        with pytest.raises(HTTPException) as refused:
            await api.patch(session["id"], langfuse_trace=True)
        assert refused.value.status_code == 400
        assert lf._traced_sessions == frozenset()

    async def test_every_payload_carries_it(self, api):
        session = await api.create()
        await api.patch(session["id"], langfuse_trace=True)

        fetched = await api.routes.get_session(session["id"], actor=TEST_ACTOR)
        listed = (await api.routes.list_sessions(offset=0, actor=TEST_ACTOR))["sessions"]
        renamed = await api.patch(session["id"], title="Renamed")

        assert fetched["langfuse_trace"] is True
        assert renamed["langfuse_trace"] is True
        assert [s["langfuse_trace"] for s in listed if s["id"] == session["id"]] == [True]

    async def test_a_fork_starts_off(self, api):
        session = await api.create()
        await api.patch(session["id"], langfuse_trace=True)
        await api.db.update_session_fields(session["id"], {"sdk_session_id": "native-1"})
        api.engine._backends["claude"].validate_resume_target = lambda *_: True

        fork = await api.routes.fork_session(
            api.routes.ForkRequest(source_session_id=session["id"]), actor=TEST_ACTOR,
        )

        assert fork["langfuse_trace"] is False
        assert "langfuse_trace" not in await _metadata(api.db, fork["id"])
        assert lf._traced_sessions == {session["id"]}


# --------------------------------------------------------------------------- #
#  The Claude backend: a turn of an untraced session reads without LangSmith  #
# --------------------------------------------------------------------------- #

from claude_agent_sdk.types import AssistantMessage, ResultMessage, TextBlock  # noqa: E402

from nerve.agent.backends.base import SessionSpec  # noqa: E402
from nerve.agent.backends.claude import ClaudeClient  # noqa: E402


class _PatchedSDK:
    """Stands in for ClaudeSDKClient once LangSmith patched its class:
    ``receive_response`` reads ``self.receive_messages``, as the SDK's does."""

    def __init__(self, messages, fail: bool = False):
        self._messages = messages
        self._fail = fail
        self.read_by: list[str] = []

    async def receive_messages(self):
        self.read_by.append("patched")
        for m in self._messages:
            yield m

    def receive_response(self):
        async def gen():
            async for m in self.receive_messages():
                yield m
                if self._fail:
                    raise RuntimeError("stream broke")
                if isinstance(m, ResultMessage):
                    return
        return gen()


async def _unpatched_reader(self):
    self.read_by.append("unpatched")
    for m in self._messages:
        yield m


def _messages():
    return [
        AssistantMessage(content=[TextBlock(text="hi")], model="claude-test"),
        ResultMessage(subtype="success", duration_ms=1, duration_api_ms=1, is_error=False,
                      num_turns=1, session_id="native-1", total_cost_usd=0.0, usage={}),
    ]


def _client(sdk, session_id: str) -> ClaudeClient:
    client = ClaudeClient.__new__(ClaudeClient)
    client._sdk = sdk
    client._spec = SessionSpec(
        session_id=session_id, source="web", model="m", effort="high",
        system_prompt="", cwd="/tmp", idle_timeout=5.0,
    )
    client._native_session_id = None
    return client


@pytest.fixture
def opt_in_reader(monkeypatch):
    monkeypatch.setattr(lf, "_enabled", True)
    monkeypatch.setattr(lf, "_session_mode", lf.SESSIONS_OPT_IN)
    monkeypatch.setattr(lf, "_unpatched_receive_messages", _unpatched_reader)


@pytest.mark.asyncio
class TestClaudeBackend:
    async def test_an_untraced_turn_reads_without_langsmith(self, opt_in_reader):
        sdk = _PatchedSDK(_messages())
        events = [e async for e in _client(sdk, "s-off").receive_turn()]

        assert sdk.read_by == ["unpatched"]
        assert events and "receive_messages" not in vars(sdk)   # put back

    async def test_a_traced_turn_reads_through_langsmith(self, opt_in_reader):
        lf.set_session_traced("s-on", True)
        sdk = _PatchedSDK(_messages())
        [e async for e in _client(sdk, "s-on").receive_turn()]
        assert sdk.read_by == ["patched"]

    async def test_switching_on_applies_from_the_next_turn(self, opt_in_reader):
        sdk = _PatchedSDK(_messages())
        client = _client(sdk, "s-1")
        async for _ in client.receive_turn():
            lf.set_session_traced("s-1", True)       # during the turn
        async for _ in client.receive_turn():
            pass
        assert sdk.read_by == ["unpatched", "patched"]

    async def test_the_reader_is_put_back_when_the_stream_fails(self, opt_in_reader):
        sdk = _PatchedSDK(_messages(), fail=True)
        with pytest.raises(RuntimeError):
            [e async for e in _client(sdk, "s-off").receive_turn()]
        assert "receive_messages" not in vars(sdk)

    @pytest.mark.parametrize("state", ["disabled", "all", "no reader"])
    async def test_nothing_changes_outside_opt_in(self, opt_in_reader, monkeypatch, state):
        if state == "disabled":
            monkeypatch.setattr(lf, "_enabled", False)
        elif state == "all":
            monkeypatch.setattr(lf, "_session_mode", lf.SESSIONS_ALL)
        else:
            monkeypatch.setattr(lf, "_unpatched_receive_messages", None)
        sdk = _PatchedSDK(_messages())
        [e async for e in _client(sdk, "s-off").receive_turn()]
        assert sdk.read_by == ["patched"]

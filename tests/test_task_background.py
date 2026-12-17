"""Moving running foreground work to the background (Ctrl+B in Claude Code).

The Claude client sends the CLI's ``background_tasks`` control request; the
engine and ``POST /api/sessions/{id}/background`` wrap it with the stop
API's errors and record who asked; the registry lists the running calls that
can move (``foreground`` in the snapshot, the ``agent_foreground`` event).
"""

from __future__ import annotations

from types import SimpleNamespace

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

from nerve.agent.agents import AgentRegistry
from nerve.agent.agents.errors import NoRuntime, Unsupported
from nerve.agent.backends import SessionSpec, events as ev
from nerve.agent.backends.base import BackendError, TransportDiedError
from nerve.agent.backends.claude import ClaudeBackend, ClaudeClient
from nerve.agent.engine import AgentEngine
from nerve.config import NerveConfig

SID = "s-1234"


def _sys(subtype: str, **data) -> ev.SystemEvent:
    return ev.SystemEvent(subtype, data)


def _shell_started(task_id: str, tool_use_id: str, *, background: bool = False) -> ev.SystemEvent:
    return _sys(
        "task_started", task_id=task_id, tool_use_id=tool_use_id, task_type="local_bash",
        is_backgrounded=background, description="Run the tests",
    )


# --------------------------------------------------------------------------- #
#  The Claude client                                                           #
# --------------------------------------------------------------------------- #


class _FakeSDK:
    def __init__(self, answer):
        self.requests: list[tuple[dict, float]] = []
        sdk = self

        class _Query:
            async def _send_control_request(self, request, timeout=60.0):
                sdk.requests.append((request, timeout))
                if isinstance(answer, Exception):
                    raise answer
                return answer

        self._query = _Query()


def _claude(sdk) -> ClaudeClient:
    client = ClaudeClient.__new__(ClaudeClient)
    client._spec = SessionSpec(
        session_id=SID, source="web", model="m", effort="high", system_prompt="", cwd="/tmp",
    )
    client._sdk = sdk
    return client


class TestClaudeClient:
    def test_the_backend_declares_the_capability(self):
        assert ClaudeBackend.capabilities.supports_task_background is True

    @pytest.mark.asyncio
    async def test_one_call_by_its_tool_use_id(self):
        sdk = _FakeSDK({"backgrounded": True})
        client = _claude(sdk)
        assert client.supports_task_background is True
        assert await client.background_tasks("toolu_01") is True
        ((request, _timeout),) = sdk.requests
        assert request == {"subtype": "background_tasks", "tool_use_id": "toolu_01"}

    @pytest.mark.asyncio
    async def test_no_matching_call(self):
        assert await _claude(_FakeSDK({"backgrounded": False})).background_tasks("toolu_gone") is False

    @pytest.mark.asyncio
    async def test_all_calls_answer_an_empty_object(self):
        sdk = _FakeSDK({})
        assert await _claude(sdk).background_tasks() is True
        assert sdk.requests[0][0] == {"subtype": "background_tasks"}

    @pytest.mark.asyncio
    async def test_a_refusal_is_a_backend_error(self):
        sdk = _FakeSDK(Exception("background_tasks is not supported in this context"))
        with pytest.raises(BackendError):
            await _claude(sdk).background_tasks("toolu_01")

    def test_no_seam_no_capability(self):
        client = _claude(SimpleNamespace())
        assert client.supports_task_background is False


# --------------------------------------------------------------------------- #
#  The registry: which running calls can move                                  #
# --------------------------------------------------------------------------- #


@pytest.fixture
def reg() -> AgentRegistry:
    return AgentRegistry.for_tests()


async def _foreground_agent(reg: AgentRegistry, tool_use_id: str, task_id: str) -> None:
    await reg.note_main_tool_use(SID, ev.ToolUse(
        tool_use_id=tool_use_id, name="Agent",
        input={"description": "Review", "prompt": "Review it", "run_in_background": False},
    ))
    await reg.on_system_event(SID, _sys(
        "task_started", task_id=task_id, tool_use_id=tool_use_id, task_type="local_agent",
        is_backgrounded=False,
    ))


def _foreground_messages(reg: AgentRegistry) -> list[list[str]]:
    return [m["tool_use_ids"] for _ch, m in reg.emitted if m["type"] == "agent_foreground"]


class TestForegroundList:
    @pytest.mark.asyncio
    async def test_a_foreground_shell_is_listed_until_it_moves(self, reg):
        await reg.on_system_event(SID, _shell_started("bfg000001", "toolu_fg"))
        assert reg.foreground(SID) == ["toolu_fg"]
        await reg.on_system_event(SID, _sys(
            "task_updated", task_id="bfg000001", patch={"is_backgrounded": True},
        ))
        assert reg.foreground(SID) == []
        # It moved: a shell record of its own, named after the call.
        (shell,) = reg._sessions[SID].records.values()
        assert (shell.kind, shell.background, shell.spawn_tool_use_id) == ("shell", True, "toolu_fg")

    @pytest.mark.asyncio
    async def test_a_foreground_shell_that_ends_leaves_the_list(self, reg):
        await reg.on_system_event(SID, _shell_started("bfg000001", "toolu_fg"))
        await reg.on_system_event(SID, _sys("task_notification", task_id="bfg000001", status="completed"))
        assert reg.foreground(SID) == []

    @pytest.mark.asyncio
    async def test_background_work_is_never_listed(self, reg):
        await reg.note_main_tool_use(SID, ev.ToolUse(
            tool_use_id="toolu_bg", name="Bash", input={"command": "make", "run_in_background": True},
        ))
        await reg.on_system_event(SID, _shell_started("bbg000001", "toolu_bg", background=True))
        assert reg.foreground(SID) == []

    @pytest.mark.asyncio
    async def test_a_foreground_sub_agent_is_listed_while_it_runs(self, reg):
        await _foreground_agent(reg, "toolu_ag", "a1b2c3d4")
        assert reg.foreground(SID) == ["toolu_ag"]
        await reg.on_system_event(SID, _sys(
            "task_updated", task_id="a1b2c3d4", patch={"is_backgrounded": True},
        ))
        assert reg.foreground(SID) == []

    @pytest.mark.asyncio
    async def test_a_codex_session_lists_nothing(self, reg):
        reg.on_client_connected(SID, 1, backend="codex")
        await reg.on_system_event(SID, _shell_started("bfg000001", "toolu_fg"))
        assert reg.foreground(SID) == []

    @pytest.mark.asyncio
    async def test_the_runtime_going_away_empties_the_list(self, reg):
        await reg.on_system_event(SID, _shell_started("bfg000001", "toolu_fg"))
        reg.on_client_gone(SID, "process_ended")
        assert reg.foreground(SID) == []

    @pytest.mark.asyncio
    async def test_the_snapshot_and_the_event_carry_it(self, reg):
        await reg.on_system_event(SID, _shell_started("bfg000001", "toolu_fg"))
        assert (await reg.snapshot(SID))["foreground"] == ["toolu_fg"]
        await reg.emitter.flush()
        assert _foreground_messages(reg) == [["toolu_fg"]]
        channel, message = next((ch, m) for ch, m in reg.emitted if m["type"] == "agent_foreground")
        assert channel == SID
        # Stamped as the snapshot is, so a client keeps the newer list.
        assert set(message) == {"type", "session_id", "tool_use_ids", "generated_at"}
        assert message["generated_at"].endswith("Z")
        # A frame that does not change the list sends nothing.
        await reg.on_system_event(SID, _sys("task_progress", task_id="bfg000001", usage={}))
        await reg.emitter.flush()
        assert _foreground_messages(reg) == [["toolu_fg"]]
        await reg.on_system_event(SID, _sys(
            "task_updated", task_id="bfg000001", patch={"is_backgrounded": True},
        ))
        await reg.emitter.flush()
        assert _foreground_messages(reg) == [["toolu_fg"], []]


# --------------------------------------------------------------------------- #
#  The engine and the route                                                    #
# --------------------------------------------------------------------------- #


class _Client:
    native_session_id = "native-1"
    model = "claude-test"

    def __init__(self, *, supports: bool = True, answer: bool | Exception = True) -> None:
        self._supports = supports
        self._answer = answer
        self.calls: list[str | None] = []

    @property
    def supports_task_background(self) -> bool:
        return self._supports

    async def background_tasks(self, tool_use_id: str | None = None) -> bool:
        self.calls.append(tool_use_id)
        if isinstance(self._answer, Exception):
            raise self._answer
        return self._answer

    def is_alive(self) -> bool:
        return True

    async def disconnect(self, timeout: float = 5.0) -> None:
        pass


async def _engine(db, tmp_path) -> AgentEngine:
    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True, exist_ok=True)
    cfg = NerveConfig.from_dict({"workspace": str(workspace), "agent": {"backend": "claude"}})
    engine = AgentEngine(cfg, db)
    await engine.sessions.get_or_create(SID, title="t", source="web", backend="claude", actor=None)
    return engine


async def _events(db, event_type: str) -> list[dict]:
    rows = await db.get_session_events(SID, limit=200)
    return [r for r in sorted(rows, key=lambda r: r["id"]) if r["event_type"] == event_type]


class TestEngine:
    @pytest.mark.asyncio
    async def test_moves_the_call_and_records_who_asked(self, db, tmp_path):
        engine = await _engine(db, tmp_path)
        client = _Client()
        engine.sessions.set_client(SID, client)
        from nerve.identity import attribution_for

        attribution = attribution_for(db.system_actor)
        assert await engine.background_tasks(SID, tool_use_id="toolu_01", attribution=attribution) is True
        assert client.calls == ["toolu_01"]
        (event,) = await _events(db, "task_background_requested")
        assert event["details"] == {"tool_use_id": "toolu_01", "backgrounded": True}
        assert event["actor_id"] == db.system_actor.actor_id

    @pytest.mark.asyncio
    async def test_errors(self, db, tmp_path):
        engine = await _engine(db, tmp_path)
        with pytest.raises(NoRuntime):
            await engine.background_tasks(SID, tool_use_id="toolu_01")
        engine.sessions.set_client(SID, _Client(supports=False))
        with pytest.raises(Unsupported):
            await engine.background_tasks(SID, tool_use_id="toolu_01")
        engine.sessions.set_client(SID, _Client(answer=BackendError("refused")))
        with pytest.raises(Unsupported):
            await engine.background_tasks(SID, tool_use_id="toolu_01")
        engine.sessions.set_client(SID, _Client(answer=TransportDiedError("gone")))
        with pytest.raises(NoRuntime):
            await engine.background_tasks(SID, tool_use_id="toolu_01")

    @pytest.mark.asyncio
    async def test_the_capability_follows_the_client(self, db, tmp_path):
        engine = await _engine(db, tmp_path)
        engine.sessions.set_client(SID, _Client(supports=False))
        assert engine._agent_capabilities(SID)["background_task"] is False
        engine.sessions.set_client(SID, _Client())
        assert engine._agent_capabilities(SID)["background_task"] is True


@pytest_asyncio.fixture
async def api(db, tmp_path, bypass_auth, monkeypatch):
    from nerve.gateway.auth import require_auth
    from nerve.gateway.routes import _deps as deps_module
    from nerve.gateway.routes.agents import router as agents_router

    engine = await _engine(db, tmp_path)
    monkeypatch.setattr(deps_module, "_deps", deps_module.RouteDeps(engine=engine, db=db))
    app = FastAPI()
    app.include_router(agents_router)
    bypass_auth(app)
    app.dependency_overrides[require_auth] = lambda: db.system_actor
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
    ) as client:
        yield SimpleNamespace(client=client, engine=engine)


class TestRoute:
    @pytest.mark.asyncio
    async def test_one_call_and_all_calls(self, api):
        client = _Client()
        api.engine.sessions.set_client(SID, client)
        one = await api.client.post(f"/api/sessions/{SID}/background", json={"tool_use_id": "toolu_01"})
        assert (one.status_code, one.json()) == (200, {"backgrounded": True})
        every = await api.client.post(f"/api/sessions/{SID}/background")
        assert (every.status_code, every.json()) == (200, {"backgrounded": True})
        assert client.calls == ["toolu_01", None]

    @pytest.mark.asyncio
    async def test_no_matching_call(self, api):
        api.engine.sessions.set_client(SID, _Client(answer=False))
        response = await api.client.post(f"/api/sessions/{SID}/background", json={"tool_use_id": "toolu_x"})
        assert (response.status_code, response.json()) == (200, {"backgrounded": False})

    @pytest.mark.asyncio
    async def test_errors(self, api):
        missing = await api.client.post("/api/sessions/s-none/background")
        assert (missing.status_code, missing.json()["detail"]["code"]) == (404, "session_not_found")
        bad = await api.client.post(f"/api/sessions/{SID}/background", json={"tool_use_id": 7})
        assert (bad.status_code, bad.json()["detail"]["code"]) == (422, "bad_tool_use_id")
        no_runtime = await api.client.post(f"/api/sessions/{SID}/background", json={"tool_use_id": "toolu_01"})
        assert (no_runtime.status_code, no_runtime.json()["detail"]["code"]) == (409, "no_runtime")
        api.engine.sessions.set_client(SID, _Client(supports=False))
        unsupported = await api.client.post(f"/api/sessions/{SID}/background", json={"tool_use_id": "toolu_01"})
        assert (unsupported.status_code, unsupported.json()["detail"]["code"]) == (501, "unsupported")

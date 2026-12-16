"""The agent's session tools: session_create, session_send, session_wait,
session_stop and session_list.

A real engine on a test database, whose runtime client on each backend
(claude, codex, antigravity) is a stand-in: it answers each turn with the
events of ``answer``, after ``gate`` when one is set. The tools run through
the registry with the tool context of the calling session, as an agent's
tool call does.
"""

from __future__ import annotations

import asyncio
import json
from unittest.mock import patch

import pytest
import pytest_asyncio

from nerve.agent.backends.base import CONTEXT_LOST
from nerve.agent.backends.events import TextDelta, ToolResult as ToolResultEvent, ToolUse, TurnCompleted
from nerve.agent.engine import AgentEngine
from nerve.agent.spawn_policy import (
    SESSION_CREATE,
    SESSION_LIST,
    SESSION_SEND,
    SESSION_STOP,
    SESSION_TOOLS,
    SESSION_WAIT,
)
from nerve.agent.spawned_sessions import final_answer
from nerve.agent.streaming import broadcaster
from nerve.agent.tools import build_default_registry
from nerve.agent.turn_delivery import SESSION_SEND_DELIVERY
from nerve.agent.turn_records import TURN_EVENT
from nerve.config import NerveConfig, set_config
from nerve.db import Database
from nerve.identity import Actor
from nerve.session_origin import (
    TRIGGER_CHAT,
    TRIGGER_CRON,
    Origin,
    cron_origin,
    origin_label,
    origin_tag,
    session_origin,
)

BACKENDS = ("claude", "codex", "antigravity")


class _Client:
    """The runtime client of one session."""

    def __init__(self, runtime: "_Runtime", spec) -> None:
        self.runtime = runtime
        self.spec = spec
        self.model = spec.model
        self.native_session_id = f"native-{spec.session_id}"
        self.resume_dropped = runtime.drop_resume

    async def start_turn(self, turn):
        self.runtime.turns.append((self.spec.session_id, turn.text))
        self.runtime.started.set()

    async def receive_turn(self):
        runtime = self.runtime
        if runtime.gate is not None:
            await runtime.gate.wait()
        for event in runtime.events(self.spec.session_id):
            yield event
        yield TurnCompleted(
            native_session_id=self.native_session_id, model=self.model,
            total_cost_usd=0.0, status="failed" if runtime.fail else "completed",
            error=runtime.fail,
        )

    def is_alive(self):
        return True

    def buffer_used(self):
        return 0

    def try_receive_idle_events(self):
        return None

    async def interrupt(self):
        if self.runtime.gate is not None:
            self.runtime.gate.set()

    async def disconnect(self):
        pass


class _Runtime:
    """Every backend's runtime: the specs it was given, the turns it ran."""

    def __init__(self) -> None:
        self.specs: list = []
        self.turns: list[tuple[str, str]] = []
        self.answer: list = [TextDelta("The answer")]
        self.gate: asyncio.Event | None = None
        self.fail: str | None = None
        self.drop_resume = False
        self.resumable = True
        self.started = asyncio.Event()

    def events(self, session_id: str) -> list:
        return list(self.answer)

    async def create_client(self, spec):
        self.specs.append(spec)
        return _Client(self, spec)

    def spec_of(self, session_id: str):
        return [s for s in self.specs if s.session_id == session_id][-1]


class Instance:
    def __init__(self, engine: AgentEngine, db: Database, runtime: _Runtime) -> None:
        self.engine = engine
        self.db = db
        self.runtime = runtime
        self.registry = build_default_registry()

    async def caller(
        self, session_id: str = "caller-1", *, source: str = "web",
        origin: Origin | None = None, backend: str = "claude", cwd: str | None = None,
    ) -> str:
        await self.engine.sessions.get_or_create(
            session_id, source=source, backend=backend, cwd=cwd,
            actor=self.person, origin=origin or Origin(TRIGGER_CHAT),
        )
        return session_id

    @property
    def person(self) -> Actor:
        return self.db.system_actor  # a cause that the tests can name

    def ctx(self, session_id: str, **fields):
        ctx = self.engine._build_tool_context(session_id)
        for key, value in fields.items():
            setattr(ctx, key, value)
        return ctx

    async def call(self, session_id: str, tool: str, args: dict, **ctx_fields) -> dict:
        result = await self.registry.invoke(tool, self.ctx(session_id, **ctx_fields), args)
        payload = json.loads(result.text_content)
        assert result.is_error == ("error_code" in payload), payload
        return payload

    async def create(self, caller: str, prompt: str = "Plan the work", **args) -> dict:
        return await self.call(caller, SESSION_CREATE, {"prompt": prompt, **args})

    async def settle(self, session_id: str) -> None:
        """Wait until the session's turn and its task have ended."""
        service = self.engine.spawned_sessions
        for _ in range(500):
            task = service._tasks.get(session_id)
            if task is None and not self.engine.sessions.has_turn_work(session_id):
                return
            await asyncio.sleep(0.01)
        raise AssertionError(f"{session_id} kept running")


@pytest_asyncio.fixture
async def inst(tmp_path):
    from nerve.migrate import bootstrap_identity

    (tmp_path / "ws").mkdir()
    config = NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "codex": {"home_dir": str(tmp_path / "codex-home")},
    })
    set_config(config)
    db = Database(tmp_path / "nerve.db")
    await db.connect()
    await bootstrap_identity(db, config)
    engine = AgentEngine(config, db)
    runtime = _Runtime()

    async def _no_check(*args, **kwargs):
        return None

    async def _available(*args, **kwargs):
        return {"available": True}

    patches = []
    try:
        for name in BACKENDS:
            backend = engine._backends[name]
            patches.append(patch.object(backend, "create_client", runtime.create_client))
            patches.append(patch.object(
                backend, "validate_resume_target", lambda *a, **k: runtime.resumable,
            ))
            patches.append(patch.object(backend, "validate_model", _no_check, create=True))
            patches.append(patch.object(backend, "preflight", _available, create=True))
        for p in patches:
            p.start()
        yield Instance(engine, db, runtime)
    finally:
        for task in list(engine.spawned_sessions._tasks.values()):
            task.cancel()
        patch.stopall()
        await db.close()
        set_config(NerveConfig())


def _spawn(inst: Instance):
    return inst.engine.config.sessions.spawn


# --------------------------------------------------------------------------- #
#  session_create                                                              #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestCreate:
    async def test_the_session_is_an_ordinary_row_of_the_caller(self, inst):
        caller = await inst.caller()
        created = await inst.create(caller, title="Plan A", idempotency_key="plan-a")

        child = created["session_id"]
        assert created["status"] == "running"
        assert created["parent_session_id"] == caller
        assert created["budget_usd"] == _spawn(inst).default_budget_usd
        row = await inst.db.get_session(child)
        assert row["source"] == "agent"
        assert row["title"] == "Plan A"
        assert row["parent_session_id"] == caller
        assert row["backend"] == "claude"
        assert row["created_by_actor_id"] == inst.db.system_actor.actor_id
        assert row["caused_by_actor_id"] == inst.engine.session_cause(caller)
        origin = session_origin(row)
        assert origin.trigger == TRIGGER_CHAT
        assert origin.detail == {
            "tool": "session_create", "spawned_by": caller, "idempotency_key": "plan-a",
        }
        assert origin_label(origin) == "Started by another session"
        [delivery] = await inst.db.latest_session_events(child, event_type=SESSION_SEND_DELIVERY)
        assert delivery["id"] == created["send_id"]
        assert delivery["details"] == {"by": caller, "idempotency_key": "plan-a"}

        await inst.settle(child)
        [(sid, text)] = inst.runtime.turns
        assert sid == child and "Plan the work" in text

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_each_backend_is_a_target(self, inst, backend):
        caller = await inst.caller()
        created = await inst.create(caller, backend=backend)

        await inst.settle(created["session_id"])
        row = await inst.db.get_session(created["session_id"])
        assert row["backend"] == backend
        assert inst.runtime.spec_of(row["id"]).model == row["model"]
        [end] = [
            e["details"] for e in await inst.db.latest_session_events(row["id"], event_type=TURN_EVENT)
            if "turn" in e["details"]
        ]
        assert end["status"] == "completed"

    async def test_the_child_cannot_ask_and_knows_its_limits(self, inst):
        caller = await inst.caller()
        created = await inst.create(caller, budget_usd=2.5, turn_timeout_seconds=600)
        child = created["session_id"]
        await inst.settle(child)

        spec = inst.runtime.spec_of(child)
        assert spec.interactive.interactive_capable is False
        assert "# Started by another session" in spec.system_prompt
        assert "$2.50 for this session" in spec.system_prompt
        assert "at most 10 minutes" in spec.system_prompt
        assert "# Offer to automate" not in spec.system_prompt
        assert {"schedule_wakeup", "workflow_run_start", "review_loop_start", "plan_approve"} <= spec.excluded_tools
        assert SESSION_TOOLS <= spec.excluded_tools
        assert spec.disallowed_builtins == frozenset({"ScheduleWakeup"})
        [(_, text)] = inst.runtime.turns
        assert "[Nerve: this session spent $0.00 of its $2.50 budget" in text
        # Not stored with the message.
        [message] = await inst.db.messages_between(child, 0, role="user")
        assert message["content"] == "Plan the work"

    async def test_the_childs_trigger_and_origin_tag_are_the_callers(self, inst):
        caller = await inst.caller("cron:job-1:run", source="cron", origin=cron_origin("job-1"))
        created = await inst.create(caller)

        origin = session_origin(await inst.db.get_session(created["session_id"]))
        assert origin.trigger == TRIGGER_CRON
        assert origin_tag(origin) == "cron=job-1"
        assert origin_label(origin) == "Started by another session"

    async def test_the_cwd_defaults_to_the_callers_and_must_exist(self, inst, tmp_path):
        folder = tmp_path / "repo"
        folder.mkdir()
        caller = await inst.caller(cwd=str(folder))
        created = await inst.create(caller)
        assert created["cwd"] == str(folder)

        refused = await inst.create(caller, cwd=str(tmp_path / "missing"))
        assert refused["error_code"] == "invalid"
        assert "does not exist" in refused["error"]
        assert not (tmp_path / "missing").exists()

    async def test_a_repeated_key_starts_nothing(self, inst):
        caller = await inst.caller()
        first = await inst.create(caller, idempotency_key="k1")
        again = await inst.create(caller, "Another prompt", idempotency_key="k1")

        assert again["session_id"] == first["session_id"]
        assert again["send_id"] == first["send_id"]
        assert again["repeated"] is True
        assert len(await inst.db.sessions_spawned_by(caller)) == 1
        # Another caller's key is its own.
        other = await inst.caller("caller-2")
        assert (await inst.create(other, idempotency_key="k1"))["session_id"] != first["session_id"]

    async def test_parent_none_and_a_foreign_parent(self, inst):
        caller = await inst.caller()
        other = await inst.caller("caller-2")
        foreign = await inst.create(other)

        top = await inst.create(caller, parent_session_id="none")
        assert (await inst.db.get_session(top["session_id"]))["parent_session_id"] is None
        mine = await inst.create(caller, parent_session_id=top["session_id"])
        assert mine["parent_session_id"] == top["session_id"]
        refused = await inst.create(caller, parent_session_id=foreign["session_id"])
        assert refused["error_code"] == "invalid"

    @pytest.mark.parametrize("args, code", [
        ({"backend": "nope"}, "invalid"),
        ({"sandbox": "read-only"}, "invalid"),
        ({"backend": "codex", "sandbox": "bogus"}, "invalid"),
        ({"budget_usd": 1000}, "invalid"),
        ({"budget_usd": -1}, "invalid"),
        ({"turn_timeout_seconds": 10}, "invalid"),
        ({"effort": "huge"}, "invalid"),
        ({"idempotency_key": "has space"}, "invalid"),
        ({"backend": "codex", "model": "unpriced-model"}, "invalid"),
        ({"prompt": "   "}, "invalid"),
    ])
    async def test_no_row_after_a_refused_argument(self, inst, args, code):
        caller = await inst.caller()
        refused = await inst.call(caller, SESSION_CREATE, {"prompt": "Plan", **args})

        assert refused["error_code"] == code
        assert await inst.db.sessions_spawned_by(caller) == []

    async def test_a_codex_sandbox_can_only_tighten(self, inst):
        inst.engine.config.codex.sandbox = "workspace-write"
        caller = await inst.caller()
        created = await inst.create(caller, backend="codex", sandbox="read-only")
        row = await inst.db.get_session(created["session_id"])
        assert json.loads(row["metadata"])["codex_sandbox"] == "read-only"

        refused = await inst.create(caller, backend="codex", sandbox="danger-full-access")
        assert refused["error_code"] == "invalid"

    async def test_the_session_list_hears_of_the_new_session(self, inst):
        events: list[dict] = []

        async def _listen(_channel, message):
            events.append(message)

        await broadcaster.register("__global__", "agent-sessions-test", _listen)
        try:
            caller = await inst.caller()
            created = await inst.create(caller)
        finally:
            await broadcaster.unregister("__global__", "agent-sessions-test")
        assert {
            "type": "session_created", "session_id": created["session_id"],
            "parent_session_id": caller,
        } in events


@pytest.mark.asyncio
class TestWhoMayCall:
    @pytest.mark.parametrize("fields", [
        {"runtime_metadata": {"worker_id": "w-1", "runtime": "ultracode"}},
        {"runtime_metadata": {"runtime": "codex", "mcp_session_id": "m-1"}},
    ])
    async def test_workers_and_satellites_are_refused(self, inst, fields):
        caller = await inst.caller()
        refused = await inst.call(caller, SESSION_CREATE, {"prompt": "x"}, **fields)
        assert refused["error_code"] == "not_allowed"

    async def test_a_person_is_refused(self, inst):
        caller = await inst.caller()
        person = Actor(actor_id="00000000-0000-4000-8000-000000000001", kind="human")
        refused = await inst.call(caller, SESSION_CREATE, {"prompt": "x"}, actor=person)
        assert refused["error_code"] == "not_allowed"

    @pytest.mark.parametrize("source", ["external", "workflow"])
    async def test_satellite_and_workflow_sessions_are_refused(self, inst, source):
        caller = await inst.caller(source=source)
        refused = await inst.create(caller)
        assert refused["error_code"] == "not_allowed"
        assert await inst.db.sessions_spawned_by(caller) == []

    async def test_a_spawned_session_cannot_spawn(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        refused = await inst.create(child)
        assert refused["error_code"] == "not_allowed"

    async def test_the_tools_are_off_when_spawning_is_off(self, inst):
        from nerve.agent.backends.base import config_excluded_tools

        _spawn(inst).enabled = False
        caller = await inst.caller()
        refused = await inst.create(caller)
        assert refused["error_code"] == "disabled"
        assert SESSION_TOOLS <= config_excluded_tools(inst.engine.config)

    async def test_a_drain_refuses_and_creates_nothing(self, inst):
        caller = await inst.caller()
        inst.engine.stop_accepting_turns()
        refused = await inst.create(caller)
        assert refused["error_code"] == "draining"
        assert await inst.db.sessions_spawned_by(caller) == []


@pytest.mark.asyncio
class TestLimits:
    async def test_running_children_of_one_caller(self, inst):
        _spawn(inst).max_running_per_caller = 2
        inst.runtime.gate = asyncio.Event()
        caller = await inst.caller()
        results = await asyncio.gather(*(inst.create(caller, f"p{i}") for i in range(3)))

        assert sorted("error_code" in r for r in results) == [False, False, True]
        assert [r["error_code"] for r in results if "error_code" in r] == ["limit"]
        assert len(await inst.db.sessions_spawned_by(caller)) == 2
        inst.runtime.gate.set()

    async def test_running_spawned_sessions_of_the_instance(self, inst):
        _spawn(inst).max_running = 1
        inst.runtime.gate = asyncio.Event()
        first = await inst.create(await inst.caller())
        refused = await inst.create(await inst.caller("caller-2"))
        assert refused["error_code"] == "limit"
        inst.runtime.gate.set()
        await inst.settle(first["session_id"])
        assert "error_code" not in await inst.create(await inst.caller("caller-3"))

    async def test_sessions_per_day(self, inst):
        _spawn(inst).max_created_per_caller_per_day = 1
        caller = await inst.caller()
        await inst.create(caller)
        assert (await inst.create(caller))["error_code"] == "limit"

    async def test_the_callers_total_holds_the_budget_of_running_turns(self, inst):
        spawn = _spawn(inst)
        spawn.max_caller_budget_usd = 10.0
        inst.runtime.gate = asyncio.Event()
        caller = await inst.caller()
        first = await inst.create(caller, budget_usd=6)

        # 6 held by the running turn, so 5 more pass the total of 10.
        refused = await inst.create(caller, budget_usd=5)
        assert refused["error_code"] == "budget_exhausted"
        assert "error_code" not in await inst.create(caller, budget_usd=4)
        inst.runtime.gate.set()
        await inst.settle(first["session_id"])
        # The turn ended with $1 spent: only the spend counts now.
        await inst.db.record_turn_usage(
            session_id=first["session_id"], input_tokens=1, output_tokens=1,
            cache_creation=0, cache_read=0, max_context=1, model="m", cost_usd=1.0,
        )
        assert "error_code" not in await inst.create(caller, budget_usd=5)


@pytest.mark.asyncio
class TestChildrenCannotStartWork:
    @pytest.mark.parametrize("tool, args", [
        ("schedule_wakeup", {"delaySeconds": 60, "prompt": "again"}),
        ("plan_approve", {"plan_id": "plan-1"}),
    ])
    async def test_the_handlers_refuse(self, inst, tool, args):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        result = await inst.registry.invoke(tool, inst.ctx(child), args)
        assert result.is_error
        assert "another session" in result.text_content

    async def test_workflow_runs_and_review_loops_are_refused(self, inst):
        from nerve.agent.tools.handlers import review_loops, workflow_runs

        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        for gate in (workflow_runs._reject_restricted, review_loops._reject_restricted):
            refused = await gate(inst.ctx(child))
            assert refused is not None and "another session" in refused.text_content
        assert await workflow_runs._reject_restricted(inst.ctx(caller)) is None


def test_final_answer_is_the_text_after_the_last_tool_call():
    messages = [
        {"content": "Let me read.Done reading.Here is the plan.", "blocks": [
            {"type": "text", "content": "Let me read."},
            {"type": "tool_call", "tool": "Read", "input": {}},
            {"type": "text", "content": "Done reading."},
            {"type": "tool_call", "tool": "Grep", "input": {}},
            {"type": "thinking", "content": "hmm"},
            {"type": "text", "content": "Here is the plan."},
        ]},
    ]
    assert final_answer(messages) == "Here is the plan."
    assert final_answer([{"content": "plain", "blocks": None}]) == "plain"
    assert final_answer([{"content": "x", "blocks": [{"type": "tool_call"}]}]) == ""

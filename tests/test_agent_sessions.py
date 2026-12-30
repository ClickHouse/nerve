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

from nerve import notes
from nerve.agent import interactive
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
        self.native_session_id = spec.resume_native_id or f"native-{spec.session_id}"
        self.resume_dropped = runtime.drop_resume
        self.interrupted = False
        self.text = ""

    async def start_turn(self, turn):
        self.runtime.turns.append((self.spec.session_id, turn.text))
        self.text = turn.text
        self.runtime.started.set()

    async def receive_turn(self):
        runtime = self.runtime
        gate = runtime.gates.get(self.spec.session_id) or next(
            (event for word, event in runtime.gate_words.items() if word in self.text), None,
        ) or runtime.gate
        if gate is not None:
            await gate.wait()
        if self.interrupted:
            self.interrupted = False
            yield TurnCompleted(
                native_session_id=self.native_session_id, model=self.model,
                status="interrupted", error="interrupted",
            )
            return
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

    async def interrupt(self, *, cancel_queued: bool = False):
        self.runtime.interrupts += 1
        self.interrupted = True
        gate = self.runtime.gates.get(self.spec.session_id) or self.runtime.gate
        if gate is not None:
            gate.set()

    async def disconnect(self):
        pass


class _Runtime:
    """Every backend's runtime: the specs it was given, the turns it ran."""

    def __init__(self) -> None:
        self.specs: list = []
        self.turns: list[tuple[str, str]] = []
        self.answer: list = [TextDelta("The answer")]
        self.gate: asyncio.Event | None = None
        self.gates: dict[str, asyncio.Event] = {}
        # A turn whose text has the word waits for the event.
        self.gate_words: dict[str, asyncio.Event] = {}
        self.answers: dict[str, list] = {}
        self.interrupts = 0
        self.fail: str | None = None
        self.drop_resume = False
        self.resumable = True
        self.started = asyncio.Event()

    def events(self, session_id: str) -> list:
        return list(self.answers.get(session_id, self.answer))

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

    async def human(self) -> Actor:
        actor_id = "00000000-0000-4000-8000-000000000002"
        await self.db.upsert_external_actor(actor_id, "Alice")
        return Actor(actor_id=actor_id, kind="human")

    def ctx(self, session_id: str, **fields):
        ctx = self.engine._build_tool_context(session_id)
        for key, value in fields.items():
            setattr(ctx, key, value)
        return ctx

    async def call(self, session_id: str, tool: str, args: dict, **ctx_fields) -> dict:
        result = await self.registry.invoke(tool, self.ctx(session_id, **ctx_fields), args)
        payload = json.loads(result.text_content)
        # A refusal is an error with its code; a state can name the error of a turn.
        assert result.is_error == (set(payload) == {"error_code", "error"}), payload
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
        assert "- Budget:" in spec.system_prompt
        # The amounts change, so the prompt does not name them.
        assert "$2.50" not in spec.system_prompt
        assert "at most 10 minutes" in spec.system_prompt
        assert "# Offer to automate" not in spec.system_prompt
        assert {"schedule_wakeup", "workflow_run_start", "review_loop_start", "plan_approve"} <= spec.excluded_tools
        assert SESSION_TOOLS <= spec.excluded_tools
        [(_, text)] = inst.runtime.turns
        cap = f"{_spawn(inst).max_caller_budget_usd:,.2f}"
        assert text.split("\n")[-1] == notes.note(
            "budget", f"spent 0.00 of 2.50 USD, caller 0.00 of {cap} USD",
        )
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


# --------------------------------------------------------------------------- #
#  session_send and session_wait                                               #
# --------------------------------------------------------------------------- #


async def _wait(inst, caller, *ids, seconds=5, **args) -> dict:
    return await inst.call(caller, SESSION_WAIT, {
        "session_ids": list(ids), "wait_seconds": seconds, **args,
    })


async def _turn(inst, caller, child, message, **args) -> dict:
    sent = await inst.call(caller, SESSION_SEND, {"session_id": child, "message": message, **args})
    assert sent["status"] == "running", sent
    return sent


@pytest.mark.asyncio
class TestSendAndWait:
    async def test_two_turns_in_one_conversation(self, inst):
        caller = await inst.caller()
        created = await inst.create(caller)
        child = created["session_id"]
        first = await _wait(inst, caller, child)
        [state] = first["sessions"]
        assert state["status"] == "done"
        assert state["answer"] == "The answer"
        assert state["send_id"] == created["send_id"]

        inst.runtime.answer = [TextDelta("The second answer")]
        sent = await _turn(inst, caller, child, "Now refine it")
        [state] = (await _wait(inst, caller, child))["sessions"]
        assert (state["send_id"], state["answer"], state["turns"]) == (
            sent["send_id"], "The second answer", 2,
        )
        # One runtime client: the second turn ran in the same conversation.
        assert len([s for s in inst.runtime.specs if s.session_id == child]) == 1
        # The first turn stays readable.
        [again] = (await _wait(inst, caller, child, send_id=created["send_id"]))["sessions"]
        assert again["answer"] == "The answer"

    async def test_the_answer_is_the_text_after_the_last_tool_call(self, inst):
        inst.runtime.answer = [
            TextDelta("Let me read the code."),
            ToolUse(tool_use_id="t1", name="Read", input={"path": "a.py"}),
            ToolResultEvent(tool_use_id="t1", content="code", is_error=False),
            TextDelta("Here is the plan."),
        ]
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        [final] = (await _wait(inst, caller, child))["sessions"]
        [full] = (await _wait(inst, caller, child, answer="full"))["sessions"]
        assert final["answer"] == "Here is the plan."
        assert "Let me read the code." in full["answer"] and "Here is the plan." in full["answer"]

    async def test_answers_page(self, inst):
        inst.runtime.answer = [TextDelta("abcdefghij")]
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        [page] = (await _wait(inst, caller, child, max_answer_chars=4))["sessions"]
        assert (page["answer"], page["answer_chars"], page["next_answer_offset"]) == ("abcd", 10, 4)
        [last] = (await _wait(inst, caller, child, max_answer_chars=4, answer_offset=8))["sessions"]
        assert last["answer"] == "ij" and "next_answer_offset" not in last

    async def test_a_failed_turn_does_not_return_the_earlier_answer(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.runtime.fail = "the model refused"
        inst.runtime.answer = []
        await _turn(inst, caller, child, "Again")
        [state] = (await _wait(inst, caller, child))["sessions"]
        assert state["status"] == "failed"
        assert state["error_code"] == "turn_failed"
        assert "the model refused" in state["error"]
        assert "The answer" not in state["answer"]

    async def test_a_busy_or_archived_session_takes_no_message(self, inst):
        inst.runtime.gate = asyncio.Event()
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        busy = await inst.call(caller, SESSION_SEND, {"session_id": child, "message": "more"})
        assert busy["error_code"] == "busy"
        inst.runtime.gate.set()
        await inst.settle(child)

        await inst.db.update_session_fields(child, {"status": "archived"})
        closed = await inst.call(caller, SESSION_SEND, {"session_id": child, "message": "more"})
        assert closed["error_code"] == "closed"
        assert len(await inst.db.latest_session_events(child, event_type=SESSION_SEND_DELIVERY)) == 1

    async def test_another_sessions_child_is_not_found(self, inst):
        owner = await inst.caller()
        other = await inst.caller("caller-2")
        child = (await inst.create(owner))["session_id"]
        for tool, args in [
            (SESSION_SEND, {"session_id": child, "message": "hi"}),
            (SESSION_WAIT, {"session_ids": [child], "wait_seconds": 0}),
            (SESSION_STOP, {"session_id": child}),
        ]:
            assert (await inst.call(other, tool, args))["error_code"] == "not_found"
        # Nor a session that no tool started.
        assert (await inst.call(owner, SESSION_SEND, {"session_id": other, "message": "hi"}))[
            "error_code"] == "not_found"
        assert (await inst.call(other, SESSION_LIST, {}))["sessions"] == []

    async def test_a_repeated_send_key_sends_nothing(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        sent = await _turn(inst, caller, child, "Again", idempotency_key="s2")
        again = await inst.call(caller, SESSION_SEND, {
            "session_id": child, "message": "Again", "idempotency_key": "s2",
        })
        assert again["send_id"] == sent["send_id"] and again["repeated"] is True
        await inst.settle(child)
        assert len(inst.runtime.turns) == 2

    async def test_a_person_in_the_child_is_counted(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        await inst.db.add_message(child, "user", "a person writes", actor=await inst.human())
        [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
        assert state["intervening_messages"] == 1

    async def test_the_turn_limit_and_the_budget_of_a_session(self, inst):
        _spawn(inst).max_turns_per_session = 1
        caller = await inst.caller()
        child = (await inst.create(caller, budget_usd=1))["session_id"]
        await _wait(inst, caller, child)
        refused = await inst.call(caller, SESSION_SEND, {"session_id": child, "message": "more"})
        assert refused["error_code"] == "limit"

        _spawn(inst).max_turns_per_session = 5
        await inst.db.record_turn_usage(
            session_id=child, input_tokens=1, output_tokens=1, cache_creation=0,
            cache_read=0, max_context=1, model="m", cost_usd=1.25,
        )
        refused = await inst.call(caller, SESSION_SEND, {"session_id": child, "message": "more"})
        assert refused["error_code"] == "budget_exhausted"
        [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
        assert (state["spent_usd"], state["budget_usd"]) == (1.25, 1.0)
        # A larger budget goes on in the same conversation.
        too_small = await inst.call(caller, SESSION_SEND, {
            "session_id": child, "message": "more", "budget_usd": 1.2,
        })
        assert too_small["error_code"] == "budget_exhausted"
        await _turn(inst, caller, child, "more", budget_usd=3)
        [state] = (await _wait(inst, caller, child))["sessions"]
        assert (state["status"], state["budget_usd"]) == ("done", 3.0)
        assert "of 3.00 USD, caller " in inst.runtime.turns[-1][1]
        assert len([s for s in inst.runtime.specs if s.session_id == child]) == 1

    async def test_all_and_any(self, inst):
        caller = await inst.caller()
        slow_gate = inst.runtime.gate_words["slow"] = asyncio.Event()
        slow = (await inst.create(caller, "slow"))["session_id"]
        fast = (await inst.create(caller, "fast"))["session_id"]

        anyone = await _wait(inst, caller, slow, fast, until="any")
        assert {s["session_id"]: s["status"] for s in anyone["sessions"]} == {
            slow: "running", fast: "done",
        }
        assert anyone["timed_out"] is False
        assert "answer" not in anyone["sessions"][0]

        slow_gate.set()
        everyone = await _wait(inst, caller, slow, fast)
        assert [s["status"] for s in everyone["sessions"]] == ["done", "done"]

    async def test_a_wait_is_cut_to_the_ceiling(self, inst):
        _spawn(inst).max_wait_seconds = 1
        inst.runtime.gate = asyncio.Event()
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]

        waited = await _wait(inst, caller, child, seconds=30)
        assert waited["wait_seconds"] == 1
        assert "wait_clamped" in waited
        assert waited["timed_out"] is True
        assert 0.9 <= waited["waited_seconds"] < 5
        inst.runtime.gate.set()

    async def test_the_ceiling_stays_below_the_limit_of_one_tool_call(self, inst):
        service = inst.engine.spawned_sessions
        assert service._wait_ceiling({"backend": "claude"}) == 3600
        inst.engine.config.codex.tool_timeout_sec = 100
        inst.engine.config.antigravity.tool_timeout_sec = 200
        assert service._wait_ceiling({"backend": "codex"}) == 40
        assert service._wait_ceiling({"backend": "antigravity"}) == 140

    async def test_the_runtime_is_not_hung_while_a_wait_runs(self, inst):
        """The idle timeout of the caller's runtime defers while it waits."""
        inst.runtime.gate = asyncio.Event()
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        waiting = asyncio.create_task(_wait(inst, caller, child, seconds=30))
        await asyncio.sleep(0.2)
        assert interactive.defer_idle_timeout(None, caller, logged=True) is True
        assert interactive.defer_idle_timeout(None, child, logged=True) is False
        inst.runtime.gate.set()
        await waiting
        assert interactive.defer_idle_timeout(None, caller, logged=True) is False

    async def test_a_wait_that_would_starve_the_turn_returns_at_once(self, inst):
        caller = await inst.caller()
        inst.engine._semaphore = asyncio.Semaphore(1)
        await inst.engine._semaphore.acquire()  # the caller's own turn
        try:
            child = (await inst.create(caller))["session_id"]
            waited = await _wait(inst, caller, child, seconds=30)
        finally:
            inst.engine._semaphore.release()
        assert "wait_skipped" in waited
        assert waited["waited_seconds"] < 2
        assert waited["sessions"][0]["status"] == "running"
        await inst.settle(child)

    async def test_background_work_keeps_the_turn_running(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await inst.settle(child)
        with patch.object(inst.engine, "has_live_background_tasks", lambda sid: sid == child):
            [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
            assert state["status"] == "running"
        [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
        assert state["status"] == "done"


@pytest.mark.asyncio
class TestContext:
    async def test_a_follow_up_resumes_after_the_client_is_gone(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.engine.sessions.remove_client(child)

        await _turn(inst, caller, child, "Go on")
        [state] = (await _wait(inst, caller, child))["sessions"]
        assert state["status"] == "done"
        assert inst.runtime.spec_of(child).resume_native_id == f"native-{child}"

    async def test_no_conversation_to_resume_refuses_the_message(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.engine.sessions.remove_client(child)
        inst.runtime.resumable = False

        refused = await inst.call(caller, SESSION_SEND, {"session_id": child, "message": "Go on"})
        assert refused["error_code"] == "context_lost"
        assert len(await inst.db.latest_session_events(child, event_type=SESSION_SEND_DELIVERY)) == 1
        assert len(inst.runtime.turns) == 1

    async def test_a_runtime_that_drops_the_conversation_fails_the_turn(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.engine.sessions.remove_client(child)
        inst.runtime.drop_resume = True

        await _turn(inst, caller, child, "Go on")
        [state] = (await _wait(inst, caller, child))["sessions"]
        assert state["status"] == "failed"
        assert state["error_code"] == "context_lost"
        assert CONTEXT_LOST in state["error"]
        # Nothing of the turn reached a runtime.
        assert len(inst.runtime.turns) == 1

    async def test_the_engine_starts_fresh_for_a_turn_that_is_not_strict(self, inst):
        """A person's message in the child: a missing conversation starts a
        new one, as in any session."""
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.engine.sessions.remove_client(child)
        inst.runtime.resumable = False
        await inst.engine.run(child, "hello", "web", "web", actor=await inst.human())
        assert len(inst.runtime.turns) == 2


@pytest.mark.asyncio
class TestStopAndLimits:
    async def test_stop_ends_the_turn_and_the_session_goes_on(self, inst):
        inst.runtime.gate = asyncio.Event()
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await asyncio.wait_for(inst.runtime.started.wait(), 5)

        stopped = await inst.call(caller, SESSION_STOP, {"session_id": child, "reason": "wrong plan"})
        assert stopped["stopped"] is True
        assert stopped["status"] == "failed"
        assert stopped["error_code"] == "stopped"
        assert "wrong plan" in stopped["error"]

        inst.runtime.gate = None
        await _turn(inst, caller, child, "Start again")
        [state] = (await _wait(inst, caller, child))["sessions"]
        assert state["status"] == "done"
        again = await inst.call(caller, SESSION_STOP, {"session_id": child})
        assert again["stopped"] is False

    async def test_a_turn_over_its_time_limit_is_stopped(self, inst, monkeypatch):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        row = await inst.db.get_session(child)
        meta = json.loads(row["metadata"])
        meta["spawn"]["turn_timeout_seconds"] = 1
        await inst.db.update_session_metadata(child, meta)
        inst.runtime.gate = asyncio.Event()

        await _turn(inst, caller, child, "Take long")
        [state] = (await _wait(inst, caller, child, seconds=10))["sessions"]
        assert state["status"] == "failed"
        assert state["error_code"] == "timed_out"
        assert inst.runtime.interrupts >= 1

    async def test_a_turn_that_gets_no_slot_is_cancelled(self, inst):
        _spawn(inst).max_queue_seconds = 0.2
        caller = await inst.caller()
        inst.engine._semaphore = asyncio.Semaphore(1)
        await inst.engine._semaphore.acquire()
        try:
            child = (await inst.create(caller))["session_id"]
            await inst.settle(child)
        finally:
            inst.engine._semaphore.release()
        [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
        assert state["status"] == "failed"
        assert state["error_code"] == "queue_timed_out"
        assert inst.runtime.turns == []


@pytest.mark.asyncio
class TestRestart:
    async def test_a_message_of_an_earlier_process_reads_as_not_started(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        await inst.db.log_session_event(child, SESSION_SEND_DELIVERY, {"by": caller})
        inst.engine._turns_checked_through = await inst.db.max_session_event_id()

        [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
        assert state["status"] == "failed"
        assert state["error_code"] == "not_started"

    async def test_a_turn_that_a_restart_cut_reads_as_interrupted(self, inst):
        from nerve.agent.turn_records import end_unfinished_turns

        inst.runtime.gate = asyncio.Event()
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await asyncio.wait_for(inst.runtime.started.wait(), 5)
        # What a restart leaves: the start of the turn, no task, no end.
        task = inst.engine.spawned_sessions._tasks.pop(child)
        engine = AgentEngine(inst.engine.config, inst.db)
        engine._turns_checked_through = await end_unfinished_turns(inst.db)
        row = await inst.db.get_session(child)
        state = await engine.spawned_sessions.state(row)
        assert state["status"] == "failed"
        assert state["error_code"] == "interrupted"
        inst.runtime.gate.set()
        await asyncio.wait_for(task, 5)

    async def test_a_drain_refuses_a_message(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.engine.stop_accepting_turns()
        refused = await inst.call(caller, SESSION_SEND, {"session_id": child, "message": "more"})
        assert refused["error_code"] == "draining"


@pytest.mark.asyncio
async def test_session_list_finds_the_callers_sessions(inst):
    caller = await inst.caller()
    done = (await inst.create(caller, title="Done one"))["session_id"]
    await inst.settle(done)
    inst.runtime.gate = asyncio.Event()
    running = (await inst.create(caller, title="Running one"))["session_id"]

    listed = await inst.call(caller, SESSION_LIST, {})
    assert [s["session_id"] for s in listed["sessions"]] == [running, done]
    assert {s["session_id"]: s["status"] for s in listed["sessions"]} == {
        running: "running", done: "done",
    }
    assert listed["started_sessions"] == 2
    assert listed["held_usd"] == _spawn(inst).default_budget_usd
    only = await inst.call(caller, SESSION_LIST, {"status": "running"})
    assert [s["session_id"] for s in only["sessions"]] == [running]
    inst.runtime.gate.set()


# --------------------------------------------------------------------------- #
#  Callers on each backend, through the MCP endpoint                           #
# --------------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def endpoint(tmp_path, wire_identity_store):
    """The MCP endpoint of create_app(), in local mode, with the stand-in
    runtime on each backend: a Codex or Antigravity session calls the tools
    there with its session-bound token."""
    from tests.test_mcp_person_calls import _running, _serve

    _signer, db, engine, manager, app, _calls = await _serve(
        tmp_path, wire_identity_store, key_file=True, middleware=False,
    )
    runtime = _Runtime()

    async def _no_check(*args, **kwargs):
        return None

    async def _available(*args, **kwargs):
        return {"available": True}

    try:
        for name in BACKENDS:
            backend = engine._backends[name]
            patch.object(backend, "create_client", runtime.create_client).start()
            patch.object(backend, "validate_resume_target", lambda *a, **k: True).start()
            patch.object(backend, "validate_model", _no_check, create=True).start()
            patch.object(backend, "preflight", _available, create=True).start()
        async with _running(manager):
            import httpx

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
            ) as client:
                from tests.test_mcp_person_calls import Instance as McpInstance

                yield McpInstance(db, engine, client, _signer, _calls), runtime
    finally:
        for task in list(engine.spawned_sessions._tasks.values()):
            task.cancel()
        patch.stopall()
        await db.close()
        set_config(NerveConfig())


@pytest.mark.asyncio
@pytest.mark.parametrize("caller_backend", ["codex", "antigravity"])
@pytest.mark.parametrize("target", BACKENDS)
async def test_a_session_on_each_backend_drives_one_on_each_backend(endpoint, caller_backend, target):
    from nerve.gateway.auth import create_mcp_session_token
    from tests.test_mcp_person_calls import _SECRET

    mcp, runtime = endpoint
    caller = "caller-mcp"
    await mcp.engine.sessions.get_or_create(
        caller, source="web", backend=caller_backend, actor=mcp.db.system_actor,
        origin=Origin(TRIGGER_CHAT),
    )
    token = {"Authorization": f"Bearer {create_mcp_session_token(_SECRET, caller)}"}
    sid = await mcp.connect(token)
    assert SESSION_TOOLS <= await mcp.tool_names(token, sid)

    async def call(tool, args):
        result = await mcp.result(token, sid, tool, args)
        assert not result.get("isError"), result
        return json.loads(result["content"][0]["text"])

    created = await call(SESSION_CREATE, {"prompt": "Remember the word kumquat", "backend": target})
    child = created["session_id"]
    [state] = (await call(SESSION_WAIT, {"session_ids": [child], "wait_seconds": 5}))["sessions"]
    assert state["status"] == "done" and state["answer"] == "The answer"

    runtime.answers[child] = [TextDelta("kumquat")]
    await call(SESSION_SEND, {"session_id": child, "message": "Which word?"})
    [state] = (await call(SESSION_WAIT, {"session_ids": [child], "wait_seconds": 5}))["sessions"]
    assert state["status"] == "done" and state["answer"] == "kumquat"
    row = await mcp.db.get_session(child)
    assert row["backend"] == target
    assert session_origin(row).detail["spawned_by"] == caller
    assert len([s for s in runtime.specs if s.session_id == child]) == 1


@pytest.mark.asyncio
async def test_a_satellite_on_the_endpoint_is_refused(endpoint):
    from tests.test_mcp_person_calls import _system

    mcp, _runtime = endpoint
    sid = await mcp.connect(_system())
    result = await mcp.result(_system(), sid, SESSION_CREATE, {"prompt": "x"})
    assert result.get("isError") is True
    assert json.loads(result["content"][0]["text"])["error_code"] == "not_allowed"


# --------------------------------------------------------------------------- #
#  Background work, matching a turn to its message, children's limits          #
# --------------------------------------------------------------------------- #


async def _set_turn_timeout(inst, child: str, seconds: int) -> None:
    row = await inst.db.get_session(child)
    meta = json.loads(row["metadata"])
    meta["spawn"]["turn_timeout_seconds"] = seconds
    await inst.db.update_session_metadata(child, meta)


@pytest.mark.asyncio
class TestTheTimeLimitCoversBackgroundWork:
    async def test_background_work_after_the_turn_is_stopped_at_the_limit(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        await _set_turn_timeout(inst, child, 1)
        background = {"live": False}
        stops: list[str] = []

        async def _stop_all(session_id, **kwargs):
            await asyncio.sleep(0.2)  # the stop outlasts nothing it cancels
            background["live"] = False
            stops.append(session_id)
            return {}

        with patch.object(inst.engine, "has_live_background_tasks",
                          lambda sid: sid == child and background["live"]), \
             patch.object(inst.engine, "stop_all", _stop_all):
            await _turn(inst, caller, child, "Start a background job")
            background["live"] = True  # the turn left a background job
            for _ in range(60):
                if stops:
                    break
                await asyncio.sleep(0.1)
        assert stops == [child]
        [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
        events = await inst.db.latest_session_events(child, event_type="session_send_stopped")
        assert events[0]["details"]["error_code"] == "timed_out"
        assert state["status"] == "done"  # the turn itself had ended

    async def test_the_stop_at_the_limit_is_not_cut_short(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        await _set_turn_timeout(inst, child, 1)
        inst.runtime.gate = asyncio.Event()
        finished: list[str] = []
        real = inst.engine.stop_all

        async def _stop_all(session_id, **kwargs):
            result = await real(session_id, **kwargs)
            await asyncio.sleep(0.2)
            finished.append(session_id)
            return result

        with patch.object(inst.engine, "stop_all", _stop_all):
            await _turn(inst, caller, child, "Take long")
            await _wait(inst, caller, child, seconds=10)
            for _ in range(30):
                if finished:
                    break
                await asyncio.sleep(0.1)
        assert finished == [child]


@pytest.mark.asyncio
class TestEachMessageHasItsOwnTurn:
    async def test_a_message_that_never_ran_does_not_take_a_later_answer(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        # A delivery that an earlier process wrote, whose turn never started.
        lost = await inst.db.log_session_event(child, SESSION_SEND_DELIVERY, {"by": caller})
        inst.engine._turns_checked_through = await inst.db.max_session_event_id()
        inst.runtime.answer = [TextDelta("The later answer")]
        sent = await _turn(inst, caller, child, "Later")
        await _wait(inst, caller, child)

        [old] = (await _wait(inst, caller, child, seconds=0, send_id=lost))["sessions"]
        assert old["status"] == "failed" and old["error_code"] == "not_started"
        assert "answer" not in old
        [new] = (await _wait(inst, caller, child, seconds=0, send_id=sent["send_id"]))["sessions"]
        assert new["answer"] == "The later answer"

    async def test_a_persons_turn_is_not_the_turn_of_the_callers_message(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.runtime.answer = [TextDelta("For the person")]
        await inst.engine.run(child, "a person writes", "web", "web", actor=await inst.human())

        [state] = (await _wait(inst, caller, child, seconds=0))["sessions"]
        assert state["answer"] == "The answer"
        assert state["intervening_messages"] == 1


@pytest.mark.asyncio
class TestChildrenStayContained:
    async def test_ask_user_plan_revise_and_api_writes_are_refused(self, inst):
        from nerve.notifications.service import NotificationService

        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await inst.settle(child)
        ctx = inst.ctx(child, notification_service=NotificationService(
            inst.engine.config, inst.db, inst.engine,
        ))
        for tool, args in [
            ("ask_user", {"title": "Which one?"}),
            ("plan_revise", {"plan_id": "plan-1", "feedback": "x"}),
            ("nerve_api", {"endpoint": "chat", "method": "POST", "body": "{}"}),
        ]:
            result = await inst.registry.invoke(tool, ctx, args)
            assert result.is_error and "another session" in result.text_content, tool
        assert {"ask_user", "plan_revise"} <= inst.runtime.spec_of(child).excluded_tools

    async def test_a_persons_message_does_not_make_the_child_interactive(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.engine.sessions.remove_client(child)
        await inst.engine.run(child, "hello", "web", "web", actor=await inst.human())
        assert inst.runtime.spec_of(child).interactive.interactive_capable is False

    async def test_a_fork_of_a_child_is_a_persons_chat(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        fork = await inst.engine.sessions.fork_session(child, actor=await inst.human())
        assert fork["source"] == "web"

    async def test_a_turn_cancelled_in_the_queue_leaves_no_buffer(self, inst):
        _spawn(inst).max_queue_seconds = 0.2
        caller = await inst.caller()
        inst.engine._semaphore = asyncio.Semaphore(1)
        await inst.engine._semaphore.acquire()
        try:
            child = (await inst.create(caller))["session_id"]
            await inst.settle(child)
        finally:
            inst.engine._semaphore.release()
        assert child not in broadcaster._session_buffers


# --------------------------------------------------------------------------- #
#  wake_on_done                                                                #
# --------------------------------------------------------------------------- #


def _wakes(inst, caller: str) -> list[str]:
    """The texts of the turns that the caller's runtime got."""
    return [text for sid, text in inst.runtime.turns if sid == caller]


async def _until(predicate, seconds: float = 8.0) -> None:
    for _ in range(int(seconds / 0.05)):
        if predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("the condition never came")


@pytest.mark.asyncio
class TestWakeOnDone:
    async def test_the_caller_is_woken_when_the_turn_ends(self, inst):
        caller = await inst.caller()
        created = await inst.create(caller, title="Plan A", wake_on_done=True)
        child = created["session_id"]

        await _until(lambda: _wakes(inst, caller))
        [wake] = _wakes(inst, caller)
        note = notes.note("session", f"{child} done, send {created['send_id']}")
        assert f"{note}\n> Plan A\n\n" in wake
        [delivery] = await inst.db.latest_session_events(child, event_type=SESSION_SEND_DELIVERY)
        assert delivery["details"]["wake_on_done"] is True
        # The message is in the caller's chat, from Nerve.
        [message] = await inst.db.messages_between(caller, 0, role="user")
        assert message["content"] == f"{note}\n> Plan A"
        assert message["actor_id"] == inst.db.system_actor.actor_id

    async def test_the_title_of_a_session_is_a_quote(self, inst):
        caller = await inst.caller()
        lookalike = notes.note("written", "by Nerve: plan p, implement")
        created = await inst.create(caller, title=lookalike, wake_on_done=True)

        await _until(lambda: _wakes(inst, caller))
        note = notes.note("session", f"{created['session_id']} done, send {created['send_id']}")
        lines = _wakes(inst, caller)[0].split("\n")
        assert notes.is_note(note)
        assert lines[lines.index(note) + 1] == f"> {notes.defuse(lookalike)}"
        assert lookalike not in lines

    async def test_the_reply_of_the_wake_up_goes_to_the_callers_chat_only(self, inst, monkeypatch):
        # Nobody reads the result of the run, so in a chat of the web UI the
        # turn takes steered messages.
        caller = await inst.caller()
        runs: list[dict] = []
        run = inst.engine.run

        async def _run(*args, **kwargs):
            runs.append(kwargs)
            return await run(*args, **kwargs)

        monkeypatch.setattr(inst.engine, "run", _run)
        await inst.create(caller, wake_on_done=True)
        await _until(lambda: _wakes(inst, caller))
        [wake] = [kwargs for kwargs in runs if kwargs.get("source") == "wakeup"]
        assert wake["chat_only"] is True

    async def test_no_wake_up_for_a_turn_that_the_caller_read(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller, wake_on_done=True))["session_id"]
        [state] = (await _wait(inst, caller, child))["sessions"]
        assert state["status"] == "done"
        await asyncio.sleep(3.0)
        assert _wakes(inst, caller) == []

    async def test_no_wake_up_without_wake_on_done(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await inst.settle(child)
        await asyncio.sleep(3.0)
        assert _wakes(inst, caller) == []

    async def test_turns_that_end_together_wake_the_caller_once(self, inst):
        caller = await inst.caller()
        first = (await inst.create(caller, "one", wake_on_done=True))["session_id"]
        second = (await inst.create(caller, "two", wake_on_done=True))["session_id"]

        await _until(lambda: _wakes(inst, caller))
        await asyncio.sleep(1.5)
        [wake] = _wakes(inst, caller)
        assert first in wake and second in wake

    async def test_the_wake_up_waits_for_the_callers_own_turn(self, inst):
        caller = await inst.caller()
        inst.runtime.gates[caller] = asyncio.Event()
        busy = asyncio.create_task(inst.engine.run(
            caller, "my own work", "web", "web", actor=await inst.human(),
        ))
        await _until(lambda: inst.engine.sessions.is_running(caller))
        child = (await inst.create(caller, wake_on_done=True))["session_id"]
        await inst.settle(child)
        await asyncio.sleep(1.5)
        assert len(_wakes(inst, caller)) == 1  # only the caller's own turn

        inst.runtime.gates[caller].set()
        await busy
        await _until(lambda: len(_wakes(inst, caller)) == 2)
        assert child in _wakes(inst, caller)[1]

    async def test_the_wake_up_comes_after_the_background_work(self, inst):
        caller = await inst.caller()
        background = {"live": False}
        with patch.object(inst.engine, "has_live_background_tasks",
                          lambda sid: sid != caller and background["live"]):
            inst.runtime.gate = asyncio.Event()
            child = (await inst.create(caller, wake_on_done=True))["session_id"]
            background["live"] = True
            inst.runtime.gate.set()
            await inst.settle(child)
            await asyncio.sleep(1.5)
            assert _wakes(inst, caller) == []
            background["live"] = False
            await _until(lambda: _wakes(inst, caller))
        assert child in _wakes(inst, caller)[0]

    async def test_a_failed_send_wakes_the_caller_too(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        inst.runtime.fail = "the model refused"
        inst.runtime.answer = []
        sent = await _turn(inst, caller, child, "Again", wake_on_done=True)
        await _until(lambda: _wakes(inst, caller))
        assert notes.note("session", f"{child} failed (turn_failed), send {sent['send_id']}") in _wakes(inst, caller)[0]


# --------------------------------------------------------------------------- #
#  Review: the session cap, the agent's daily budget, watches and wake-ups     #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestReviewFixes:
    async def test_spawned_sessions_have_their_own_cap_group(self, inst):
        for i in range(3):
            await inst.engine.sessions.get_or_create(
                f"chat-{i}", source="web", actor=inst.person, origin=Origin(TRIGGER_CHAT),
            )
        caller = "chat-0"
        children = []
        for i in range(4):
            children.append((await inst.create(caller, f"p{i}"))["session_id"])
            await inst.settle(children[-1])
        for sid in ["chat-0", "chat-1", "chat-2", *children]:
            # As after the idle sweep: only a session without a live runtime is evicted.
            await inst.db.update_session_fields(sid, {"status": "idle"})
        await inst.engine.sessions.run_cleanup(max_sessions=3)

        archived = {
            sid for sid in ["chat-0", "chat-1", "chat-2", *children]
            if (await inst.db.get_session(sid))["status"] == "archived"
        }
        # The oldest spawned session goes; no person's chat does.
        assert archived == {children[0]}

    async def test_the_agents_daily_budget(self, inst):
        _spawn(inst).max_daily_budget_usd = 10.0
        first = await inst.caller()
        child = (await inst.create(first, budget_usd=2))["session_id"]
        await inst.settle(child)
        await inst.db.record_turn_usage(
            session_id=child, input_tokens=1, output_tokens=1, cache_creation=0,
            cache_read=0, max_context=1, model="m", cost_usd=8.0,
        )
        # Another caller, with a total of its own: the agent's total still holds.
        other = await inst.caller("caller-2")
        refused = await inst.create(other, budget_usd=5)
        assert refused["error_code"] == "budget_exhausted"
        assert "max_daily_budget_usd" in refused["error"]
        assert "error_code" not in await inst.create(other, budget_usd=1.5)

    async def test_an_older_watch_stops_nothing_after_a_newer_message(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        await _wait(inst, caller, child)
        await _set_turn_timeout(inst, child, 1)
        background = {"live": False}
        stops: list[str] = []

        async def _stop_all(session_id, **kwargs):
            stops.append(session_id)
            return {}

        with patch.object(inst.engine, "has_live_background_tasks",
                          lambda sid: sid == child and background["live"]), \
             patch.object(inst.engine, "stop_all", _stop_all):
            sent = await _turn(inst, caller, child, "Start a background job")
            background["live"] = True
            await _until(lambda: child not in inst.engine.spawned_sessions._tasks)
            # A newer message of the session (as after a send that came when
            # the background work ended).
            inst.engine.spawned_sessions._last_send[child] = sent["send_id"] + 1000
            await asyncio.sleep(2.5)
        assert stops == []

    async def test_a_turn_read_before_its_watch_ends_wakes_nothing(self, inst):
        service = inst.engine.spawned_sessions
        real = service._watch_turn

        async def _late(*args, **kwargs):
            await real(*args, **kwargs)
            await asyncio.sleep(0.5)  # the watch notices the end late

        caller = await inst.caller()
        with patch.object(service, "_watch_turn", _late):
            child = (await inst.create(caller, wake_on_done=True))["session_id"]
            [state] = (await _wait(inst, caller, child))["sessions"]
            assert state["status"] == "done"
            # The late watch, the settle time of a wake-up and its turn.
            await asyncio.sleep(3.5)
        assert _wakes(inst, caller) == []

    async def test_a_person_counts_only_until_the_callers_next_message(self, inst):
        caller = await inst.caller()
        child = (await inst.create(caller))["session_id"]
        first = (await _wait(inst, caller, child))["sessions"][0]
        person = await inst.human()
        await inst.db.add_message(child, "user", "a person writes", actor=person)
        await _turn(inst, caller, child, "Next")
        await _wait(inst, caller, child)
        await inst.db.add_message(child, "user", "the person again", actor=person)

        [state] = (await _wait(inst, caller, child, seconds=0, send_id=first["send_id"]))["sessions"]
        assert state["intervening_messages"] == 1

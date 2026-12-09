"""The hand-off tools of a person's MCP client: ``agent_send`` and ``agent_session``.

Through the MCP part of ``create_app()`` (see ``tests/test_mcp_person_calls.py``)
with a real engine whose runtime client is a stand-in: ``agent_send`` runs
the person's message as a turn of the web chat, in a session of the person,
and ``agent_session`` reads how it goes. Only a person's client gets the
tools.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from unittest.mock import patch

import pytest
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock

from nerve.agent import interactive
from nerve.agent.backends.claude import translate_message
from nerve.agent.prompts import _format_tool_list
from nerve.agent.tools import build_default_registry
from nerve.mcp_server.handoff import (
    AGENT_SEND,
    AGENT_SESSION,
    ANSWER_MAX_CHARS,
    ANSWERED_WITH_MESSAGE,
    NOT_FOUND,
)
from nerve.notifications.service import NotificationService
from nerve.session_origin import Origin, TRIGGER_CHAT
from tests.test_mcp_person_calls import (  # noqa: F401 (fixtures)
    ALICE,
    BOB,
    _no_process_verifier,
    _system,
    external,
    instance,
    local_instance,
)

HANDOFF = {AGENT_SEND, AGENT_SESSION}


class _Runtime:
    """The runtime client of every session: answers each turn with
    ``answer``, waits for ``gate`` first, and fails when ``fail`` is set."""

    model = "claude-test"

    def __init__(self) -> None:
        self.turns: list[str] = []
        self.answer = "Hello from the agent"
        self.gate: asyncio.Event | None = None
        self.fail: str | None = None
        self.started = asyncio.Event()

    async def start_turn(self, turn):
        self.turns.append(turn.text)
        self.started.set()

    async def receive_turn(self):
        if self.gate is not None:
            await self.gate.wait()
        if self.fail:
            messages = [ResultMessage(
                subtype="error_during_execution", duration_ms=1, duration_api_ms=1,
                is_error=True, num_turns=1, session_id="native-1",
                total_cost_usd=0.0, usage={"input_tokens": 1}, errors=[self.fail],
            )]
        else:
            messages = [
                AssistantMessage(content=[TextBlock(text=self.answer)], model="claude-test"),
                ResultMessage(
                    subtype="success", duration_ms=1, duration_api_ms=1,
                    is_error=False, num_turns=1, session_id="native-1",
                    total_cost_usd=0.0, usage={"input_tokens": 1},
                ),
            ]
        for message in messages:
            for event in translate_message(message):
                yield event

    def is_alive(self):
        return True

    def buffer_used(self):
        return 0

    def try_receive_idle_events(self):
        return None

    async def disconnect(self):
        pass


@pytest.fixture
def runtime(instance):
    runtime = _Runtime()
    claude = instance.engine._backends["claude"]

    async def create_client(spec):
        return runtime

    with patch.object(claude, "create_client", create_client), \
         patch.object(claude, "validate_resume_target", return_value=True):
        yield runtime


def _payload(result: dict) -> dict:
    assert not result.get("isError"), result
    return json.loads(result["content"][0]["text"])


async def _send(instance, person, sid, message, session_id=None) -> dict:
    args = {"message": message}
    if session_id:
        args["session_id"] = session_id
    return _payload(await instance.result(person, sid, AGENT_SEND, args))


async def _read(instance, person, sid, session_id, wait=5) -> dict:
    return _payload(await instance.result(
        person, sid, AGENT_SESSION, {"session_id": session_id, "wait_seconds": wait},
    ))


async def _settle(instance, session_id: str) -> None:
    """Wait until no turn of the session runs or waits."""
    for _ in range(400):
        if not instance.engine.sessions.has_turn_work(session_id):
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the session kept running")


# --------------------------------------------------------------------------- #
#  Who gets the tools                                                          #
# --------------------------------------------------------------------------- #


def test_the_agents_own_sessions_do_not_get_them():
    # The registry of the in-process tools of a session, and of the list of
    # tools in the system prompt.
    names = {spec.name for spec in build_default_registry().list(include_hoa=True)}
    assert not HANDOFF & names
    tool_list = _format_tool_list()
    assert AGENT_SEND not in tool_list and AGENT_SESSION not in tool_list


@pytest.mark.asyncio
class TestWhoGetsTheTools:
    async def test_a_person_gets_them_and_a_token_does_not(self, instance):
        alice = instance.person()
        sid = await instance.connect(alice)
        assert HANDOFF <= await instance.tool_names(alice, sid)

        token_sid = await instance.connect(_system())
        assert not HANDOFF & await instance.tool_names(_system(), token_sid)
        refused = await instance.result(
            _system(), token_sid, AGENT_SEND, {"message": "hello"},
        )
        assert refused["isError"] is True
        assert refused["content"][0]["text"] == f"Unknown tool: {AGENT_SEND!r}"

    async def test_local_mode_does_not_get_them(self, local_instance):
        sid = await local_instance.connect(_system())
        assert not HANDOFF & await local_instance.tool_names(_system(), sid)


# --------------------------------------------------------------------------- #
#  A turn as the person                                                        #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestAgentSend:
    async def test_a_new_session_belongs_to_the_person_and_runs_the_message(
        self, instance, runtime,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)

        sent = await _send(instance, alice, sid, "Summarize the open tasks")
        state = await _read(instance, alice, sid, sent["session_id"])

        assert sent["status"] == "running"
        assert state["status"] == "done"
        assert state["answer"] == "Hello from the agent"
        assert state["answer_truncated"] is False
        assert runtime.turns and "Summarize the open tasks" in runtime.turns[0]
        session = await instance.db.get_session(sent["session_id"])
        assert session["created_by_actor_id"] == ALICE
        assert session["caused_by_actor_id"] == ALICE
        # A session of the web chat: it shows in the session list.
        assert session["source"] == "web"
        assert session["trigger"] == "external"
        assert json.loads(session["origin_detail"]) == {
            "client": "claude-code", "tool": "agent_send",
        }
        listed = {row["id"] for row in await instance.db.list_sessions(limit=50)}
        assert sent["session_id"] in listed
        [message] = [m for m in await instance.db.get_messages(sent["session_id"])
                     if m["role"] == "user"]
        assert message["actor_id"] == ALICE

    async def test_a_message_continues_the_session(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "first")
        await _read(instance, alice, sid, first["session_id"])
        runtime.answer = "second answer"

        again = await _send(instance, alice, sid, "second", first["session_id"])
        state = await _read(instance, alice, sid, first["session_id"])

        assert again == {"session_id": first["session_id"], "status": "running"}
        assert state["answer"] == "second answer"
        assert len(runtime.turns) == 2

    async def test_a_message_while_a_turn_runs_waits_as_in_the_web_chat(
        self, instance, runtime,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.gate = asyncio.Event()
        first = await _send(instance, alice, sid, "first")
        session_id = first["session_id"]
        await asyncio.wait_for(runtime.started.wait(), 5)

        await _send(instance, alice, sid, "second", session_id)
        for _ in range(200):
            if instance.engine.queue_view(session_id):
                break
            await asyncio.sleep(0.01)

        # The second message waits in the session's queue, with its label.
        [queued] = instance.engine.queue_view(session_id)
        assert queued["preview"] == "second" and queued["source"] == "mcp"
        assert queued["actor_id"] == ALICE
        assert (await _read(instance, alice, sid, session_id, wait=0))["status"] == "running"
        runtime.gate.set()
        state = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        assert state["status"] == "done"
        # In the order they were sent (the turn text has more than the message).
        assert len(runtime.turns) == 2
        assert "first" in runtime.turns[0] and "second" in runtime.turns[1]

    async def test_an_archived_session_opens_again(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "first")
        await _read(instance, alice, sid, first["session_id"])
        await _settle(instance, first["session_id"])
        assert await instance.engine.sessions.archive_session(first["session_id"])

        await _send(instance, alice, sid, "again", first["session_id"])
        state = await _read(instance, alice, sid, first["session_id"])

        assert state["status"] == "done"
        assert (await instance.db.get_session(first["session_id"]))["status"] != "archived"

    async def test_an_empty_message_is_refused(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        refused = await instance.result(alice, sid, AGENT_SEND, {"message": "   "})
        assert refused["isError"] is True
        assert runtime.turns == []


# --------------------------------------------------------------------------- #
#  Which sessions                                                              #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestOnlyThePersonsSessions:
    async def test_another_persons_session_is_refused(self, instance, runtime):
        alice, bob = instance.person(), instance.person(BOB, "Bob")
        alice_sid = await instance.connect(alice)
        bob_sid = await instance.connect(bob)
        sent = await _send(instance, alice, alice_sid, "mine")
        await _settle(instance, sent["session_id"])
        turns = len(runtime.turns)

        for name, args in (
            (AGENT_SESSION, {"session_id": sent["session_id"]}),
            (AGENT_SEND, {"session_id": sent["session_id"], "message": "theirs"}),
        ):
            refused = await instance.result(bob, bob_sid, name, args)
            assert refused["isError"] is True
            assert refused["content"][0]["text"] == NOT_FOUND.format(
                session_id=sent["session_id"],
            )
        assert len(runtime.turns) == turns

    @pytest.mark.parametrize("kind", ["web chat", "satellite", "missing"])
    async def test_a_session_that_agent_send_did_not_start_is_refused(
        self, instance, runtime, kind,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        if kind == "web chat":
            # The person's own session of the web chat.
            session_id = "web-1"
            await instance.engine.sessions.get_or_create(
                session_id, source="web", actor=alice_actor(), origin=Origin(TRIGGER_CHAT),
            )
        elif kind == "satellite":
            await instance.result(alice, sid, "task_list", {})
            session_id = f"external:claude-code:{ALICE}:1"
            assert await instance.db.get_session(session_id) is not None
        else:
            session_id = "no-such-session"

        for name, args in (
            (AGENT_SESSION, {"session_id": session_id}),
            (AGENT_SEND, {"session_id": session_id, "message": "hello"}),
        ):
            refused = await instance.result(alice, sid, name, args)
            assert refused["isError"] is True
            assert refused["content"][0]["text"] == NOT_FOUND.format(session_id=session_id)
        assert runtime.turns == []


def alice_actor():
    from nerve.identity import ACTOR_KIND_HUMAN, Actor

    return Actor(actor_id=ALICE, kind=ACTOR_KIND_HUMAN, display_name="Alice")


# --------------------------------------------------------------------------- #
#  agent_session                                                               #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestAgentSession:
    async def test_the_wait_ends_at_wait_seconds(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.gate = asyncio.Event()
        sent = await _send(instance, alice, sid, "slow")

        started = time.monotonic()
        state = await _read(instance, alice, sid, sent["session_id"], wait=0.5)
        waited = time.monotonic() - started

        assert state["status"] == "running"
        assert 0.4 <= waited < 3
        runtime.gate.set()
        await _settle(instance, sent["session_id"])

    @pytest.mark.parametrize("wait", [-1, 46])
    async def test_a_wait_outside_0_to_45_is_refused(self, instance, runtime, wait):
        alice = instance.person()
        sid = await instance.connect(alice)
        sent = await _send(instance, alice, sid, "hello")

        refused = await instance.result(alice, sid, AGENT_SESSION, {
            "session_id": sent["session_id"], "wait_seconds": wait,
        })

        assert refused["isError"] is True
        assert "Invalid arguments" in refused["content"][0]["text"]
        await _settle(instance, sent["session_id"])

    async def test_a_failed_turn_has_its_error(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.fail = "the model is not available"

        sent = await _send(instance, alice, sid, "hello")
        state = await _read(instance, alice, sid, sent["session_id"])

        assert state["status"] == "failed"
        assert "the model is not available" in state["error"]

    async def test_a_long_answer_is_cut(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.answer = "x" * (ANSWER_MAX_CHARS + 500)

        sent = await _send(instance, alice, sid, "write a lot")
        state = await _read(instance, alice, sid, sent["session_id"])

        assert state["status"] == "done"
        assert len(state["answer"]) == ANSWER_MAX_CHARS
        assert state["answer_truncated"] is True


# --------------------------------------------------------------------------- #
#  Questions of the agent                                                      #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestQuestions:
    async def test_an_ask_user_question_takes_the_message_as_its_answer(
        self, instance, runtime,
    ):
        engine = instance.engine
        engine.set_notification_service(NotificationService(engine.config, instance.db, engine))
        alice = instance.person()
        sid = await instance.connect(alice)
        sent = await _send(instance, alice, sid, "deploy it")
        session_id = sent["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        await instance.db.create_notification(
            "n-1", session_id, "question", "Which region?", body="Pick one.",
            options=["eu", "us"],
        )

        waiting = await _read(instance, alice, sid, session_id, wait=0)
        answered = await _send(instance, alice, sid, "eu", session_id)
        state = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert waiting["status"] == "waiting_for_answer"
        assert waiting["question"] == {
            "tool": "ask_user", "kind": "question", "text": "Which region?\n\nPick one.",
            "truncated": False, "options": ["eu", "us"],
        }
        assert answered == {"session_id": session_id, "status": "running"}
        notification = await instance.db.get_notification("n-1")
        assert notification["status"] == "answered"
        assert notification["answered_by"] == "mcp"
        assert notification["answered_by_actor_id"] == ALICE
        assert state["status"] == "done"
        # The answer reaches the session as the web UI's answer does.
        assert "[Answer to: Which region?]\n\neu" in runtime.turns[-1]

    async def test_a_form_that_waits_is_closed_by_a_message(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        sent = await _send(instance, alice, sid, "set it up")
        session_id = sent["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        hub = interactive.get_handler(session_id)
        assert hub is not None and hub.interactive_capable
        form = asyncio.create_task(hub.request_interaction(
            "ask_form", {"questions": [{"id": "name", "kind": "text", "label": "Name"}]},
        ))
        for _ in range(200):
            if hub.has_pending:
                break
            await asyncio.sleep(0.01)

        waiting = await _read(instance, alice, sid, session_id, wait=0)
        await _send(instance, alice, sid, "Call it demo", session_id)
        outcome = await asyncio.wait_for(form, 5)
        state = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert waiting["status"] == "waiting_for_answer"
        assert waiting["question"]["tool"] == "ask_form"
        assert waiting["question"]["kind"] == "form"
        assert json.loads(waiting["question"]["text"])["questions"][0]["id"] == "name"
        assert outcome.denied and outcome.message == ANSWERED_WITH_MESSAGE
        assert state["status"] == "done"
        assert "Call it demo" in runtime.turns[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("handler", ["send", "session"])
async def test_the_handlers_refuse_a_caller_that_is_not_a_person(instance, handler):
    """Defense in depth: only a person's request reaches these handlers, and
    each handler checks it again."""
    from nerve.agent.tools import ToolContext
    from nerve.mcp_server.handoff import (
        ONLY_FOR_A_PERSON,
        agent_send_handler,
        agent_session_handler,
    )

    ctx = ToolContext(
        session_id="any", db=instance.db, engine=instance.engine,
        actor=instance.db.system_actor,
    )
    if handler == "send":
        result = await agent_send_handler(ctx, {"message": "hello"})
    else:
        result = await agent_session_handler(ctx, {"session_id": "any"})

    assert result.is_error is True
    assert result.content[0]["text"] == ONLY_FOR_A_PERSON
    assert await instance.db.list_sessions(limit=50) == []


@pytest.mark.asyncio
async def test_each_turn_of_agent_send_is_kept_until_it_ends(instance, runtime):
    """A second message to the session replaces its latest turn; the first
    one, which waits or runs, is still held, so the loop does not drop it."""
    from nerve.mcp_server import handoff

    alice = instance.person()
    sid = await instance.connect(alice)
    runtime.gate = asyncio.Event()
    first = await _send(instance, alice, sid, "first")
    await _send(instance, alice, sid, "second", first["session_id"])

    tasks = list(handoff._runs[first["session_id"]])
    assert len(tasks) == 2
    runtime.gate.set()
    await asyncio.wait_for(asyncio.gather(*tasks), 5)
    assert first["session_id"] not in handoff._runs


# --------------------------------------------------------------------------- #
#  How a turn ended, also after a restart                                      #
# --------------------------------------------------------------------------- #


async def _state_after_restart(instance, session_id: str) -> dict:
    """agent_session's answer from a new engine on the same database, with
    nothing of this process's memory: the state a restarted runtime reads."""
    from nerve.agent.engine import AgentEngine
    from nerve.mcp_server import handoff

    assert session_id not in handoff._runs
    engine = AgentEngine(instance.engine.config, instance.db)
    row = await instance.db.get_session(session_id)
    return await handoff.session_state(engine, row, session_id)


@pytest.mark.asyncio
class TestOutcomes:
    async def test_a_failed_turn_reads_as_failed_after_a_restart(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.fail = "the model is not available"
        sent = await _send(instance, alice, sid, "hello")
        await _read(instance, alice, sid, sent["session_id"])

        state = await _state_after_restart(instance, sent["session_id"])

        assert state["status"] == "failed"
        assert "the model is not available" in state["error"]
        events = await instance.db.get_session_events(
            sent["session_id"], event_type="agent_send_turn",
        )
        # Records when the turn starts and stores its message, and when it ends.
        assert sorted(e["details"]["status"] for e in events) == ["failed", "running", "running"]

    async def test_a_later_turn_makes_an_old_failure_old(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.fail = "the model is not available"
        sent = await _send(instance, alice, sid, "hello")
        await _read(instance, alice, sid, sent["session_id"])
        runtime.fail = None
        # The person continues in the web chat.
        await instance.engine.run(
            sent["session_id"], "again", source="web", channel="web", actor=alice_actor(),
        )

        state = await _state_after_restart(instance, sent["session_id"])

        assert state["status"] == "done"
        assert state["answer"] == "Hello from the agent"

    async def test_a_queued_message_that_the_person_cancels_is_not_done(
        self, instance, runtime,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.gate = asyncio.Event()
        first = await _send(instance, alice, sid, "first")
        session_id = first["session_id"]
        await asyncio.wait_for(runtime.started.wait(), 5)
        await _send(instance, alice, sid, "second", session_id)
        for _ in range(200):
            if instance.engine.queue_view(session_id):
                break
            await asyncio.sleep(0.01)
        [queued] = instance.engine.queue_view(session_id)

        # The person cancels it in the web chat's queue; then the first turn ends.
        instance.engine.cancel_queued_turn(session_id, queued["queue_id"], actor=alice_actor())
        runtime.gate.set()
        state = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert len(runtime.turns) == 1
        assert state["status"] == "failed"
        assert "cancelled while queued" in state["error"]
        # The first turn's answer is the last answer.
        assert state["answer"] == "Hello from the agent"
        assert (await _state_after_restart(instance, session_id))["status"] == "failed"

    async def test_a_turn_that_a_stop_of_the_gateway_ends_is_recorded(
        self, instance, runtime,
    ):
        from nerve.mcp_server import handoff

        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.gate = asyncio.Event()
        sent = await _send(instance, alice, sid, "slow")
        await asyncio.wait_for(runtime.started.wait(), 5)
        [task] = handoff._runs[sent["session_id"]]

        # The engine ends the turn as interrupted, or the cancel reaches
        # agent_send's own wait: either way the turn is recorded.
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        await _settle(instance, sent["session_id"])

        state = await _state_after_restart(instance, sent["session_id"])
        assert state["status"] == "failed"
        assert "interrupted" in state["error"]

    async def test_a_queued_message_that_a_stop_of_the_gateway_cancels_is_recorded(
        self, instance, runtime,
    ):
        from nerve.mcp_server import handoff

        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.gate = asyncio.Event()
        first = await _send(instance, alice, sid, "first")
        session_id = first["session_id"]
        await asyncio.wait_for(runtime.started.wait(), 5)
        [running] = handoff._runs[session_id]
        await _send(instance, alice, sid, "second", session_id)
        for _ in range(200):
            if instance.engine.queue_view(session_id):
                break
            await asyncio.sleep(0.01)
        [queued] = handoff._runs[session_id] - {running}

        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(queued, 5)
        runtime.gate.set()
        await _settle(instance, session_id)

        events = await instance.db.get_session_events(session_id, event_type="agent_send_turn")
        # The queued run never stored its message: one running record.
        assert sorted(e["details"]["status"] for e in events) == [
            "completed", "interrupted", "running", "running", "running",
        ]
        state = await _state_after_restart(instance, session_id)
        assert state["status"] == "failed"
        assert state["error"] == "turn interrupted: stopped"

    async def _crash(self, instance, *, stored: bool) -> str:
        """A session whose second message was lost in a crash: the run left
        its running record, and, when the turn had stored its user message,
        the second running record with that message."""
        from nerve.mcp_server import handoff

        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "deploy")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        sent_at = "2999-01-01T00:00:00+00:00"
        await handoff._record(instance.db, session_id, sent_at, handoff.RUNNING)
        if stored:
            own = await instance.db.add_message(session_id, "user", "deploy", actor=alice_actor())
            await handoff._record(
                instance.db, session_id, sent_at, handoff.RUNNING, own_message_id=own,
            )
        return session_id

    @pytest.mark.parametrize("stored", [True, False], ids=["while-it-ran", "while-it-waited"])
    async def test_a_turn_that_the_process_did_not_finish_reads_as_interrupted(
        self, instance, runtime, stored,
    ):
        """The process ends during the turn (a crash). A new process reads
        its records."""
        session_id = await self._crash(instance, stored=stored)

        state = await _state_after_restart(instance, session_id)

        assert state["status"] == "failed"
        assert state["error"] == "turn interrupted: the agent restarted during the turn"

    @pytest.mark.parametrize("stored", [True, False], ids=["while-it-ran", "while-it-waited"])
    async def test_a_later_turn_after_the_restart_takes_the_place_of_the_record(
        self, instance, runtime, stored,
    ):
        """Also a retry with the same text: only the turn's own stored
        message is not a later turn."""
        session_id = await self._crash(instance, stored=stored)
        runtime.answer = "deployed"
        # After the restart, the person sends the same text in the web chat.
        await instance.engine.run(
            session_id, "deploy", source="web", channel="web", actor=alice_actor(),
        )

        state = await _state_after_restart(instance, session_id)

        assert state["status"] == "done"
        assert state["answer"] == "deployed"

    async def test_a_run_records_its_own_user_message(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        sent = await _send(instance, alice, sid, "hello")
        await _read(instance, alice, sid, sent["session_id"])
        await _settle(instance, sent["session_id"])

        [message] = [m for m in await instance.db.get_messages(sent["session_id"])
                     if m["role"] == "user"]
        events = await instance.db.get_session_events(
            sent["session_id"], event_type="agent_send_turn",
        )
        assert [e["details"].get("own_message_id") for e in events
                if e["details"]["status"] == "running"
                and "own_message_id" in e["details"]] == [message["id"]]

    async def test_a_live_turn_with_its_running_record_reads_as_running(
        self, instance, runtime,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.gate = asyncio.Event()
        sent = await _send(instance, alice, sid, "slow")
        await asyncio.wait_for(runtime.started.wait(), 5)

        state = await _read(instance, alice, sid, sent["session_id"], wait=0)

        assert state["status"] == "running"
        runtime.gate.set()
        assert (await _read(instance, alice, sid, sent["session_id"]))["status"] == "done"
        await _settle(instance, sent["session_id"])


def test_the_end_record_of_a_message_takes_the_place_of_its_running_record():
    from nerve.mcp_server.handoff import _latest_record

    running = {"status": "running", "sent_at": "2026-01-01T00:00:02+00:00"}
    stored = {**running, "own_message_id": 7}
    ended = {"status": "failed", "sent_at": "2026-01-01T00:00:02+00:00"}
    older = {"status": "completed", "sent_at": "2026-01-01T00:00:01+00:00"}

    assert _latest_record([running, stored, ended, older]) is ended
    assert _latest_record([older, running, stored]) is stored
    assert _latest_record([older, running]) is running
    assert _latest_record([]) is None

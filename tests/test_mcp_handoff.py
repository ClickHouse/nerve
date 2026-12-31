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
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock, ToolUseBlock

from nerve import notes
from nerve.agent import interactive
from nerve.agent.backends.claude import translate_message
from nerve.agent.backends.events import TurnCompleted
from nerve.agent.streaming import broadcaster
from nerve.agent.tools import build_default_registry
from nerve.agent.turn_records import TURN_EVENT, TurnRecord
from nerve.mcp_server.handoff import (
    AGENT_SEND,
    AGENT_SESSION,
    ANSWER_MAX_CHARS,
    ANSWERED_WITH_MESSAGE,
    NOT_FOUND,
)
from nerve.notifications.service import NotificationService
from nerve.session_origin import TRIGGER_CHAT, TRIGGER_EXTERNAL, Origin, cron_origin
from tests.test_mcp_person_calls import (  # noqa: F401 (fixtures)
    ALICE,
    BOB,
    _no_process_verifier,
    _satellite,
    _system,
    external,
    instance,
    local_instance,
)
from tests.test_turn_outcomes import _auto_batch, _IdleClient

HANDOFF = {AGENT_SEND, AGENT_SESSION}


class _Runtime:
    """The runtime client of every session: answers each turn with
    ``answer``, waits for ``gate`` first, and fails when ``fail`` is set.
    With ``crash``, it sends a tool call and then loses the connection."""

    model = "claude-test"

    def __init__(self) -> None:
        self.turns: list[str] = []
        self.answer = "Hello from the agent"
        self.gate: asyncio.Event | None = None
        self.fail: str | None = None
        self.crash: str | None = None
        self.started = asyncio.Event()

    async def start_turn(self, turn):
        self.turns.append(turn.text)
        self.started.set()

    async def receive_turn(self):
        if self.gate is not None:
            await self.gate.wait()
        if self.crash:
            call = AssistantMessage(content=[ToolUseBlock(
                id="tool-1", name="Bash", input={"command": "ls"},
            )], model="claude-test")
            for event in translate_message(call):
                yield event
            raise RuntimeError(self.crash)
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


async def _send(instance, person, sid, message, session_id=None, key=None) -> dict:
    args = {"message": message}
    if session_id:
        args["session_id"] = session_id
    if key is not None:
        args["idempotency_key"] = key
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
    # The registry of the in-process tools of a session.
    names = {spec.name for spec in build_default_registry().list(include_hoa=True)}
    assert not HANDOFF & names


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

    @pytest.mark.parametrize("named", [[], [AGENT_SEND], [AGENT_SESSION]])
    async def test_a_person_gets_only_the_named_ones(self, instance, named):
        alice = instance.person(tools=["task_list", *named])
        sid = await instance.connect(alice)

        assert await instance.tool_names(alice, sid) == {"task_list", *named}
        for name in sorted(HANDOFF - set(named)):
            refused = await instance.result(alice, sid, name, {"message": "hi", "session_id": "s"})
            assert refused["isError"] is True
            assert refused["content"][0]["text"] == f"Unknown tool: {name!r}"
        assert await instance.db.list_sessions(limit=50) == []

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
        alice = instance.person(client="claude-code")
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
class TestIdempotencyKey:
    async def test_a_repeat_into_a_continued_session_runs_once(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        sent = await _send(instance, alice, sid, "deploy", session_id, key="k-1")
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        again = await _send(instance, alice, sid, "deploy", session_id, key="k-1")
        await _settle(instance, session_id)

        assert sent == {"session_id": session_id, "status": "running"}
        assert again == {"session_id": session_id, "status": "done"}
        assert len(runtime.turns) == 2
        users = [m for m in await instance.db.get_messages(session_id) if m["role"] == "user"]
        assert len(users) == 2

    async def test_a_repeat_while_the_message_runs_runs_once(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        runtime.gate = asyncio.Event()

        await _send(instance, alice, sid, "deploy", session_id, key="k-2")
        await asyncio.wait_for(_turns(runtime, 2), 5)
        again = await _send(instance, alice, sid, "deploy", session_id, key="k-2")
        runtime.gate.set()
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert again == {"session_id": session_id, "status": "running"}
        assert len(runtime.turns) == 2

    async def test_a_repeat_without_session_id_uses_the_session_of_the_key(
        self, instance, runtime,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)

        sent = await _send(instance, alice, sid, "summarize", key="k-3")
        await _read(instance, alice, sid, sent["session_id"])
        await _settle(instance, sent["session_id"])
        again = await _send(instance, alice, sid, "summarize", key="k-3")

        assert again == {"session_id": sent["session_id"], "status": "done"}
        assert len(runtime.turns) == 1
        assert await _chat_sessions(instance) == [sent["session_id"]]
        session = await instance.db.get_session(sent["session_id"])
        assert json.loads(session["origin_detail"])["idempotency_key"] == "k-3"

    async def test_two_sends_of_one_key_at_once_make_one_session(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)

        both = await asyncio.gather(
            _send(instance, alice, sid, "summarize", key="k-4"),
            _send(instance, alice, sid, "summarize", key="k-4"),
        )
        session_id = both[0]["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert {b["session_id"] for b in both} == {session_id}
        assert len(runtime.turns) == 1

    async def test_the_key_of_another_person_does_not_match(self, instance, runtime):
        alice, bob = instance.person(), instance.person(BOB, "Bob")
        alice_sid = await instance.connect(alice)
        bob_sid = await instance.connect(bob)

        mine = await _send(instance, alice, alice_sid, "summarize", key="k-5")
        await _read(instance, alice, alice_sid, mine["session_id"])
        theirs = await _send(instance, bob, bob_sid, "summarize", key="k-5")
        await _read(instance, bob, bob_sid, theirs["session_id"])

        assert theirs["session_id"] != mine["session_id"]
        assert (await instance.db.get_session(theirs["session_id"]))["created_by_actor_id"] == BOB
        assert len(runtime.turns) == 2

    async def test_another_key_or_no_key_runs_again(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)

        first = await _send(instance, alice, sid, "summarize", key="k-6")
        await _read(instance, alice, sid, first["session_id"])
        other = await _send(instance, alice, sid, "summarize", key="k-7")
        await _read(instance, alice, sid, other["session_id"])
        session_id = first["session_id"]
        for _ in range(2):
            await _send(instance, alice, sid, "again", session_id)
            await _read(instance, alice, sid, session_id)
            await _settle(instance, session_id)

        assert other["session_id"] != first["session_id"]
        assert len(runtime.turns) == 4

    @pytest.mark.parametrize("how", ["message", "answer"])
    async def test_the_same_key_of_two_persons_in_one_session_runs_both(
        self, instance, runtime, how,
    ):
        """Two members of a shared session choose the same key, each for a
        message of their own (or an answer to an ask_user question): each
        message runs."""
        engine = instance.engine
        engine.set_notification_service(NotificationService(engine.config, instance.db, engine))
        alice, bob = instance.person(), instance.person(BOB, "Bob")
        alice_sid = await instance.connect(alice)
        bob_sid = await instance.connect(bob)
        first = await _send(instance, alice, alice_sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, alice_sid, session_id)
        await _settle(instance, session_id)

        mine = await _send(instance, alice, alice_sid, "deploy eu", session_id, key="msg-1")
        await _read(instance, alice, alice_sid, session_id)
        await _settle(instance, session_id)
        if how == "answer":
            await instance.db.create_notification(
                "n-4", session_id, "question", "Which region?", options=["eu", "us"],
            )
        theirs = await _send(instance, bob, bob_sid, "deploy us", session_id, key="msg-1")
        await _read(instance, bob, bob_sid, session_id)
        await _settle(instance, session_id)

        assert mine == theirs == {"session_id": session_id, "status": "running"}
        assert len(runtime.turns) == 3
        assert "deploy eu" in runtime.turns[1] and "deploy us" in runtime.turns[2]
        if how == "answer":
            assert (await instance.db.get_notification("n-4"))["answered_by_actor_id"] == BOB
        # A repeat of each person's key still runs nothing.
        for person, sid, text in ((alice, alice_sid, "deploy eu"), (bob, bob_sid, "deploy us")):
            again = await _send(instance, person, sid, text, session_id, key="msg-1")
            assert again == {"session_id": session_id, "status": "done"}
        await _settle(instance, session_id)
        assert len(runtime.turns) == 3

    async def test_an_answer_with_a_key_is_taken_once(self, instance, runtime):
        engine = instance.engine
        engine.set_notification_service(NotificationService(engine.config, instance.db, engine))
        alice = instance.person()
        sid = await instance.connect(alice)
        sent = await _send(instance, alice, sid, "deploy it")
        session_id = sent["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        await instance.db.create_notification(
            "n-2", session_id, "question", "Which region?", options=["eu", "us"],
        )

        await _send(instance, alice, sid, "eu", session_id, key="k-8")
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        again = await _send(instance, alice, sid, "eu", session_id, key="k-8")
        await _settle(instance, session_id)

        assert again == {"session_id": session_id, "status": "done"}
        assert len(runtime.turns) == 2

    @pytest.mark.parametrize("key", ["", "a b", "x" * 129, "k/1", "k-1\n", "clé"])
    async def test_a_key_of_another_form_is_refused(self, instance, runtime, key):
        """The schema refuses each form; the handler checks again (a pattern
        with ``$`` lets a trailing newline through in Python)."""
        alice = instance.person()
        sid = await instance.connect(alice)

        result = await instance.result(alice, sid, AGENT_SEND, {
            "message": "hello", "idempotency_key": key,
        })

        assert result["isError"] is True
        assert await _chat_sessions(instance) == []
        assert runtime.turns == []


@pytest.mark.asyncio
class TestATurnThatHasNotStarted:
    """agent_send gave the session a message, and its turn has no record yet:
    agent_session never reads the turn before it as the answer."""

    async def _question(self, instance) -> tuple:
        engine = instance.engine
        service = NotificationService(engine.config, instance.db, engine)
        engine.set_notification_service(service)
        alice = instance.person()
        sid = await instance.connect(alice)
        sent = await _send(instance, alice, sid, "deploy it")
        session_id = sent["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        await instance.db.create_notification(
            "n-3", session_id, "question", "Which region?", options=["eu", "us"],
        )
        return service, alice, sid, session_id

    @staticmethod
    def _hold_the_answer(monkeypatch, service) -> asyncio.Event:
        """The turn of an answer starts only when the event is set."""
        go_on = asyncio.Event()
        dispatch = service._dispatch_into_session

        def _later(*args, **kwargs):
            async def _run():
                await go_on.wait()
                dispatch(*args, **kwargs)

            asyncio.get_running_loop().create_task(_run())

        monkeypatch.setattr(service, "_dispatch_into_session", _later)
        return go_on

    async def test_an_answer_whose_turn_has_not_started_reads_as_running(
        self, instance, runtime, monkeypatch,
    ):
        service, alice, sid, session_id = await self._question(instance)
        go_on = self._hold_the_answer(monkeypatch, service)
        runtime.answer = "eu it is"

        await _send(instance, alice, sid, "eu", session_id)
        at_once = await _read(instance, alice, sid, session_id, wait=0)
        # agent_session waits for the turn that is about to start.
        reading = asyncio.create_task(_read(instance, alice, sid, session_id, wait=10))
        await asyncio.sleep(0.3)
        go_on.set()
        done = await asyncio.wait_for(reading, 10)
        await _settle(instance, session_id)

        assert at_once["status"] == "running"
        assert done["status"] == "done"
        assert done["answer"] == "eu it is"

    async def test_a_turn_without_a_message_does_not_end_the_wait(
        self, instance, runtime, monkeypatch,
    ):
        """Between the delivery of the answer and its turn, the runtime runs
        a turn by itself: that turn is not the answer's."""
        service, alice, sid, session_id = await self._question(instance)
        go_on = self._hold_the_answer(monkeypatch, service)
        runtime.answer = "eu it is"

        await _send(instance, alice, sid, "eu", session_id)
        await instance.engine._drain_pending_messages(
            session_id, _IdleClient(_auto_batch(TurnCompleted())), "web", None,
            manage_framing=True,
        )
        between = await _read(instance, alice, sid, session_id, wait=0)
        go_on.set()
        done = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert between["status"] == "running"
        assert done["status"] == "done"
        assert done["answer"] == "eu it is"

    async def test_a_repeat_of_the_answer_reads_as_running(self, instance, runtime, monkeypatch):
        service, alice, sid, session_id = await self._question(instance)
        go_on = self._hold_the_answer(monkeypatch, service)

        await _send(instance, alice, sid, "eu", session_id, key="k-9")
        again = await _send(instance, alice, sid, "eu", session_id, key="k-9")
        go_on.set()
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert again == {"session_id": session_id, "status": "running"}
        assert len(runtime.turns) == 2

    async def test_an_answer_runs_as_a_turn_of_its_own(self, instance, runtime, monkeypatch):
        """Never as a steered message of a turn that runs: agent_send reports
        the turn of the answer, the first run of a message after its
        delivery."""
        service, alice, sid, session_id = await self._question(instance)
        sent: list[dict] = []
        dispatch = service._dispatch_into_session

        def _recorded(*args, **kwargs):
            sent.append(kwargs)
            dispatch(*args, **kwargs)

        monkeypatch.setattr(service, "_dispatch_into_session", _recorded)

        await _send(instance, alice, sid, "eu", session_id)
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert [kwargs["steer"] for kwargs in sent] == [False]

    async def test_an_answer_whose_turn_never_starts_fails_after_a_restart(
        self, instance, runtime, monkeypatch,
    ):
        """The process ends before the turn of the answer starts. While it
        runs, the turn is about to start."""
        service, alice, sid, session_id = await self._question(instance)
        monkeypatch.setattr(service, "_dispatch_into_session", lambda *a, **k: None)

        await _send(instance, alice, sid, "eu", session_id)
        within = await _state_now(instance, session_id)
        after = await _state_after_restart(instance, session_id)

        assert within["status"] == "running"
        assert after["status"] == "failed"
        assert after["error"] == (
            "turn interrupted: the message started no turn: the agent restarted, "
            "or it could not start the turn"
        )

    async def test_a_message_whose_turn_never_starts_fails_after_a_restart(
        self, instance, runtime, monkeypatch,
    ):
        from nerve.mcp_server import handoff

        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        def _lost(*args, **kwargs):
            task = asyncio.get_running_loop().create_task(asyncio.sleep(0))
            return task

        monkeypatch.setattr(handoff, "_start", _lost)
        await _send(instance, alice, sid, "deploy", session_id)
        await asyncio.sleep(0.01)
        within = await _state_now(instance, session_id)
        after = await _state_after_restart(instance, session_id)

        assert within["status"] == "running"
        assert after["status"] == "failed"
        assert "the message started no turn" in after["error"]

    async def test_an_answer_refused_after_the_delivery_reads_as_failed(
        self, instance, runtime, monkeypatch,
    ):
        """A drain refuses the answer: agent_send says so, and agent_session
        reads the refusal, never a turn that is about to start. The question
        stays open, so it waits for the person's answer first."""
        service, alice, sid, session_id = await self._question(instance)

        async def _refused(*args, **kwargs):
            raise RuntimeError("Nerve is restarting")

        monkeypatch.setattr(service, "handle_answer", _refused)

        result = await instance.result(alice, sid, AGENT_SEND, {
            "message": "eu", "session_id": session_id,
        })
        open_question = await _read(instance, alice, sid, session_id, wait=0)
        assert await instance.db.expire_notification("n-3")
        state = await _read(instance, alice, sid, session_id, wait=0)

        assert result["isError"] is True
        assert result["content"][0]["text"] == "The answer was not taken: Nerve is restarting"
        assert open_question["status"] == "waiting_for_answer"
        assert state["status"] == "failed"
        assert state["error"] == "turn failed: The answer was not taken: Nerve is restarting"

    async def test_an_answer_that_a_closed_session_does_not_run_reads_as_failed(
        self, instance, runtime, monkeypatch,
    ):
        """The session is archived while the answer goes in: the answer is
        stored, and no turn runs."""
        from nerve.mcp_server import handoff

        service, alice, sid, session_id = await self._question(instance)
        answer = service.handle_answer

        async def _archived_meanwhile(*args, **kwargs):
            await instance.db.update_session_fields(session_id, {"status": "archived"})
            return await answer(*args, **kwargs)

        monkeypatch.setattr(service, "handle_answer", _archived_meanwhile)

        sent = await _send(instance, alice, sid, "eu", session_id)
        state = await _read(instance, alice, sid, session_id, wait=0)

        assert sent == {"session_id": session_id, "status": "failed"}
        assert state["status"] == "failed"
        assert state["error"] == f"turn failed: {handoff.ANSWER_NOT_RUN}"
        assert len(runtime.turns) == 1

    @pytest.mark.parametrize("how", ["raises", "drops"])
    async def test_a_run_that_ends_before_its_record_reads_as_failed(
        self, instance, runtime, monkeypatch, how,
    ):
        """run_turn ends before the engine wrote a turn record (a raise
        before its record, or a dropped repeat): no running for the life of
        the process."""
        from nerve.agent.engine import TurnOutcome, TurnResult

        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        async def _early(*args, **kwargs):
            if how == "raises":
                raise RuntimeError("no turn for this message")
            return TurnResult("", TurnOutcome("interrupted", "dropped as a repeated message"))

        monkeypatch.setattr(instance.engine, "run_turn", _early)

        await _send(instance, alice, sid, "deploy", session_id)
        state = await _read(instance, alice, sid, session_id, wait=5)

        assert state["status"] == "failed"
        assert state["error"] == (
            "turn failed: no turn for this message" if how == "raises"
            else "turn interrupted: dropped as a repeated message"
        )
        assert len(runtime.turns) == 1

    async def test_a_turn_after_the_delivery_ends_the_wait(self, instance, runtime, monkeypatch):
        """Also two sends of one key at once leave no delivery without a
        turn: the second one is a repeat."""
        from nerve.mcp_server import handoff

        alice = instance.person()
        sid = await instance.connect(alice)
        both = await asyncio.gather(
            _send(instance, alice, sid, "summarize", key="k-10"),
            _send(instance, alice, sid, "summarize", key="k-10"),
        )
        session_id = both[0]["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        state = await _state_after_restart(instance, session_id)

        assert state["status"] == "done"
        deliveries = await instance.db.get_session_events(
            session_id, event_type=handoff.DELIVERY_EVENT,
        )
        assert len(deliveries) == 1
        assert deliveries[0]["actor_id"] == ALICE


async def _time(instance, table: str, row_id: int, created_at: str) -> None:
    """Give a row another time, as a clock that steps back does."""
    await instance.db._write(
        f"UPDATE {table} SET created_at = ? WHERE id = ?", (created_at, row_id),
    )


@pytest.mark.asyncio
class TestOrderByWriting:
    """The records are read in the order in which they were written (their
    ID), never by their time: two rows can have the same time, and the clock
    can step back."""

    @pytest.mark.parametrize("clock", ["equal", "stepped-back"])
    async def test_a_newer_delivery_with_an_older_time_still_waits(
        self, instance, runtime, clock,
    ):
        from nerve.mcp_server import handoff

        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        [old] = await instance.db.latest_session_events(
            session_id, event_type=handoff.DELIVERY_EVENT,
        )
        # The next message: its delivery is written, its turn not yet.
        await instance.db.log_session_event(session_id, handoff.DELIVERY_EVENT)
        [new, _old] = await instance.db.latest_session_events(
            session_id, event_type=handoff.DELIVERY_EVENT,
        )
        turns = await instance.db.latest_session_events(session_id, event_type=TURN_EVENT)
        earlier = old["created_at"] if clock == "equal" else "2000-01-01T00:00:00+00:00"
        await _time(instance, "session_events", new["id"], earlier)
        for turn in turns:
            await _time(instance, "session_events", turn["id"], old["created_at"])

        state = await _state_now(instance, session_id)

        assert state["status"] == "running"

    @pytest.mark.parametrize("clock", ["equal", "stepped-back"])
    async def test_the_latest_turn_is_the_one_written_last(
        self, instance, runtime, monkeypatch, clock,
    ):
        """Also when only the newest records are read."""
        from nerve.agent import turn_records

        alice = instance.person()
        sid = await instance.connect(alice)
        runtime.fail = "the model is not available"
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        runtime.fail = None
        await _send(instance, alice, sid, "again", session_id)
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        rows = await instance.db.latest_session_events(session_id, event_type=TURN_EVENT)
        oldest = rows[-1]["created_at"]
        for row in rows[:2]:   # the records of the second turn, which completed
            await _time(
                instance, "session_events", row["id"],
                oldest if clock == "equal" else "2000-01-01T00:00:00+00:00",
            )
        monkeypatch.setattr(turn_records, "_LATEST_READ", 2)

        state = await _state_now(instance, session_id)

        assert state["status"] == "done"

    async def test_the_answer_is_the_message_stored_last(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        runtime.answer = "the second answer"
        await _send(instance, alice, sid, "again", session_id)
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        messages = await instance.db.get_messages(session_id)
        last = [m for m in messages if m["role"] == "assistant"][-1]
        await _time(instance, "messages", last["id"], "2000-01-01T00:00:00+00:00")

        state = await _state_now(instance, session_id)

        assert state["answer"] == "the second answer"

    async def test_the_runtime_error_is_the_error_event_written_last(self, instance, runtime):
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        await instance.db.log_session_event(session_id, "error", {"error": "the first error"})
        await instance.db.log_session_event(session_id, "error", {"error": "the last error"})
        [last, _first] = await instance.db.latest_session_events(
            session_id, event_type="error", limit=2,
        )
        await _time(instance, "session_events", last["id"], "2000-01-01T00:00:00+00:00")
        await instance.db.update_session_fields(session_id, {"status": "error"})

        state = await _state_now(instance, session_id)

        assert state["status"] == "failed"
        assert state["error"] == "the last error"


async def _chat_sessions(instance) -> list[str]:
    """The sessions of the web chat (agent_send's), not the satellite session."""
    return [r["id"] for r in await instance.db.list_sessions(limit=50) if r["source"] == "web"]


async def _turns(runtime, n: int) -> None:
    while len(runtime.turns) < n:
        await asyncio.sleep(0.01)


async def _session_of(instance, kind: str) -> str:
    """A session that agent_send did not start, as the web UI, the scheduler
    and the MCP endpoint make them: ``web chat`` (Alice's, in the web UI),
    ``other person`` (Bob's, in the web UI), ``cron`` (a run of a cron job)
    or ``satellite`` (Alice's satellite session of her MCP client)."""
    if kind == "satellite":
        await instance.result(instance.person(), None, "task_list", {})
        return _satellite()
    if kind == "cron":
        session_id = "cron:daily-digest:20261214T0700"
        await instance.engine.sessions.get_or_create(
            session_id, source="cron", actor=instance.db.system_actor,
            origin=cron_origin("daily-digest"),
        )
        return session_id
    session_id = "web-1" if kind == "web chat" else "web-2"
    owner = _creator(instance, kind)
    # The person signed in to the web UI before.
    await instance.db.ensure_external_actor(owner.actor_id, owner.display_name)
    await instance.engine.sessions.get_or_create(
        session_id, source="web", actor=owner, origin=Origin(TRIGGER_CHAT),
    )
    return session_id


@pytest.mark.asyncio
class TestWhichSessions:
    """The tools accept each session that the web chat accepts: each one
    that exists, of each source and of each creator."""

    @pytest.mark.parametrize("kind", ["web chat", "other person", "cron", "satellite"])
    async def test_a_session_that_agent_send_did_not_start_continues(
        self, instance, runtime, kind,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        session_id = await _session_of(instance, kind)
        runtime.answer = "continued"

        sent = await _send(instance, alice, sid, "carry on", session_id)
        state = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert sent == {"session_id": session_id, "status": "running"}
        assert state["status"] == "done"
        assert state["answer"] == "continued"
        assert len(runtime.turns) == 1 and "carry on" in runtime.turns[0]
        [message] = [m for m in await instance.db.get_messages(session_id) if m["role"] == "user"]
        assert message["actor_id"] == ALICE
        # The session keeps its creator and its origin.
        session = await instance.db.get_session(session_id)
        assert session["created_by_actor_id"] == _creator(instance, kind).actor_id
        assert "tool" not in json.loads(session["origin_detail"] or "{}")

    async def test_another_persons_agent_send_session_continues(self, instance, runtime):
        alice, bob = instance.person(), instance.person(BOB, "Bob")
        alice_sid = await instance.connect(alice)
        bob_sid = await instance.connect(bob)
        sent = await _send(instance, alice, alice_sid, "mine")
        session_id = sent["session_id"]
        await _read(instance, alice, alice_sid, session_id)
        await _settle(instance, session_id)
        runtime.answer = "for Bob"

        again = await _send(instance, bob, bob_sid, "and mine", session_id)
        state = await _read(instance, bob, bob_sid, session_id)
        await _settle(instance, session_id)

        assert again == {"session_id": session_id, "status": "running"}
        assert state["status"] == "done" and state["answer"] == "for Bob"
        users = [m for m in await instance.db.get_messages(session_id) if m["role"] == "user"]
        assert [m["actor_id"] for m in users] == [ALICE, BOB]
        assert (await instance.db.get_session(session_id))["created_by_actor_id"] == ALICE

    @pytest.mark.parametrize("kind", ["web chat", "other person", "cron", "satellite"])
    async def test_agent_session_reads_a_session_that_agent_send_did_not_start(
        self, instance, runtime, kind,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        session_id = await _session_of(instance, kind)
        runtime.answer = "the digest is ready"
        await instance.engine.run(
            session_id, "write the digest", source="web", channel="web",
            actor=_creator(instance, kind),
        )

        state = await _read(instance, alice, sid, session_id, wait=0)

        assert state == {
            "session_id": session_id, "status": "done",
            "answer": "the digest is ready", "answer_truncated": False,
        }

    @pytest.mark.parametrize("kind", ["web chat", "other person", "cron"])
    async def test_an_archived_session_opens_again(self, instance, runtime, kind):
        alice = instance.person()
        sid = await instance.connect(alice)
        session_id = await _session_of(instance, kind)
        assert await instance.engine.sessions.archive_session(session_id)
        archived = await _read(instance, alice, sid, session_id, wait=0)

        await _send(instance, alice, sid, "again", session_id)
        state = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        assert archived["status"] == "done"
        assert state["status"] == "done"
        assert (await instance.db.get_session(session_id))["status"] != "archived"
        [event] = await instance.db.get_session_events(session_id, event_type="unarchived")
        assert event["actor_id"] == ALICE

    @pytest.mark.parametrize("kind", ["deleted", "unknown"])
    async def test_a_deleted_session_or_an_unknown_id_is_refused(
        self, instance, runtime, kind,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        session_id = "no-such-session"
        if kind == "deleted":
            session_id = await _session_of(instance, "web chat")
            assert await instance.db.delete_session(session_id)

        for name, args in (
            (AGENT_SESSION, {"session_id": session_id}),
            (AGENT_SEND, {"session_id": session_id, "message": "hello"}),
        ):
            refused = await instance.result(alice, sid, name, args)
            assert refused["isError"] is True
            assert refused["content"][0]["text"] == NOT_FOUND.format(session_id=session_id)
            assert refused["content"][0]["text"] == f"No session {session_id!r}"
        assert runtime.turns == []
        assert await instance.db.get_session(session_id) is None

    async def test_the_key_without_session_id_finds_only_the_persons_agent_send_session(
        self, instance, runtime,
    ):
        """A session of the person with the key in its origin, that
        agent_send did not start, and Bob's agent_send session with the key,
        are not the session of the key."""
        alice, bob = instance.person(), instance.person(BOB, "Bob")
        alice_sid = await instance.connect(alice)
        bob_sid = await instance.connect(bob)
        theirs = await _send(instance, bob, bob_sid, "summarize", key="k-11")
        await _read(instance, bob, bob_sid, theirs["session_id"])
        await _settle(instance, theirs["session_id"])
        await instance.engine.sessions.get_or_create(
            "web-3", source="web", actor=alice_actor(),
            origin=Origin(TRIGGER_EXTERNAL, {"client": "external", "idempotency_key": "k-11"}),
        )

        mine = await _send(instance, alice, alice_sid, "summarize", key="k-11")
        await _read(instance, alice, alice_sid, mine["session_id"])
        await _settle(instance, mine["session_id"])

        assert mine["session_id"] not in (theirs["session_id"], "web-3")
        session = await instance.db.get_session(mine["session_id"])
        assert session["created_by_actor_id"] == ALICE
        assert json.loads(session["origin_detail"])["tool"] == AGENT_SEND
        assert len(runtime.turns) == 2


def _creator(instance, kind: str):
    """The creator of a session of :func:`_session_of`."""
    if kind == "cron":
        return instance.db.system_actor
    return bob_actor() if kind == "other person" else alice_actor()


def alice_actor():
    from nerve.identity import ACTOR_KIND_HUMAN, Actor

    return Actor(actor_id=ALICE, kind=ACTOR_KIND_HUMAN, display_name="Alice")


def bob_actor():
    from nerve.identity import ACTOR_KIND_HUMAN, Actor

    return Actor(actor_id=BOB, kind=ACTOR_KIND_HUMAN, display_name="Bob")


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

    @pytest.mark.parametrize("order", ["call first", "result first"])
    async def test_a_tool_call_is_not_the_answer_of_an_imported_codex_thread(
        self, instance, runtime, order,
    ):
        """The Codex thread import stores a tool call as an assistant message
        with the name of the tool as its content. When the result comes
        before the call, the message has the output of the tool as its
        content. The answer is the agent's last text."""
        from datetime import datetime, timezone

        from nerve.sources.codex_threads.base import ThreadEvent, WorkspaceFilter
        from nerve.sources.codex_threads.ingester import CodexIngester, codex_session_id

        ingester = CodexIngester(
            instance.db, origin_id="o1", workspace_filter=WorkspaceFilter(mode="any"),
        )
        events = [
            ("thread_in_scope", {"id": "t-1", "cwd": "/work", "originator": "codex_exec"}),
            ("user_message", {"message": "summarize the logs", "event_id": "e1"}),
            ("assistant_message", {"message": "The logs have no errors.", "event_id": "e2"}),
            ("tool_call", {"name": "exec_command", "arguments": "{}", "call_id": "c-1"}),
        ]
        if order == "result first":
            events.insert(3, ("tool_result", {"call_id": "c-1", "output": "tool output only"}))
        for seq, (kind, payload) in enumerate(events, start=1):
            await ingester.ingest(ThreadEvent(
                type=kind, thread_id="t-1", sequence=seq,
                timestamp=datetime(2026, 12, 1, 10, seq, tzinfo=timezone.utc), payload=payload,
            ))
        session_id = codex_session_id("t-1")
        last = (await instance.db.get_messages(session_id))[-1]
        content = "exec_command" if order == "call first" else "tool output only"
        assert (last["role"], last["content"]) == ("assistant", content)
        assert last["external_id"] == "tool_call:c-1"
        alice = instance.person()
        sid = await instance.connect(alice)

        imported = await _read(instance, alice, sid, session_id, wait=0)
        # A message with text and a tool call is an answer.
        await instance.db.add_message(
            session_id, "assistant", "I ran it.", actor=None, blocks=[
                {"type": "text", "content": "I ran it."},
                {"type": "tool_call", "tool": "exec_command", "tool_use_id": "c-2", "input": {}},
            ],
        )
        both = await _read(instance, alice, sid, session_id, wait=0)

        assert imported["status"] == "done"
        assert imported["answer"] == "The logs have no errors."
        assert both["answer"] == "I ran it."

    async def test_the_error_text_after_a_tool_call_is_the_answer(self, instance, runtime):
        """A native turn that loses its runtime after a tool call stores the
        error text with the tool call block and no text block."""
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "hello")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        runtime.crash = "lost runtime connection"

        await _send(instance, alice, sid, "list the files", session_id)
        state = await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)

        last = [m for m in await instance.db.get_messages(session_id) if m["role"] == "assistant"][-1]
        assert [b["type"] for b in last["blocks"]] == ["tool_call"]
        assert last["external_id"] is None
        assert "lost runtime connection" in last["content"]
        assert state["status"] == "failed"
        assert state["answer"] == last["content"]

        # A fork copies the rows with the external_id forkcopy:<id>: a copy
        # is not an import, so the error text is the answer of the fork too.
        await instance.engine.sessions.get_or_create(
            "fork-1", source="web", actor=alice_actor(), origin=Origin(TRIGGER_CHAT),
        )
        assert await instance.db.copy_messages_to_session(session_id, "fork-1") > 0
        copied = (await instance.db.get_messages("fork-1"))[-1]
        assert copied["external_id"].startswith("forkcopy:")
        fork = await _read(instance, alice, sid, "fork-1", wait=0)
        assert fork["answer"] == last["content"]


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
        assert notes.note("question", "n-1 answered") + "\n> Which region?\neu" in runtime.turns[-1]

    async def test_an_answer_in_a_satellite_session_runs_no_turn_and_ends_at_once(
        self, instance, runtime,
    ):
        """The client outside runs the conversation of its satellite session:
        the notification service stores the answer and runs no turn. The
        delivery of the answer ends at once, and a keyed retry is a repeat."""
        engine = instance.engine
        engine.set_notification_service(NotificationService(engine.config, instance.db, engine))
        alice = instance.person()
        sid = await instance.connect(alice)
        session_id = await _session_of(instance, "satellite")
        await instance.db.create_notification(
            "n-5", session_id, "question", "Which region?", options=["eu", "us"],
        )
        waiting = await _read(instance, alice, sid, session_id, wait=0)

        sent = await _send(instance, alice, sid, "eu", session_id, key="k-12")
        started = time.monotonic()
        polled = await _read(instance, alice, sid, session_id, wait=10)
        waited = time.monotonic() - started
        again = await _send(instance, alice, sid, "eu", session_id, key="k-12")

        assert waiting["status"] == "waiting_for_answer"
        assert sent == {"session_id": session_id, "status": "done"}
        assert polled["status"] == "done"
        assert "question" not in polled and "error" not in polled
        assert waited < 5
        assert again == {"session_id": session_id, "status": "done"}
        assert runtime.turns == []
        notification = await instance.db.get_notification("n-5")
        assert (notification["status"], notification["answer"]) == ("answered", "eu")
        assert notification["answered_by_actor_id"] == ALICE
        assert (await _state_after_restart(instance, session_id))["status"] == "done"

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
    nothing of this process's memory: the state a restarted runtime reads,
    after its startup check of the turns that the last process left
    running."""
    from nerve.agent.engine import AgentEngine
    from nerve.agent.turn_records import end_unfinished_turns
    from nerve.mcp_server import handoff

    assert session_id not in handoff._runs
    engine = AgentEngine(instance.engine.config, instance.db)
    # What initialize() does at startup.
    engine._turns_checked_through = await end_unfinished_turns(instance.db)
    row = await instance.db.get_session(session_id)
    return await handoff.session_state(engine, row, session_id)


async def _state_now(instance, session_id: str) -> dict:
    """agent_session's answer from the engine of this process."""
    from nerve.mcp_server import handoff

    row = await instance.db.get_session(session_id)
    return await handoff.session_state(instance.engine, row, session_id)


async def _turn_statuses(instance, session_id: str) -> list[str]:
    """The statuses of the engine's turn records of the session, oldest first."""
    events = await instance.db.get_session_events(session_id, event_type=TURN_EVENT)
    return [e["details"]["status"] for e in sorted(events, key=lambda e: e["id"])]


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
        # The engine's records: the start, when the turn stores its message,
        # and the end.
        assert await _turn_statuses(instance, sent["session_id"]) == ["running", "failed"]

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

        # The queued run never started: an end and no start. It is the
        # latest turn, also though the first turn ended after it.
        assert await _turn_statuses(instance, session_id) == [
            "running", "interrupted", "completed",
        ]
        state = await _state_after_restart(instance, session_id)
        assert state["status"] == "failed"
        assert state["error"] == "turn interrupted: cancelled"

    async def _crash(self, instance, *, stored: bool) -> str:
        """A session whose second turn was lost in a crash: the engine wrote
        the start of the turn and no end. The start has the turn's user
        message when the turn stored one (a message), else none (a turn that
        stores no message, for example the answer to a question)."""
        alice = instance.person()
        sid = await instance.connect(alice)
        first = await _send(instance, alice, sid, "deploy")
        session_id = first["session_id"]
        await _read(instance, alice, sid, session_id)
        await _settle(instance, session_id)
        own = None
        if stored:
            own = await instance.db.add_message(session_id, "user", "deploy", actor=alice_actor())
        await TurnRecord(instance.db, session_id).start(own)
        return session_id

    @pytest.mark.parametrize("stored", [True, False], ids=["with-a-message", "without-a-message"])
    async def test_a_turn_that_the_process_did_not_finish_reads_as_interrupted(
        self, instance, runtime, stored,
    ):
        """The process ends during the turn (a crash). A new process reads
        its records."""
        session_id = await self._crash(instance, stored=stored)

        state = await _state_after_restart(instance, session_id)

        assert state["status"] == "failed"
        assert state["error"] == "turn interrupted: the agent restarted during the turn"

    @pytest.mark.parametrize("stored", [True, False], ids=["with-a-message", "without-a-message"])
    async def test_a_later_turn_after_the_restart_takes_the_place_of_the_record(
        self, instance, runtime, stored,
    ):
        """Also a retry with the same text: the retry is a turn of its own."""
        session_id = await self._crash(instance, stored=stored)
        await _state_after_restart(instance, session_id)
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
        events = await instance.db.get_session_events(sent["session_id"], event_type=TURN_EVENT)
        assert {e["details"]["message_id"] for e in events} == {message["id"]}

    async def _after_a_done_turn(self, instance) -> tuple:
        """A session of agent_send whose first turn is done."""
        alice = instance.person()
        sid = await instance.connect(alice)
        sent = await _send(instance, alice, sid, "start the export in the background")
        session_id = sent["session_id"]
        assert (await _read(instance, alice, sid, session_id))["status"] == "done"
        await _settle(instance, session_id)
        return alice, sid, session_id

    @staticmethod
    def _autonomous(instance, session_id, client):
        """The runtime's own continuation after its background work, as the
        idle watcher drains it."""
        return instance.engine._drain_pending_messages(
            session_id, client, "web", None, manage_framing=True,
        )

    async def test_a_failed_autonomous_turn_reads_as_failed(self, instance, runtime):
        alice, sid, session_id = await self._after_a_done_turn(instance)

        await self._autonomous(instance, session_id, _IdleClient(_auto_batch(
            TurnCompleted(status="failed", error="API error (HTTP 529)"),
        )))
        state = await _read(instance, alice, sid, session_id, wait=0)

        assert state["status"] == "failed"
        assert state["error"] == "turn failed: API error (HTTP 529)"
        assert (await _state_after_restart(instance, session_id))["status"] == "failed"

    async def test_a_stopped_autonomous_turn_reads_as_failed(self, instance, runtime):
        alice, sid, session_id = await self._after_a_done_turn(instance)
        seen = asyncio.Event()

        async def _token(_sid, msg):
            if msg.get("type") == "token":
                seen.set()

        await broadcaster.register(session_id, "handoff-test", _token)
        try:
            task = asyncio.create_task(self._autonomous(
                instance, session_id, _IdleClient(_auto_batch(), "hang"),
            ))
            await asyncio.wait_for(seen.wait(), 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            await broadcaster.unregister(session_id, "handoff-test")
        state = await _read(instance, alice, sid, session_id, wait=0)

        assert state["status"] == "failed"
        assert state["error"] == "turn interrupted: stopped by user"

    async def test_an_autonomous_turn_that_the_process_did_not_finish_reads_as_interrupted(
        self, instance, runtime, monkeypatch,
    ):
        alice, sid, session_id = await self._after_a_done_turn(instance)
        seen = asyncio.Event()

        async def _token(_sid, msg):
            if msg.get("type") == "token":
                seen.set()

        async def _died(self, status, error=None):
            return None  # the process ended before it wrote the end

        await broadcaster.register(session_id, "handoff-test", _token)
        try:
            task = asyncio.create_task(self._autonomous(
                instance, session_id, _IdleClient(_auto_batch(), "hang"),
            ))
            await asyncio.wait_for(seen.wait(), 5)
            with monkeypatch.context() as m:
                m.setattr(TurnRecord, "end", _died)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            await broadcaster.unregister(session_id, "handoff-test")

        state = await _state_after_restart(instance, session_id)

        assert state["status"] == "failed"
        assert state["error"] == "turn interrupted: the agent restarted during the turn"

    async def test_a_turn_without_a_stored_end_is_not_done(self, instance, runtime):
        """No turn runs, but the latest turn has no end yet: the status is
        running until the end is stored, or the startup check ends it."""
        alice, sid, session_id = await self._after_a_done_turn(instance)
        await TurnRecord(instance.db, session_id).start()

        state = await _read(instance, alice, sid, session_id, wait=0)
        after_restart = await _state_after_restart(instance, session_id)

        assert state["status"] == "running"
        assert "error" not in state
        assert after_restart["status"] == "failed"
        assert after_restart["error"] == "turn interrupted: the agent restarted during the turn"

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

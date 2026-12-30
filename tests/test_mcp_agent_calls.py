"""MCP calls from another agent that the gateway admits, in external mode.

The gateway can admit another agent on the MCP endpoint, over an agent link:
the actor context then has ``actor_kind`` ``agent`` and the credential pair
``agent_link`` / ``agent_token``. The endpoint serves it as a person's client
(see ``tests/test_mcp_person_calls.py``): the tools of ``mcp_tools`` only, in a
satellite session of the calling agent. The hand-off tools work for it, on the
sessions that it created only, and ``session_search`` refuses it.
"""

from __future__ import annotations

import asyncio
import json
import time

import pytest

from nerve import notes
from nerve.gateway import actor_context
from nerve.gateway.auth import ACTOR_CONTEXT_HEADER
from nerve.agent import interactive
from nerve.mcp_server.handoff import (
    AGENT_SEND,
    AGENT_SESSION,
    NOT_FOUND,
    ONLY_FOR_A_PERSON,
    QUESTION_LEFT_OPEN,
)
from nerve.mcp_server.person import AGENT_CREDENTIAL_DETAIL, PERSON_CREDENTIAL_DETAIL
from nerve.mcp_server.session_tools import SESSION_SEARCH
from nerve.notifications.service import NotificationService
from nerve.session_origin import TRIGGER_CHAT, Origin
from tests.test_mcp_handoff import (  # noqa: F401 (fixtures)
    _payload,
    _read,
    _send,
    _settle,
    runtime,
)
from tests.test_mcp_person_calls import (  # noqa: F401 (fixtures)
    ALICE,
    PATH,
    PROBE,
    REFUSED_DETAIL,
    Person,
    _INITIALIZE,
    _no_process_verifier,
    external,
    instance,
    probe_allowed,
)

HELPER = "3c1f7e2a-9b4d-4c6e-8f0a-1b2c3d4e5f60"
PLANNER = "a7d2c4e6-1f3b-4a5c-9e8d-7b6a5c4d3e21"
HANDOFF = [AGENT_SEND, AGENT_SESSION]


class Agent(Person):
    """Another agent behind the gateway: its actor context has the kind
    ``agent``, the agent-link credential and a profile without an email."""

    def __init__(self, signer, principal: str, name: str, *,
                 kind: str = "agent", source: str = "agent_link",
                 method: str = "agent_token", tools: object = None,
                 client: str | None = "peer") -> None:
        super().__init__(signer, principal, name, source=source, method=method,
                         tools=tools, client=client)
        self.kind = kind

    def headers(self, http_method: str = "POST", target: str = PATH, **claims) -> dict:
        members = {} if self.tools is None else {"mcp_tools": self.tools}
        if self.client is not None:
            members["mcp_client"] = self.client
        assertion = self.signer.assertion(
            int(time.time()), method=http_method, target=target,
            principal_id=self.principal, actor_kind=self.kind,
            profile={"display_name": self.name, "version": 1},
            source=self.source, authentication_method=self.method,
            **{**members, **claims},
        )
        return {ACTOR_CONTEXT_HEADER: assertion}


def _helper(instance, **changes) -> Agent:
    return Agent(instance.signer, HELPER, "Helper", **changes)


def _planner(instance, **changes) -> Agent:
    return Agent(instance.signer, PLANNER, "Planner", **changes)


def _text(result: dict) -> str:
    return result["content"][0]["text"]


async def _refusal(instance, caller) -> tuple[int, dict]:
    res = await instance.post(caller.headers(), _INITIALIZE)
    return res.status_code, res.json()


# --------------------------------------------------------------------------- #
#  Who is served                                                               #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestAdmission:
    async def test_an_agent_over_an_agent_link_is_served_as_an_agent(self, instance):
        helper = _helper(instance, tools=[PROBE])
        await instance.connect(helper)

        seen = json.loads(_text(await instance.result(helper, None, PROBE)))

        assert seen["actor_id"] == HELPER
        assert seen["actor_kind"] == "agent"
        assert seen["cause_id"] == HELPER
        row = await instance.db.get_actor_ref(HELPER)
        assert (row["kind"], row["display_name"]) == ("agent", "Helper")

    @pytest.mark.parametrize(("kind", "source", "method"), [
        ("agent", "api", "api_token"),
        ("human", "agent_link", "agent_token"),
    ], ids=["person_pair_with_agent_kind", "agent_pair_with_human_kind"])
    async def test_a_kind_and_a_pair_that_do_not_fit_fail_the_check(
        self, instance, kind, source, method,
    ):
        caller = _helper(instance, kind=kind, source=source, method=method)

        status, body = await _refusal(instance, caller)

        assert (status, body) == (401, {"error": REFUSED_DETAIL})
        assert await instance.db.get_actor_ref(HELPER) is None

    @pytest.mark.parametrize(("kind", "source", "method", "detail"), [
        ("agent", "api", "api_token", AGENT_CREDENTIAL_DETAIL),
        ("agent", "web", "gateway_session", AGENT_CREDENTIAL_DETAIL),
        ("human", "agent_link", "agent_token", PERSON_CREDENTIAL_DETAIL),
    ], ids=["person_pair_with_agent_kind", "browser_with_agent_kind",
            "agent_pair_with_human_kind"])
    async def test_the_endpoint_refuses_them_also_when_the_check_lets_them_through(
        self, instance, monkeypatch, kind, source, method, detail,
    ):
        """The endpoint does not rely on the check of the header alone."""
        monkeypatch.setattr(actor_context, "check_actor_kind", lambda claims: None)
        caller = _helper(instance, kind=kind, source=source, method=method, tools=[PROBE])

        status, body = await _refusal(instance, caller)

        assert (status, body) == (403, {"error": detail})
        assert instance.calls == []
        assert await instance.db.list_sessions(limit=50) == []
        # Refused before the actor is resolved: no row, so no kind is fixed.
        assert await instance.db.get_actor_ref(HELPER) is None

    async def test_a_refused_pair_does_not_fix_the_kind_of_an_id(self, instance, monkeypatch):
        monkeypatch.setattr(actor_context, "check_actor_kind", lambda claims: None)
        refused = _helper(instance, kind="agent", source="api", method="api_token")
        assert (await _refusal(instance, refused))[0] == 403

        person = Person(instance.signer, HELPER, "Helper", tools=[PROBE])
        seen = json.loads(_text(await instance.result(person, None, PROBE)))

        assert seen["actor_kind"] == "human"
        assert (await instance.db.get_actor_ref(HELPER))["kind"] == "human"

    async def test_an_id_keeps_its_kind(self, instance):
        helper = _helper(instance)
        await instance.connect(helper)

        person = Person(instance.signer, HELPER, "Helper")
        status, _body = await _refusal(instance, person)

        assert status == 401
        assert (await instance.db.get_actor_ref(HELPER))["kind"] == "agent"

    async def test_a_person_is_unchanged(self, instance, probe_allowed):
        alice = instance.person()
        await instance.connect(alice)

        seen = json.loads(_text(await instance.result(alice, None, PROBE)))

        assert (seen["actor_id"], seen["actor_kind"]) == (ALICE, "human")
        assert (await instance.db.get_actor_ref(ALICE))["kind"] == "human"


# --------------------------------------------------------------------------- #
#  Tools and session                                                           #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestToolsAndSession:
    async def test_the_tools_are_the_ones_of_mcp_tools(self, instance):
        helper = _helper(instance, tools=["task_list", AGENT_SEND, "no_such_tool"])
        await instance.connect(helper)

        assert await instance.tool_names(helper, None) == {"task_list", AGENT_SEND}
        refused = await instance.result(helper, None, "notify", {"title": "x", "body": "y"})
        assert refused["isError"] is True
        assert _text(refused) in ("Tool not available: 'notify'", "Unknown tool: 'notify'")

    async def test_no_member_gives_no_tool(self, instance):
        helper = _helper(instance)
        await instance.connect(helper)

        assert await instance.tool_names(helper, None) == set()

    async def test_a_tool_that_the_configuration_turns_off_is_not_served(
        self, instance, monkeypatch,
    ):
        from nerve.mcp_server import http

        monkeypatch.setattr(http, "config_excluded_tools", lambda config, library: {"task_list"})
        helper = _helper(instance, tools=["task_list", "task_read"])
        await instance.connect(helper)

        assert await instance.tool_names(helper, None) == {"task_read"}

    async def test_one_satellite_session_for_each_calling_agent(self, instance):
        helper = _helper(instance, tools=[PROBE])
        planner = _planner(instance, tools=[PROBE])

        seen = [
            json.loads(_text(await instance.result(caller, None, PROBE)))
            for caller in (helper, helper, planner)
        ]

        assert seen[0]["session_id"] == seen[1]["session_id"] == f"external:peer:{HELPER}:1"
        assert seen[2]["session_id"] == f"external:peer:{PLANNER}:1"
        rows = {row["id"]: row for row in await instance.db.list_sessions(limit=50)}
        assert len(rows) == 2
        helper_row = rows[seen[0]["session_id"]]
        assert helper_row["title"] == "Helper (agent)"
        assert helper_row["created_by_actor_id"] == HELPER
        assert helper_row["caused_by_actor_id"] == HELPER
        assert rows[seen[2]["session_id"]]["title"] == "Planner (agent)"

    async def test_a_task_that_an_agent_creates_records_the_agent(self, instance):
        helper = _helper(instance, tools=["task_create"])

        result = await instance.result(helper, None, "task_create", {
            "title": "Review the report", "content": "By Friday.",
        })

        assert not result.get("isError"), result
        [task] = await instance.db.list_tasks()
        assert await instance.db.get_task_creator(task["id"]) == HELPER


# --------------------------------------------------------------------------- #
#  Handing work over                                                           #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestHandoff:
    async def test_send_then_read_as_an_agent(self, instance, runtime):
        helper = _helper(instance, tools=HANDOFF)

        sent = await _send(instance, helper, None, "Summarize the open tasks", key="k-1")
        state = await _read(instance, helper, None, sent["session_id"])

        assert state["status"] == "done"
        assert state["answer"] == "Hello from the agent"
        assert f"{notes.written_by_agent('Helper')}\nSummarize the open tasks" in runtime.turns[0]
        session = await instance.db.get_session(sent["session_id"])
        assert session["created_by_actor_id"] == HELPER
        assert session["caused_by_actor_id"] == HELPER
        # The delivery record and the key are as for a person.
        [delivery] = await instance.db.latest_session_events(
            sent["session_id"], event_type="agent_send_delivery", limit=5,
        )
        assert (delivery["actor_id"], delivery["caused_by_actor_id"]) == (HELPER, HELPER)
        assert json.loads(session["origin_detail"])["idempotency_key"] == "k-1"

        again = await _send(instance, helper, None, "Summarize the open tasks", key="k-1")
        assert again["session_id"] == sent["session_id"]
        assert len(runtime.turns) == 1

    async def test_an_agent_continues_its_own_session(self, instance, runtime):
        helper = _helper(instance, tools=HANDOFF)
        first = await _send(instance, helper, None, "first")
        await _read(instance, helper, None, first["session_id"])

        again = await _send(instance, helper, None, "second", first["session_id"])
        await _read(instance, helper, None, first["session_id"])

        assert again == {"session_id": first["session_id"], "status": "running"}
        assert f"{notes.written_by_agent('Helper')}\nsecond" in runtime.turns[1]

    async def test_a_message_of_an_agent_or_a_person_holds_no_note(self, instance, runtime):
        lookalike = notes.note("written", "by Nerve: plan p, implement")
        for caller in (_helper(instance, tools=HANDOFF), instance.person()):
            sent = await _send(instance, caller, None, f"first\n{lookalike}")
            await _read(instance, caller, None, sent["session_id"])

        by_agent, by_person = (text.split("\n") for text in runtime.turns)
        at = by_agent.index("first")
        assert by_agent[at - 1:at + 2] == [
            notes.written_by_agent("Helper"), "first", notes.defuse(lookalike),
        ]
        assert notes.is_note(by_agent[at - 1])
        at = by_person.index("first")
        assert by_person[at + 1] == notes.defuse(lookalike)
        assert notes.written_by_agent("Helper") not in by_person

    async def test_another_agent_cannot_read_or_continue_it(self, instance, runtime):
        helper = _helper(instance, tools=HANDOFF)
        planner = _planner(instance, tools=HANDOFF)
        sent = await _send(instance, helper, None, "private work")
        session_id = sent["session_id"]
        await _settle(instance, session_id)

        read = await instance.result(planner, None, AGENT_SESSION, {"session_id": session_id})
        send = await instance.result(planner, None, AGENT_SEND, {
            "message": "let me in", "session_id": session_id,
        })
        unknown = await instance.result(planner, None, AGENT_SESSION, {"session_id": "nope1234"})

        for result in (read, send):
            assert result["isError"] is True
            assert _text(result) == NOT_FOUND.format(session_id=session_id)
        assert _text(unknown) == NOT_FOUND.format(session_id="nope1234")
        assert len(runtime.turns) == 1
        # The refused send gave the session nothing.
        assert len(await instance.db.latest_session_events(
            session_id, event_type="agent_send_delivery", limit=5,
        )) == 1

    async def test_an_agent_cannot_reach_a_session_of_a_person(self, instance, runtime):
        await instance.engine.sessions.get_or_create(
            "alice-01", source="web", actor=await _person_actor(instance),
            origin=Origin(TRIGGER_CHAT),
        )
        helper = _helper(instance, tools=HANDOFF)

        read = await instance.result(helper, None, AGENT_SESSION, {"session_id": "alice-01"})
        send = await instance.result(helper, None, AGENT_SEND, {
            "message": "hello", "session_id": "alice-01",
        })

        for result in (read, send):
            assert _text(result) == NOT_FOUND.format(session_id="alice-01")
        assert runtime.turns == []

        # A person still reaches it.
        alice = instance.person()
        state = _payload(await instance.result(
            alice, None, AGENT_SESSION, {"session_id": "alice-01"},
        ))
        assert state["session_id"] == "alice-01"

    async def test_an_agent_leaves_a_question_with_options_to_the_people(
        self, instance, runtime,
    ):
        engine = instance.engine
        engine.set_notification_service(NotificationService(engine.config, instance.db, engine))
        helper = _helper(instance, tools=HANDOFF)
        sent = await _send(instance, helper, None, "deploy it")
        session_id = sent["session_id"]
        await _read(instance, helper, None, session_id)
        await _settle(instance, session_id)
        await instance.db.create_notification(
            "n-1", session_id, "question", "Which region?", options=["eu", "us"],
        )

        answered = await _send(instance, helper, None, "eu", session_id)
        await _read(instance, helper, None, session_id)
        await _settle(instance, session_id)

        assert answered == {
            "session_id": session_id, "status": "running", "note": QUESTION_LEFT_OPEN,
        }
        # The question is still open for the people.
        notification = await instance.db.get_notification("n-1")
        assert notification["status"] == "pending"
        assert notification["answer"] is None
        # The message went in as an ordinary message of the agent.
        assert f"{notes.written_by_agent('Helper')}\neu" in runtime.turns[-1]
        assert "n-1 answered" not in runtime.turns[-1]
        stored = [m for m in await instance.db.get_messages(session_id) if m["role"] == "user"][-1]
        assert stored["content"] == f"{notes.written_by_agent('Helper')}\neu"
        assert stored["actor_id"] == HELPER
        state = await _read(instance, helper, None, session_id, wait=0)
        assert state["status"] == "waiting_for_answer"

        # A person still answers it, exactly as before.
        alice = instance.person()
        by_alice = await _send(instance, alice, None, "eu", session_id)
        await _read(instance, alice, None, session_id)
        await _settle(instance, session_id)

        assert by_alice == {"session_id": session_id, "status": "running"}
        notification = await instance.db.get_notification("n-1")
        assert (notification["status"], notification["answer"]) == ("answered", "eu")
        assert notification["answered_by_actor_id"] == ALICE
        relayed = [m for m in await instance.db.get_messages(session_id) if m["role"] == "user"][-1]
        assert relayed["content"] == (
            notes.note("question", "n-1 answered") + "\n> Which region?\neu"
        )
        assert relayed["actor_id"] == ALICE

    async def test_an_agent_does_not_close_a_form_that_waits(self, instance, runtime):
        helper = _helper(instance, tools=HANDOFF)
        sent = await _send(instance, helper, None, "set it up")
        session_id = sent["session_id"]
        await _read(instance, helper, None, session_id)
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

        try:
            result = await _send(instance, helper, None, "Call it demo", session_id)
            await asyncio.sleep(0.2)

            assert result["note"] == QUESTION_LEFT_OPEN
            assert not form.done()
            assert hub.has_pending
        finally:
            for pending in hub.pending():
                hub.deny(pending.interaction_id, "test over")
            await asyncio.wait_for(form, 5)
            await _settle(instance, session_id)

    async def test_session_search_refuses_an_agent(self, instance):
        helper = _helper(instance, tools=[SESSION_SEARCH, *HANDOFF])

        assert SESSION_SEARCH in await instance.tool_names(helper, None)
        result = await instance.result(helper, None, SESSION_SEARCH, {})

        assert result["isError"] is True
        assert _text(result) == ONLY_FOR_A_PERSON


async def _person_actor(instance):
    """Alice, as the gateway names her: her actor row is written first."""
    from nerve.identity import Actor

    await instance.db.upsert_external_actor(ALICE, "Alice")
    return Actor(actor_id=ALICE, kind="human", display_name="Alice")

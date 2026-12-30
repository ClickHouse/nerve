"""MCP calls from a person in external mode, and the tokens of the endpoint.

In external mode, the gateway names the person behind a request in the actor
context header and removes the Authorization header of each request from
outside. On the main listener, ``/mcp/v1`` serves a request with a verified
actor context of a personal API token as that person, with only the tools
that the header names in ``mcp_tools``, in a satellite session of the person.
A person's request has no MCP session: the stateless manager serves each one
on its own.
The loopback listener refuses the header. In external mode, a Nerve JWT is
read only from the Authorization header, on both listeners.

The app here is the MCP part of ``create_app()``: the actor context
middleware, the deferred mount and a real session manager with a real engine.
The gateway's signatures are made with keys made here (see
``tests/test_actor_context_verify.py``).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
import time
from types import SimpleNamespace

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

from nerve.agent.engine import AgentEngine
from nerve.agent.tools import ToolResult, ToolSpec, build_default_registry
from nerve.config import McpEndpointConfig, NerveConfig, get_config, set_config
from nerve.db import Database
from nerve.gateway import auth
from nerve.gateway.auth import (
    ACTOR_CONTEXT_HEADER,
    AUTH_MODE_ENV,
    AUTH_MODE_EXTERNAL,
    ActorContextMiddleware,
    create_system_token,
    pin_auth_mode,
)
from nerve.mcp_server.auth import QUERY_TOKEN_REFUSED_DETAIL
from nerve.mcp_server.http import build_manager, mount_deferred
from nerve.mcp_server.loopback import McpLoopbackServer
from nerve.mcp_server.person import (
    LOOPBACK_DETAIL,
    NO_KEY_FILE_DETAIL,
    PERSON_CREDENTIAL_DETAIL,
    PERSON_METHOD_DETAIL,
    UNVERIFIED_DETAIL,
)
from nerve.migrate import bootstrap_identity
from tests.test_actor_context_verify import AGENT, TENANT, Signer

_SECRET = "test-secret-for-mcp-person-calls-padded-32b"
ALICE = "6f1c2a8e-3b4d-4e5f-8a9b-0c1d2e3f4a5b"
BOB = "0a9b8c7d-6e5f-4a3b-9c2d-1e0f9a8b7c6d"
PATH = "/mcp/v1/"
REFUSED_DETAIL = "The actor context failed verification"
PROBE = "probe_person"
HANDOFF = frozenset({"agent_send", "agent_session"})

# The tools that the gateway names for a person in these tests, in the
# mcp_tools member of the actor context. Nerve keeps no list of its own.
GATEWAY_TOOLS = frozenset({
    "task_search", "task_list", "task_read", "task_create", "task_update",
    "task_comment", "task_done", "task_status_list",
    "plan_list", "plan_read", "plan_approve", "plan_decline",
    "skill_list", "skill_get", "skill_read_reference",
    *HANDOFF,
})

# A Person with these tools sends no mcp_tools member.
ABSENT = object()


def _satellite(principal: str = ALICE, generation: int = 1) -> str:
    """The ID of a person's satellite session, with the default client name."""
    return f"external:external:{principal}:{generation}"


# --------------------------------------------------------------------------- #
#  Helpers                                                                     #
# --------------------------------------------------------------------------- #


def _config(tmp_path, *, key_file=None) -> NerveConfig:
    (tmp_path / "ws").mkdir(exist_ok=True)
    external = {"tenant_id": TENANT, "agent_id": AGENT}
    if key_file is not None:
        external["gateway_jwks_file"] = str(key_file)
    config = NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "codex": {"home_dir": str(tmp_path / "codex-home")},
        "auth": {"jwt_secret": _SECRET, "external": external},
    })
    config.mcp_endpoint = McpEndpointConfig(enabled=True, path="/mcp/v1")
    return config


def _system() -> dict:
    return {"Authorization": f"Bearer {create_system_token(_SECRET)}"}


def _parse(res: httpx.Response) -> dict:
    """The JSON-RPC message of a JSON or an SSE answer."""
    if res.headers.get("content-type", "").startswith("text/event-stream"):
        for line in res.text.splitlines():
            if line.startswith("data:") and line[5:].strip():
                return json.loads(line[5:].strip())
        raise AssertionError(f"no SSE data in {res.text!r}")
    return res.json()


_INITIALIZE = {
    "jsonrpc": "2.0", "id": 1, "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "claude-code", "version": "2.0"},
    },
}


class Person:
    """A person's MCP client behind the gateway: each request gets its own
    signed actor context, and no Authorization header.

    The actor context names *tools* in ``mcp_tools``: by default
    :data:`GATEWAY_TOOLS` at the time of the request, none with
    :data:`ABSENT`. It names *client* in ``mcp_client``, and no client by
    default.
    """

    def __init__(self, signer: Signer, principal: str, name: str, *,
                 source: str = "api", method: str = "api_token",
                 tools: object = None, client: str | None = None) -> None:
        self.signer = signer
        self.principal = principal
        self.name = name
        self.source = source
        self.method = method
        self.tools = tools
        self.client = client

    def headers(self, http_method: str = "POST", target: str = PATH, **claims) -> dict:
        """The headers of one request. *claims* replace the claims of the
        actor context, for example ``mcp_tools``."""
        tools = sorted(GATEWAY_TOOLS) if self.tools is None else self.tools
        members = {} if tools is ABSENT else {"mcp_tools": tools}
        if self.client is not None:
            members["mcp_client"] = self.client
        assertion = self.signer.assertion(
            int(time.time()), method=http_method, target=target,
            principal_id=self.principal,
            profile={"display_name": self.name, "primary_email": None, "version": 1},
            source=self.source, authentication_method=self.method,
            **{**members, **claims},
        )
        return {ACTOR_CONTEXT_HEADER: assertion}


class Instance:
    def __init__(self, db: Database, engine: AgentEngine, client: httpx.AsyncClient,
                 signer: Signer, calls: list, manager=None) -> None:
        self.db = db
        self.engine = engine
        self.client = client
        self.signer = signer
        self.calls = calls
        self.manager = manager

    def person(self, principal: str = ALICE, name: str = "Alice", **credential) -> Person:
        return Person(self.signer, principal, name, **credential)

    async def post(self, headers: dict, body: dict, session_id: str | None = None,
                   *, url: str = PATH) -> httpx.Response:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            **headers,
        }
        if session_id:
            headers["mcp-session-id"] = session_id
        return await self.client.post(url, json=body, headers=headers)

    async def connect(self, caller) -> str | None:
        """Initialize as *caller* (a :class:`Person`, or the headers of a
        token) and return the ``Mcp-Session-Id``: ``None`` for a person, who
        has no MCP session."""
        res = await self.post(self._headers(caller), _INITIALIZE)
        assert res.status_code == 200, res.text
        sid = res.headers.get("mcp-session-id")
        assert (sid is None) == isinstance(caller, Person), res.headers
        done = await self.post(
            self._headers(caller), {"jsonrpc": "2.0", "method": "notifications/initialized"}, sid,
        )
        assert done.status_code in (200, 202), done.text
        return sid

    async def call(self, caller, sid: str | None, name: str,
                   arguments: dict | None = None) -> httpx.Response:
        return await self.post(self._headers(caller), {
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": name, "arguments": arguments or {}},
        }, sid)

    async def result(self, caller, sid: str | None, name: str,
                     arguments: dict | None = None) -> dict:
        res = await self.call(caller, sid, name, arguments)
        assert res.status_code == 200, res.text
        body = _parse(res)
        assert "error" not in body, body
        return body["result"]

    async def tool_names(self, caller, sid: str | None) -> set[str]:
        res = await self.post(self._headers(caller), {
            "jsonrpc": "2.0", "id": 3, "method": "tools/list",
        }, sid)
        assert res.status_code == 200, res.text
        return {tool["name"] for tool in _parse(res)["result"]["tools"]}

    @staticmethod
    def _headers(caller) -> dict:
        return caller.headers() if isinstance(caller, Person) else caller


def _probe_registry(calls: list):
    """The default registry and a tool that reports its context."""

    async def _probe(ctx, args):
        calls.append(ctx)
        return ToolResult.text(json.dumps({
            "session_id": ctx.session_id,
            "actor_id": ctx.actor.actor_id if ctx.actor else None,
            "actor_kind": ctx.actor.kind if ctx.actor else None,
            "cause_id": ctx.cause_id,
        }))

    registry = build_default_registry()
    registry.register(ToolSpec(
        name=PROBE,
        description="report the context of the call",
        input_schema={"type": "object", "properties": {}, "required": []},
        handler=_probe,
    ))
    return registry


@pytest.fixture
def external(monkeypatch):
    monkeypatch.setenv(AUTH_MODE_ENV, AUTH_MODE_EXTERNAL)
    pin_auth_mode(AUTH_MODE_EXTERNAL)


@pytest.fixture(autouse=True)
def _no_process_verifier(monkeypatch):
    """Each test starts without the process verifier of the actor context."""
    monkeypatch.setattr(auth, "_actor_verifier", None)


@pytest.fixture
def probe_allowed(monkeypatch):
    """The gateway names the probe too, so that its context can be read."""
    monkeypatch.setattr(sys.modules[__name__], "GATEWAY_TOOLS", GATEWAY_TOOLS | {PROBE})


@contextlib.asynccontextmanager
async def _running(manager):
    """Run the session manager in a task of its own: its task group must be
    entered and left in one task, and a fixture's setup and teardown are
    not."""
    started, stop = asyncio.Event(), asyncio.Event()

    async def _run():
        async with manager.run():
            started.set()
            await stop.wait()

    task = asyncio.create_task(_run())
    await started.wait()
    try:
        yield
    finally:
        stop.set()
        await task


async def _serve(tmp_path, wire_identity_store, *, key_file, middleware: bool = True):
    signer = Signer(tmp_path / "actor-keys.json")
    config = _config(tmp_path, key_file=signer.key_file if key_file else None)
    set_config(config)
    db = Database(tmp_path / "nerve.db")
    await db.connect()
    await bootstrap_identity(db, config)
    wire_identity_store(db)
    engine = AgentEngine(config, db)
    calls: list = []
    manager = build_manager(engine, _probe_registry(calls), config)
    app = FastAPI()
    if middleware:
        app.add_middleware(ActorContextMiddleware)
    mount_deferred(app, config, lambda: manager)
    return signer, db, engine, manager, app, calls


@pytest_asyncio.fixture
async def instance(tmp_path, external, wire_identity_store):
    """External mode with the gateway's key file, as on a hosted agent."""
    signer, db, engine, manager, app, calls = await _serve(
        tmp_path, wire_identity_store, key_file=True,
    )
    try:
        async with _running(manager):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
            ) as client:
                yield Instance(db, engine, client, signer, calls, manager)
    finally:
        await db.close()
        set_config(NerveConfig())


# --------------------------------------------------------------------------- #
#  A person's calls                                                            #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestAPersonsCalls:
    async def test_a_call_runs_as_the_person_in_the_persons_session(
        self, instance, probe_allowed,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)

        result = await instance.result(alice, sid, PROBE)

        assert not result.get("isError"), result
        seen = json.loads(result["content"][0]["text"])
        session_id = _satellite()
        assert seen == {
            "session_id": session_id, "actor_id": ALICE, "actor_kind": "human",
            "cause_id": ALICE,
        }
        session = await instance.db.get_session(session_id)
        assert session["created_by_actor_id"] == ALICE
        assert session["caused_by_actor_id"] == ALICE
        assert session["source"] == "external"
        assert session["title"] == "external (Alice)"
        # The actor row has the name that the gateway gave.
        assert (await instance.db.get_actor_ref(ALICE))["display_name"] == "Alice"
        # The audit row of the call names the person.
        [event] = [
            e for e in await instance.db.get_session_events(session_id)
            if e["event_type"] == "external_tool_call"
        ]
        assert event["actor_id"] == ALICE
        assert event["caused_by_actor_id"] == ALICE
        assert event["details"]["tool"] == PROBE
        # The event names the client, and no MCP session.
        assert event["details"]["runtime"] == {"runtime": "external"}

    async def test_task_create_records_the_person(self, instance):
        alice = instance.person()
        sid = await instance.connect(alice)

        result = await instance.result(alice, sid, "task_create", {
            "title": "Water the plants", "content": "Every Monday.",
        })

        assert not result.get("isError"), result
        [task] = await instance.db.list_tasks()
        [created] = await instance.db.list_task_events(task["id"])
        assert created["actor_id"] == ALICE
        assert created["caused_by_actor_id"] == ALICE

    async def test_plan_decisions_record_the_person(self, instance):
        alice = instance.person()
        sid = await instance.connect(alice)
        plans = {}
        for title in ("Water the plants", "Paint the fence"):
            await instance.result(alice, sid, "task_create", {"title": title, "content": "Soon."})
        for task in await instance.db.list_tasks():
            plans[task["title"]] = f"plan-{task['id']}"
            await instance.db.create_plan(plans[task["title"]], task["id"], "Do it.")

        approved = await instance.result(alice, sid, "plan_approve", {
            "plan_id": plans["Water the plants"], "implement_here": True,
        })
        declined = await instance.result(alice, sid, "plan_decline", {
            "plan_id": plans["Paint the fence"], "feedback": "Not this year.",
        })

        assert not approved.get("isError") and not declined.get("isError"), (approved, declined)
        plan = await instance.db.get_plan(plans["Water the plants"])
        assert (plan["status"], plan["impl_session_id"]) == ("implementing", _satellite())
        assert (plan["reviewed_by_actor_id"], plan["reviewed_caused_by_actor_id"]) == (ALICE, ALICE)
        plan = await instance.db.get_plan(plans["Paint the fence"])
        assert plan["status"] == "declined"
        assert (plan["reviewed_by_actor_id"], plan["reviewed_caused_by_actor_id"]) == (ALICE, ALICE)

    async def test_tools_list_is_the_list_of_the_actor_context(self, instance):
        alice = instance.person()
        sid = await instance.connect(alice)

        assert await instance.tool_names(alice, sid) == GATEWAY_TOOLS

        # A token without the header keeps the whole registry.
        system_sid = await instance.connect(_system())
        names = await instance.tool_names(_system(), system_sid)
        # The hand-off tools are a person's only.
        assert GATEWAY_TOOLS - HANDOFF < names
        assert not HANDOFF & names
        assert {"notify", PROBE} <= names

    @pytest.mark.parametrize("name", ["notify", PROBE, "no_such_tool"])
    async def test_a_tool_outside_the_list_is_not_called(self, instance, name):
        alice = instance.person()
        sid = await instance.connect(alice)

        result = await instance.result(alice, sid, name)

        assert result["isError"] is True
        assert result["content"][0]["text"] in (
            f"Tool not available: {name!r}", f"Unknown tool: {name!r}",
        )
        assert instance.calls == []
        # Not a call: no session for the person, no audit row.
        assert await instance.db.list_sessions(limit=50) == []

    async def test_two_people_get_two_sessions(self, instance, probe_allowed):
        alice, bob = instance.person(), instance.person(BOB, "Bob")
        alice_sid = await instance.connect(alice)
        bob_sid = await instance.connect(bob)

        alice_seen = json.loads((await instance.result(alice, alice_sid, PROBE))["content"][0]["text"])
        bob_seen = json.loads((await instance.result(bob, bob_sid, PROBE))["content"][0]["text"])

        assert alice_seen["session_id"] == _satellite(ALICE)
        assert bob_seen["session_id"] == _satellite(BOB)
        assert (alice_seen["actor_id"], bob_seen["actor_id"]) == (ALICE, BOB)
        rows = {row["id"]: row for row in await instance.db.list_sessions(limit=50)}
        assert rows[alice_seen["session_id"]]["created_by_actor_id"] == ALICE
        assert rows[bob_seen["session_id"]]["created_by_actor_id"] == BOB

    async def test_each_request_of_the_client_uses_the_same_session(
        self, instance, probe_allowed,
    ):
        """A client starts again many times a day, and each request stands
        alone: the requests do not add satellite sessions."""
        alice = instance.person()
        await instance.connect(alice)
        await instance.connect(alice)

        seen = [
            json.loads((await instance.result(alice, None, PROBE))["content"][0]["text"])
            for _ in range(3)
        ]

        assert {s["session_id"] for s in seen} == {_satellite()}
        assert [row["id"] for row in await instance.db.list_sessions(limit=50)] == [
            _satellite(),
        ]
        events = await instance.db.get_session_events(_satellite())
        assert len([e for e in events if e["event_type"] == "external_tool_call"]) == 3

    async def test_a_request_reads_the_persons_sessions_once(
        self, instance, probe_allowed, monkeypatch,
    ):
        """With an open session, a request reads the person's sessions of the
        client once; the deleted sessions only when it makes a new one."""
        alice = instance.person()
        await instance.result(alice, None, PROBE)
        reads: list[str] = []
        rows_of, ids_of = instance.db.sessions_with_prefix, instance.db.session_ids_with_prefix

        async def _rows(prefix):
            reads.append("rows")
            return await rows_of(prefix)

        async def _ids(prefix):
            reads.append("ids")
            return await ids_of(prefix)

        monkeypatch.setattr(instance.db, "sessions_with_prefix", _rows)
        monkeypatch.setattr(instance.db, "session_ids_with_prefix", _ids)

        await instance.result(alice, None, PROBE)
        assert reads == ["rows"]

        reads.clear()
        await instance.engine.sessions.archive_session(_satellite())
        seen = json.loads((await instance.result(alice, None, PROBE))["content"][0]["text"])
        assert seen["session_id"] == _satellite(generation=2)
        assert reads == ["rows", "ids"]

    @pytest.mark.parametrize("close", ["archive", "delete"])
    async def test_after_an_archive_or_a_delete_the_next_call_starts_a_new_session(
        self, instance, probe_allowed, close,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        first = _satellite()
        assert json.loads(
            (await instance.result(alice, sid, PROBE))["content"][0]["text"],
        )["session_id"] == first
        if close == "archive":
            assert await instance.engine.sessions.archive_session(first)
        else:
            assert await instance.db.delete_session(first)
        closed_events = await instance.db.get_session_events(first)

        # The next request, and a request after a new initialize.
        seen = [
            json.loads((await instance.result(alice, s, PROBE))["content"][0]["text"])
            for s in (sid, await instance.connect(alice))
        ]

        second = _satellite(generation=2)
        assert {s["session_id"] for s in seen} == {second}
        assert (await instance.db.get_session(second))["created_by_actor_id"] == ALICE
        # The closed session gets no event, and a deleted one does not come back.
        assert await instance.db.get_session_events(first) == closed_events
        assert await instance.db.closed_session_reason(first) == (
            "archived" if close == "archive" else "deleted"
        )

    async def test_a_restored_older_session_is_used_and_no_second_one_is_made(
        self, instance, probe_allowed,
    ):
        """The newest open generation counts, also an older one that the
        person restores; a new one comes only when none is open, above every
        generation, also a deleted one."""
        alice = instance.person()
        sid = await instance.connect(alice)
        await instance.result(alice, sid, PROBE)
        prefix = f"external:external:{ALICE}"
        await instance.engine.sessions.archive_session(f"{prefix}:1")
        await instance.result(alice, sid, PROBE)
        await instance.db.delete_session(f"{prefix}:2")
        await instance.db.update_session_fields(f"{prefix}:1", {"status": "active"})
        # Not a generation: no number, or not one that this code makes.
        for odd in ("x", "03"):
            await instance.db.create_session(f"{prefix}:{odd}", source="external", actor=None)

        restored = json.loads((await instance.result(alice, sid, PROBE))["content"][0]["text"])
        await instance.engine.sessions.archive_session(f"{prefix}:1")
        after = json.loads((await instance.result(alice, sid, PROBE))["content"][0]["text"])

        assert restored["session_id"] == f"{prefix}:1"
        assert after["session_id"] == f"{prefix}:3"
        assert await instance.db.get_session(f"{prefix}:2") is None

    async def test_the_actor_context_names_the_client_of_the_session(
        self, instance, probe_allowed,
    ):
        """The gateway names the client in mcp_client. The clientInfo of an
        initialize does not name it: a later request does not know it."""
        claude = instance.person(client="claude-code")
        codex = instance.person(client="codex-mcp-client")
        other = {**_INITIALIZE, "params": {
            **_INITIALIZE["params"], "clientInfo": {"name": "another-name", "version": "1"},
        }}
        assert (await instance.post(claude.headers(), other)).status_code == 200

        seen = {
            json.loads((await instance.result(person, None, PROBE))["content"][0]["text"])[
                "session_id"
            ]
            for person in (claude, codex, claude)
        }

        assert seen == {
            f"external:claude-code:{ALICE}:1", f"external:codex-mcp-client:{ALICE}:1",
        }
        session = await instance.db.get_session(f"external:claude-code:{ALICE}:1")
        assert session["title"] == "claude-code (Alice)"
        assert session["trigger"] == "external"
        events = await instance.db.get_session_events(f"external:claude-code:{ALICE}:1")
        assert [e["details"]["runtime"] for e in events
                if e["event_type"] == "external_tool_call"] == [{"runtime": "claude-code"}] * 2

    async def test_without_mcp_client_the_client_is_external(self, instance, probe_allowed):
        seen = json.loads(
            (await instance.result(instance.person(), None, PROBE))["content"][0]["text"],
        )
        assert seen["session_id"] == _satellite()

    async def test_a_person_has_no_mcp_session(self, instance, probe_allowed):
        alice = instance.person()

        res = await instance.post(alice.headers(), _INITIALIZE)

        assert res.status_code == 200, res.text
        assert "mcp-session-id" not in res.headers
        assert _parse(res)["result"]["serverInfo"]["name"] == "nerve"
        # No manager keeps a session for the person.
        assert instance.manager.stateful._server_instances == {}
        assert instance.manager.stateless._server_instances == {}

    async def test_the_mcp_session_id_of_a_person_request_is_not_read(
        self, instance, probe_allowed,
    ):
        """A person's request with the Mcp-Session-Id of a token's session
        runs as the person in the person's session, and does not reach the
        token's session."""
        system_sid = await instance.connect(_system())
        alice = instance.person()

        seen = json.loads(
            (await instance.result(alice, system_sid, PROBE))["content"][0]["text"],
        )
        unknown = json.loads(
            (await instance.result(alice, "no-such-session", PROBE))["content"][0]["text"],
        )

        assert seen["session_id"] == unknown["session_id"] == _satellite()
        assert seen["actor_id"] == ALICE
        # The token keeps its MCP session, and its calls act as the system.
        token = json.loads(
            (await instance.result(_system(), system_sid, PROBE))["content"][0]["text"],
        )
        assert token["session_id"] == f"external:claude-code:{system_sid}"
        assert token["actor_id"] == instance.db.system_actor_id

    @pytest.mark.parametrize("method", ["GET", "DELETE"])
    async def test_get_and_delete_are_not_allowed(self, instance, method):
        alice = instance.person()

        # Bounded: a GET that the stateless manager served would open a
        # stream that does not end.
        res = await asyncio.wait_for(instance.client.request(method, PATH, headers={
            "Accept": "application/json, text/event-stream",
            **alice.headers(http_method=method),
        }), timeout=10)

        assert res.status_code == 405
        assert res.headers["allow"] == "POST"
        assert res.json() == {"error": PERSON_METHOD_DETAIL}
        assert await instance.db.list_sessions(limit=50) == []

    async def test_a_token_next_to_the_header_is_not_read(self, instance, probe_allowed):
        alice = instance.person()
        sid = await instance.connect(alice)

        res = await instance.call({**alice.headers(), **_system()}, sid, PROBE)

        assert res.status_code == 200, res.text
        assert json.loads(_parse(res)["result"]["content"][0]["text"])["actor_id"] == ALICE

    async def test_a_session_id_of_the_person_that_another_actor_created_is_refused(
        self, instance, probe_allowed,
    ):
        """The person's ID is part of the session ID; a row with that ID that
        another actor created is not the person's."""
        alice = instance.person()
        sid = await instance.connect(alice)
        await instance.db.create_session(
            _satellite(), source="external", actor=instance.db.system_actor,
        )

        result = await instance.result(alice, sid, PROBE)

        assert result["isError"] is True
        assert "Context error" in result["content"][0]["text"]
        assert instance.calls == []


# --------------------------------------------------------------------------- #
#  The tools that the actor context names                                      #
# --------------------------------------------------------------------------- #


def _refused(result: dict, text: str, name: str) -> None:
    """*result* is the tool error *text* for *name*."""
    assert result["isError"] is True
    assert result["content"][0]["text"] == f"{text}: {name!r}"


@pytest.mark.asyncio
class TestTheToolsOfTheActorContext:
    async def test_the_named_tools_are_listed_and_called(self, instance):
        alice = instance.person(tools=["task_list", PROBE])
        sid = await instance.connect(alice)

        assert await instance.tool_names(alice, sid) == {"task_list", PROBE}
        assert not (await instance.result(alice, sid, PROBE)).get("isError")
        assert not (await instance.result(alice, sid, "task_list")).get("isError")
        _refused(
            await instance.result(alice, sid, "task_create", {"title": "A", "content": "B"}),
            "Tool not available", "task_create",
        )
        assert len(instance.calls) == 1
        assert await instance.db.list_tasks() == []

    async def test_each_request_gets_the_tools_that_it_names(self, instance, probe_allowed):
        alice = instance.person()
        sid = await instance.connect(alice)
        narrow = alice.headers(mcp_tools=["task_list"])

        assert await instance.tool_names(narrow, sid) == {"task_list"}
        _refused(
            await instance.result(alice.headers(mcp_tools=["task_list"]), sid, PROBE),
            "Tool not available", PROBE,
        )
        assert instance.calls == []
        # The next request of the same MCP session names the probe again.
        assert not (await instance.result(alice, sid, PROBE)).get("isError")

    async def test_a_name_that_the_registry_does_not_have_is_not_offered(self, instance):
        alice = instance.person(tools=["task_list", "no_such_tool"])
        sid = await instance.connect(alice)

        assert await instance.tool_names(alice, sid) == {"task_list"}
        _refused(await instance.result(alice, sid, "no_such_tool"), "Unknown tool", "no_such_tool")

    @pytest.mark.parametrize("name", ["send_channel_message", "hoa_status"])
    async def test_a_tool_that_the_endpoint_does_not_serve_stays_out(self, instance, name):
        """The configuration leaves nothing to serve for ``send_channel_message``
        without an outbound channel, and the endpoint serves no HoA tool."""
        assert name in {spec.name for spec in build_default_registry().list(include_hoa=True)}
        alice = instance.person(tools=["task_list", name])
        sid = await instance.connect(alice)

        assert await instance.tool_names(alice, sid) == {"task_list"}
        _refused(await instance.result(alice, sid, name), "Tool not available", name)
        assert await instance.db.list_sessions(limit=50) == []

    @pytest.mark.parametrize("tools", [ABSENT, []], ids=["absent", "empty"])
    async def test_without_a_named_tool_the_client_gets_no_tool(self, instance, tools):
        alice = instance.person(tools=tools)
        sid = await instance.connect(alice)

        assert await instance.tool_names(alice, sid) == set()
        _refused(await instance.result(alice, sid, "task_list"), "Tool not available", "task_list")
        _refused(await instance.result(alice, sid, "agent_send"), "Unknown tool", "agent_send")
        assert instance.calls == []
        assert await instance.db.list_sessions(limit=50) == []


# --------------------------------------------------------------------------- #
#  Refusals                                                                    #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestRefusals:
    async def test_a_browser_session_is_refused(self, instance):
        browser = instance.person(source="web", method="gateway_session")

        res = await instance.post(browser.headers(), _INITIALIZE)

        assert res.status_code == 403
        assert res.json() == {"error": PERSON_CREDENTIAL_DETAIL}
        assert await instance.db.list_sessions(limit=50) == []

    @pytest.mark.parametrize("credential", [
        {"source": "api", "method": "gateway_session"},
        {"source": "web", "method": "api_token"},
    ])
    async def test_only_the_api_token_pair_is_accepted(self, instance, credential):
        res = await instance.post(instance.person(**credential).headers(), _INITIALIZE)
        assert res.status_code == 403

    async def test_a_header_that_fails_the_check_is_refused(self, instance):
        alice = instance.person()
        other_target = alice.headers(target="/mcp/v1/other")

        res = await instance.post(other_target, _INITIALIZE)

        assert res.status_code == 401
        assert res.json() == {"error": REFUSED_DETAIL}

    async def test_a_forged_signature_is_refused(self, instance, tmp_path):
        forged = Person(Signer(tmp_path / "other-keys.json"), ALICE, "Alice")

        res = await instance.post(forged.headers(), _INITIALIZE)

        assert res.status_code == 401
        assert res.json() == {"error": REFUSED_DETAIL}

    async def test_an_assertion_is_accepted_once(self, instance):
        headers = instance.person().headers()

        first = await instance.post(headers, _INITIALIZE)
        again = await instance.post(headers, _INITIALIZE)

        assert first.status_code == 200
        assert again.status_code == 401
        assert again.json() == {"error": REFUSED_DETAIL}

    async def test_two_headers_are_refused(self, instance):
        headers = httpx.Headers([
            (ACTOR_CONTEXT_HEADER, instance.person().headers()[ACTOR_CONTEXT_HEADER]),
            (ACTOR_CONTEXT_HEADER, instance.person(BOB, "Bob").headers()[ACTOR_CONTEXT_HEADER]),
            ("Content-Type", "application/json"),
            ("Accept", "application/json, text/event-stream"),
        ])
        res = await instance.client.post(PATH, json=_INITIALIZE, headers=headers)
        assert res.status_code == 401

    async def test_without_the_key_file_the_header_is_refused(self, instance):
        from nerve.config import get_config

        headers = instance.person().headers()
        get_config().auth.external.gateway_jwks_file = None

        res = await instance.post({**headers, **_system()}, _INITIALIZE)

        assert res.status_code == 403
        assert res.json() == {"error": NO_KEY_FILE_DETAIL}

    @pytest.mark.parametrize(("member", "detail"), [
        ("task_list", "is not a JSON array"),
        (None, "is not a JSON array"),
        ({"task_list": True}, "is not a JSON array"),
        ([1], "has a name that is not a tool name"),
        (["task list"], "has a name that is not a tool name"),
        (["x" * 129], "has a name that is not a tool name"),
        ([f"tool_{i}" for i in range(65)], "has more than 64 names"),
        (["task_list", "task_read", "task_list"], "has a name more than once"),
    ], ids=["string", "null", "object", "number", "space", "long", "65", "twice"])
    async def test_an_mcp_tools_of_another_form_is_refused(self, instance, member, detail):
        res = await instance.post(instance.person().headers(mcp_tools=member), _INITIALIZE)

        assert res.status_code == 401
        assert res.json() == {"error": f"The actor context mcp_tools {detail}"}
        assert res.headers["www-authenticate"] == 'Bearer realm="nerve-mcp"'
        assert "mcp-session-id" not in res.headers

    @pytest.mark.parametrize("member", [
        None, 1, ["claude-code"], "", "x" * 65, "claude code", "claude/code", "clâude",
    ], ids=["null", "number", "array", "empty", "65", "space", "slash", "non-ascii"])
    async def test_an_mcp_client_of_another_form_is_refused(self, instance, member):
        res = await instance.post(instance.person().headers(mcp_client=member), _INITIALIZE)

        assert res.status_code == 401
        assert res.json() == {"error": "The actor context mcp_client is not a client name"}
        assert res.headers["www-authenticate"] == 'Bearer realm="nerve-mcp"'
        assert await instance.db.list_sessions(limit=50) == []

    async def test_a_later_request_with_an_mcp_tools_of_another_form_is_refused(
        self, instance, probe_allowed,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)

        res = await instance.call(alice.headers(mcp_tools="task_list"), sid, PROBE)

        assert res.status_code == 401
        assert instance.calls == []
        assert await instance.db.list_sessions(limit=50) == []


# --------------------------------------------------------------------------- #
#  auth.external.verification: log                                             #
# --------------------------------------------------------------------------- #


@pytest.fixture
def log_mode(instance):
    """The web API uses a header that fails the check, and logs the failure."""
    get_config().auth.external.verification = "log"


@pytest.mark.asyncio
class TestVerificationLog:
    async def test_a_header_that_passes_the_check_is_served(
        self, instance, log_mode, probe_allowed,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)

        seen = json.loads((await instance.result(alice, sid, PROBE))["content"][0]["text"])

        assert seen["actor_id"] == ALICE
        assert seen["session_id"] == _satellite()

    @pytest.mark.parametrize("failure", ["signature", "target", "replay"])
    async def test_a_header_that_fails_the_check_is_refused(
        self, instance, log_mode, probe_allowed, tmp_path, failure,
    ):
        alice = instance.person()
        sid = await instance.connect(alice)
        if failure == "signature":
            headers = Person(Signer(tmp_path / "other-keys.json"), ALICE, "Alice").headers()
        elif failure == "target":
            headers = alice.headers(target="/mcp/v1/other")
        else:
            headers = alice.headers()
            assert not (await instance.result(headers, sid, PROBE)).get("isError")
            instance.calls.clear()

        res = await instance.call(headers, sid, PROBE)

        assert res.status_code == 403
        assert res.json() == {"error": UNVERIFIED_DETAIL}
        assert instance.calls == []
        if failure != "replay":
            assert await instance.db.list_sessions(limit=50) == []

    @pytest.mark.parametrize("principal", ["person", "system"])
    async def test_a_header_that_fails_the_check_changes_no_actor(
        self, instance, log_mode, tmp_path, principal,
    ):
        """A forged header that renames a person, or that names the system
        actor, is refused with 403 before the actor is resolved."""
        alice = instance.person()
        await instance.connect(alice)
        target = ALICE if principal == "person" else instance.db.system_actor_id
        before = await instance.db.get_actor_ref(target)
        forged = Person(Signer(tmp_path / "other-keys.json"), target, "Mallory")

        res = await instance.post(forged.headers(), _INITIALIZE)

        assert res.status_code == 403
        assert res.json() == {"error": UNVERIFIED_DETAIL}
        assert await instance.db.get_actor_ref(target) == before

    async def test_without_a_usable_key_set_the_header_is_refused(self, instance, log_mode):
        instance.signer.key_file.write_text("{}", encoding="utf-8")

        res = await instance.post(instance.person().headers(), _INITIALIZE)

        assert res.status_code == 403
        assert res.json() == {"error": UNVERIFIED_DETAIL}
        assert "mcp-session-id" not in res.headers


# --------------------------------------------------------------------------- #
#  Callers without the header, and the tokens                                  #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestTokensInExternalMode:
    async def test_a_header_token_works_as_before(self, instance, probe_allowed):
        sid = await instance.connect(_system())

        seen = json.loads((await instance.result(_system(), sid, PROBE))["content"][0]["text"])

        assert seen["session_id"] == f"external:claude-code:{sid}"
        assert seen["actor_id"] == instance.db.system_actor_id
        assert seen["cause_id"] is None

    async def test_a_query_token_is_refused(self, instance):
        token = create_system_token(_SECRET)

        res = await instance.post({}, _INITIALIZE, url=f"{PATH}?token={token}")

        assert res.status_code == 401
        assert res.json() == {"error": QUERY_TOKEN_REFUSED_DETAIL}

    async def test_no_header_and_no_token_is_refused(self, instance):
        res = await instance.post({}, _INITIALIZE)
        assert res.status_code == 401


# --------------------------------------------------------------------------- #
#  Local mode                                                                  #
# --------------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def local_instance(tmp_path, wire_identity_store):
    signer, db, engine, manager, app, calls = await _serve(
        tmp_path, wire_identity_store, key_file=True, middleware=False,
    )
    try:
        async with _running(manager):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
            ) as client:
                yield Instance(db, engine, client, signer, calls)
    finally:
        await db.close()
        set_config(NerveConfig())


@pytest.mark.asyncio
class TestLocalMode:
    async def test_the_header_is_not_read(self, local_instance, probe_allowed):
        alice = local_instance.person()

        anonymous = await local_instance.post(alice.headers(), _INITIALIZE)
        assert anonymous.status_code == 401

        sid = await local_instance.connect({**alice.headers(), **_system()})
        seen = json.loads(
            (await local_instance.result(_system(), sid, PROBE))["content"][0]["text"],
        )
        assert seen["actor_id"] == local_instance.db.system_actor_id

    async def test_a_query_token_is_accepted(self, local_instance):
        token = create_system_token(_SECRET)

        res = await local_instance.post({}, _INITIALIZE, url=f"{PATH}?token={token}")

        assert res.status_code == 200, res.text
        assert res.headers.get("mcp-session-id")

    async def test_tools_list_is_the_whole_registry(self, local_instance):
        sid = await local_instance.connect(_system())
        names = await local_instance.tool_names(_system(), sid)
        assert GATEWAY_TOOLS - HANDOFF < names and "notify" in names
        assert not HANDOFF & names


# --------------------------------------------------------------------------- #
#  The loopback listener                                                       #
# --------------------------------------------------------------------------- #


async def _loopback(tmp_path, wire_identity_store, *, external_mode: bool):
    """The loopback listener as the lifespan builds it: the deferred mount
    in an app of its own, on a socket bound to 127.0.0.1."""
    signer, db, _engine, manager, app, _calls = await _serve(
        tmp_path, wire_identity_store, key_file=external_mode, middleware=False,
    )
    return SimpleNamespace(signer=signer, db=db, manager=manager, app=app)


@pytest.mark.asyncio
class TestLoopbackListener:
    async def _send(self, listener, headers: dict, query: str = "") -> httpx.Response:
        server = await McpLoopbackServer.start(listener.app)
        try:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{server.port}", trust_env=False,
            ) as client:
                return await client.post(f"{PATH}{query}", json=_INITIALIZE, headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                    **headers,
                })
        finally:
            await server.close()

    @pytest.mark.parametrize("external_mode", [True, False], ids=["external", "local"])
    async def test_the_header_is_refused(
        self, tmp_path, wire_identity_store, monkeypatch, external_mode,
    ):
        if external_mode:
            monkeypatch.setenv(AUTH_MODE_ENV, AUTH_MODE_EXTERNAL)
            pin_auth_mode(AUTH_MODE_EXTERNAL)
        listener = await _loopback(tmp_path, wire_identity_store, external_mode=external_mode)
        alice = Person(listener.signer, ALICE, "Alice")
        try:
            async with _running(listener.manager):
                res = await self._send(listener, {**alice.headers(), **_system()})
                # The token next to the header opened no MCP session.
                opened = dict(listener.manager.stateful._server_instances)
        finally:
            await listener.db.close()
            set_config(NerveConfig())

        assert res.status_code == 403
        assert res.json() == {"error": LOOPBACK_DETAIL}
        assert opened == {}

    async def test_external_mode_takes_the_header_token_not_the_query(
        self, tmp_path, wire_identity_store, external,
    ):
        listener = await _loopback(tmp_path, wire_identity_store, external_mode=True)
        token = create_system_token(_SECRET)
        try:
            async with _running(listener.manager):
                header = await self._send(listener, _system())
                query = await self._send(listener, {}, f"?token={token}")
        finally:
            await listener.db.close()
            set_config(NerveConfig())

        assert header.status_code == 200, header.text
        assert header.headers.get("mcp-session-id")
        assert query.status_code == 401
        assert query.json() == {"error": QUERY_TOKEN_REFUSED_DETAIL}

    async def test_local_mode_takes_the_query_token(self, tmp_path, wire_identity_store):
        listener = await _loopback(tmp_path, wire_identity_store, external_mode=False)
        token = create_system_token(_SECRET)
        try:
            async with _running(listener.manager):
                query = await self._send(listener, {}, f"?token={token}")
        finally:
            await listener.db.close()
            set_config(NerveConfig())

        assert query.status_code == 200, query.text

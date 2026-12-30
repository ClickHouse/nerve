"""The session search of a person's MCP client: ``session_search``.

Through the MCP part of ``create_app()`` (see ``tests/test_mcp_person_calls.py``)
with a real engine and database: the tool finds the sessions of the web
panel by title and by message text, and only a person's client whose actor
context names it gets the tool.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from nerve.agent.tools import build_default_registry
from nerve.mcp_server.handoff import AGENT_SEND, AGENT_SESSION
from nerve.mcp_server.session_tools import (
    BAD_QUERY,
    EXCERPT_MAX_CHARS,
    NUL_IN_QUERY,
    SESSION_SEARCH,
)
from nerve.session_origin import TRIGGER_CHAT, Origin, cron_origin
from tests.test_mcp_handoff import (  # noqa: F401 (fixtures)
    _read,
    _send,
    _settle,
    alice_actor,
    bob_actor,
    runtime,
)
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

TOOLS = ["task_list", AGENT_SEND, AGENT_SESSION, SESSION_SEARCH]


def _payload(result: dict) -> dict:
    assert not result.get("isError"), result
    return json.loads(result["content"][0]["text"])


async def _search(instance, person, **args) -> dict:
    return _payload(await instance.result(person, None, SESSION_SEARCH, args))


def _ids(found: dict) -> list[str]:
    return [entry["session_id"] for entry in found["sessions"]]


class _Sessions:
    """Sessions as the web UI and the scheduler make them, each with its own
    ``updated_at`` (the order of :meth:`add`, the newest last), all older
    than the person's satellite session of the MCP client."""

    def __init__(self, instance) -> None:
        self.instance = instance
        self.added = 0

    async def add(self, session_id: str, *, title: str | None = None, owner=None,
                  source: str = "web", origin: Origin | None = None,
                  messages: tuple = ()) -> str:
        db = self.instance.db
        owner = owner or alice_actor()
        if owner.is_human:
            await db.ensure_external_actor(owner.actor_id, owner.display_name)
        await self.instance.engine.sessions.get_or_create(
            session_id, title=title, source=source, actor=owner,
            origin=origin or Origin(TRIGGER_CHAT),
        )
        # Each message is (role, content) or (role, content, created_at).
        for role, content, *created_at in messages:
            await db.add_message(
                session_id, role, content, actor=owner if role == "user" else None,
                created_at=created_at[0] if created_at else None,
            )
        self.added += 1
        await db._write(
            "UPDATE sessions SET updated_at = ? WHERE id = ?",
            (f"2000-01-01T10:{self.added:02d}:00+00:00", session_id),
        )
        return session_id


@pytest.fixture
def sessions(instance):
    return _Sessions(instance)


# --------------------------------------------------------------------------- #
#  Who gets the tool                                                           #
# --------------------------------------------------------------------------- #


def test_the_agents_own_sessions_do_not_get_it():
    names = {spec.name for spec in build_default_registry().list(include_hoa=True)}
    assert SESSION_SEARCH not in names


@pytest.mark.asyncio
class TestWhoGetsTheTool:
    async def test_a_person_whose_mcp_tools_name_it_gets_it(self, instance):
        alice = instance.person(tools=TOOLS)
        assert SESSION_SEARCH in await instance.tool_names(alice, None)
        # The person's satellite session of the client is a session too.
        assert _ids(await _search(instance, alice)) == [_satellite()]

    async def test_a_person_whose_mcp_tools_do_not_name_it_does_not(self, instance):
        alice = instance.person(tools=["task_list", AGENT_SEND, AGENT_SESSION])

        assert SESSION_SEARCH not in await instance.tool_names(alice, None)
        refused = await instance.result(alice, None, SESSION_SEARCH, {})
        assert refused["isError"] is True
        assert refused["content"][0]["text"] == f"Unknown tool: {SESSION_SEARCH!r}"

    async def test_a_token_client_does_not_get_it(self, instance):
        sid = await instance.connect(_system())

        assert SESSION_SEARCH not in await instance.tool_names(_system(), sid)
        refused = await instance.result(_system(), sid, SESSION_SEARCH, {})
        assert refused["isError"] is True
        assert refused["content"][0]["text"] == f"Unknown tool: {SESSION_SEARCH!r}"

    async def test_local_mode_does_not_get_it(self, local_instance):
        sid = await local_instance.connect(_system())
        assert SESSION_SEARCH not in await local_instance.tool_names(_system(), sid)


@pytest.mark.asyncio
async def test_the_handler_refuses_a_caller_that_is_not_a_person(instance):
    """Defense in depth, as for the hand-off tools."""
    from nerve.agent.tools import ToolContext
    from nerve.mcp_server.handoff import ONLY_FOR_A_PERSON
    from nerve.mcp_server.session_tools import session_search_handler

    ctx = ToolContext(
        session_id="any", db=instance.db, engine=instance.engine,
        actor=instance.db.system_actor,
    )
    result = await session_search_handler(ctx, {})

    assert result.is_error is True
    assert result.content[0]["text"] == ONLY_FOR_A_PERSON


# --------------------------------------------------------------------------- #
#  What it finds                                                               #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestWhatItFinds:
    async def test_without_a_query_the_newest_sessions_come_first(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        for n in range(3):
            await sessions.add(f"web-{n}", title=f"Chat {n}")

        found = await _search(instance, alice)

        assert _ids(found) == [_satellite(), "web-2", "web-1", "web-0"]
        assert found["truncated"] is False
        assert all("match" not in e and "excerpt" not in e for e in found["sessions"])

    async def test_the_fields_of_an_entry(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add(
            "web-1", title="Quarterly report", owner=bob_actor(),
            messages=(("user", "write it"), ("assistant", "done")),
        )

        [entry] = (await _search(instance, alice, query="quarterly"))["sessions"]

        assert entry == {
            "session_id": "web-1",
            "title": "Quarterly report",
            "source": "web",
            "trigger": "chat",
            "created_by": "Bob",
            "updated_at": "2000-01-01T10:01:00+00:00",
            "message_count": 2,
            "archived": False,
            "running": False,
            "waiting_for_answer": False,
            "match": "title",
        }

    async def test_a_title_match(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Deploy the app", messages=(("user", "deploy it"),))
        await sessions.add("web-2", title="Lunch plans")

        found = await _search(instance, alice, query="  DEPLOY  ")

        assert _ids(found) == ["web-1"]
        [entry] = found["sessions"]
        assert entry["match"] == "title"
        assert "excerpt" not in entry

    async def test_a_message_match_has_an_excerpt_of_the_newest_matching_message(
        self, instance, sessions,
    ):
        alice = instance.person(tools=TOOLS)
        before, after = "a" * 300, "b" * 300
        await sessions.add("web-1", title="Notes", messages=(
            ("user", "the old invoice number"),
            ("assistant", f"{before} Invoice 4111 {after}"),
            ("user", "unrelated"),
        ))
        await sessions.add("web-2", title="Other", messages=(("user", "nothing here"),))

        found = await _search(instance, alice, query="invoice")

        assert _ids(found) == ["web-1"]
        [entry] = found["sessions"]
        assert entry["match"] == "message"
        excerpt = entry["excerpt"]
        assert len(excerpt) == EXCERPT_MAX_CHARS
        # Around the first match of the newest matching message.
        assert "Invoice 4111" in excerpt
        assert excerpt.startswith("a") and excerpt.endswith("b")
        start = excerpt.index("Invoice")
        assert abs(start - (len(excerpt) - start - len("Invoice"))) <= 1

    async def test_the_newest_matching_message_is_the_last_one_of_the_transcript(
        self, instance, sessions,
    ):
        """An import keeps the time of each message, so a message that is
        stored later can be older. The transcript orders by (created_at, id)."""
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Notes", messages=(
            ("assistant", "needle completed", "2026-12-01 10:05:00"),
            ("assistant", "needle pending", "2026-12-01 10:01:00"),
        ))
        [newest] = (await instance.db.get_message_page("web-1", limit=1))[0]
        assert newest["content"] == "needle completed"

        [entry] = (await _search(instance, alice, query="needle"))["sessions"]

        assert entry["excerpt"] == "needle completed"

    @pytest.mark.parametrize("where", ["start", "end", "short"])
    async def test_the_excerpt_stays_in_the_message(self, instance, sessions, where):
        alice = instance.person(tools=TOOLS)
        text = {
            "start": "Invoice " + "x" * 400,
            "end": "x" * 400 + " invoice",
            "short": "an invoice",
        }[where]
        await sessions.add("web-1", title="Notes", messages=(("assistant", text),))

        [entry] = (await _search(instance, alice, query="invoice"))["sessions"]

        expected = {
            "start": text[:EXCERPT_MAX_CHARS],
            "end": text[-EXCERPT_MAX_CHARS:],
            "short": text,
        }[where]
        assert entry["excerpt"] == expected

    async def test_only_user_and_assistant_messages_are_searched(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Notes", messages=(
            ("system", "the code word is pelican"),
            ("tool", "pelican"),
        ))

        assert _ids(await _search(instance, alice, query="pelican")) == []

    @pytest.mark.parametrize("query,stored", [
        ("50%", "500 users"),
        ("a_b", "axb"),
        ("x\\", "xy"),
        ("%", "no percent sign"),
        ("_", "no underscore"),
    ])
    async def test_like_wildcards_in_the_query_are_plain_characters(
        self, instance, sessions, query, stored,
    ):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title=stored, messages=(("user", stored),))
        await sessions.add("web-2", title=f"has {query} in it")

        found = await _search(instance, alice, query=query)

        assert _ids(found) == ["web-2"]
        assert found["sessions"][0]["match"] == "title"

    async def test_case_is_equal_for_a_to_z_only(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Notes", messages=(("user", "ÉCOLE Deploy"),))

        assert _ids(await _search(instance, alice, query="deploy")) == ["web-1"]
        assert _ids(await _search(instance, alice, query="école")) == []
        [entry] = (await _search(instance, alice, query="ÉCOLE"))["sessions"]
        assert entry["excerpt"] == "ÉCOLE Deploy"

    async def test_archived_sessions_only_with_include_archived(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Old deploy")
        await sessions.add("web-2", title="New deploy")
        assert await instance.engine.sessions.archive_session("web-1")

        default = await _search(instance, alice, query="deploy")
        with_archived = await _search(instance, alice, query="deploy", include_archived=True)

        assert _ids(default) == ["web-2"]
        assert set(_ids(with_archived)) == {"web-1", "web-2"}
        archived = {e["session_id"]: e["archived"] for e in with_archived["sessions"]}
        assert archived == {"web-1": True, "web-2": False}

    async def test_include_archived_also_finds_an_archived_cron_session(
        self, instance, sessions,
    ):
        """The archived list of the web panel leaves it out; it opens by its ID."""
        alice = instance.person(tools=TOOLS)
        session_id = await sessions.add(
            "cron:daily-digest:20261201T0700", title="Daily digest",
            owner=instance.db.system_actor, source="cron", origin=cron_origin("daily-digest"),
        )
        assert await instance.engine.sessions.archive_session(session_id)
        assert session_id not in {s["id"] for s in await instance.db.list_archived_sessions()}

        default = await _search(instance, alice, query="digest")
        with_archived = await _search(instance, alice, query="digest", include_archived=True)

        assert _ids(default) == []
        assert _ids(with_archived) == [session_id]
        assert with_archived["sessions"][0]["archived"] is True

    async def test_limit_and_truncated(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        for n in range(4):
            await sessions.add(f"web-{n}", title=f"Report {n}")

        two = await _search(instance, alice, query="report", limit=2)
        four = await _search(instance, alice, query="report", limit=4)

        assert _ids(two) == ["web-3", "web-2"] and two["truncated"] is True
        assert len(four["sessions"]) == 4 and four["truncated"] is False

    async def test_the_default_limit_is_20(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        for n in range(21):
            await sessions.add(f"web-{n}", title=f"Report {n}")

        found = await _search(instance, alice, query="report")

        assert _ids(found) == [f"web-{n}" for n in range(20, 0, -1)]
        assert found["truncated"] is True

    @pytest.mark.parametrize("args", [
        {"limit": 0}, {"limit": 51}, {"query": ""},
        {"other": 1},
    ])
    async def test_arguments_outside_the_schema_are_refused(self, instance, args):
        alice = instance.person(tools=TOOLS)

        refused = await instance.result(alice, None, SESSION_SEARCH, args)

        assert refused["isError"] is True
        assert "Invalid arguments" in refused["content"][0]["text"]

    @pytest.mark.parametrize("query", ["   ", "x" * 201, "  " + "x" * 201 + "  "])
    async def test_a_query_of_only_spaces_or_too_long_is_refused(self, instance, query):
        alice = instance.person(tools=TOOLS)

        refused = await instance.result(alice, None, SESSION_SEARCH, {"query": query})

        assert refused["isError"] is True
        assert refused["content"][0]["text"] == BAD_QUERY

    async def test_the_limit_of_200_characters_applies_after_the_strip(
        self, instance, sessions,
    ):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="y" + "x" * 200)

        found = await _search(instance, alice, query="   " + "x" * 200 + "   ")

        assert _ids(found) == ["web-1"]

    async def test_a_query_with_u0000_is_refused(self, instance, sessions):
        """SQLite's LIKE stops a pattern at U+0000, so the query would match
        titles that do not contain it."""
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Thread")

        refused = await instance.result(alice, None, SESSION_SEARCH, {"query": "\x00absent"})

        assert refused["isError"] is True
        assert refused["content"][0]["text"] == NUL_IN_QUERY

    async def test_a_system_session_is_found(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add(
            "cron:daily-digest:20261214T0700", title="Daily digest",
            owner=instance.db.system_actor, source="cron",
            origin=cron_origin("daily-digest"),
            messages=(("user", "write the digest"), ("assistant", "The digest is ready")),
        )

        found = await _search(instance, alice, query="digest is ready")

        [entry] = found["sessions"]
        assert entry["session_id"] == "cron:daily-digest:20261214T0700"
        assert entry["source"] == "cron" and entry["trigger"] == "cron"
        assert entry["match"] == "message"

    async def test_the_sessions_of_each_person_are_found(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Alice's report", owner=alice_actor())
        await sessions.add("web-2", title="Bob's report", owner=bob_actor())

        found = await _search(instance, alice, query="report")

        assert {e["session_id"]: e["created_by"] for e in found["sessions"]} == {
            "web-1": "Alice", "web-2": "Bob",
        }


# --------------------------------------------------------------------------- #
#  Status fields                                                               #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestStatus:
    async def test_a_running_session(self, instance, runtime):
        alice = instance.person(tools=TOOLS)
        runtime.gate = asyncio.Event()
        sent = await _send(instance, alice, None, "a slow job")
        await asyncio.wait_for(runtime.started.wait(), 5)

        [entry] = (await _search(instance, alice, query="slow job"))["sessions"]
        runtime.gate.set()
        await _read(instance, alice, None, sent["session_id"])
        await _settle(instance, sent["session_id"])
        [after] = (await _search(instance, alice, query="slow job"))["sessions"]

        assert entry["session_id"] == sent["session_id"]
        assert entry["running"] is True and entry["waiting_for_answer"] is False
        assert entry["trigger"] == "external"
        assert after["running"] is False

    async def test_a_session_with_an_open_question(self, instance, sessions):
        alice = instance.person(tools=TOOLS)
        await sessions.add("web-1", title="Deploy")
        await instance.db.create_notification(
            "n-1", "web-1", "question", "Which region?", options=["eu", "us"],
        )

        [entry] = (await _search(instance, alice, query="deploy"))["sessions"]
        state = _payload(await instance.result(
            alice, None, AGENT_SESSION, {"session_id": "web-1"},
        ))

        assert entry["waiting_for_answer"] is True and entry["running"] is False
        assert state["status"] == "waiting_for_answer"


# --------------------------------------------------------------------------- #
#  The IDs work with the hand-off tools                                        #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_long_cron_session_id_works_with_agent_session_and_agent_send(
    instance, runtime,
):
    """A cron job with a long ID gives a session ID of more than 128
    characters. The ID that session_search returns goes to agent_session
    and agent_send as it is."""
    alice = instance.person(tools=TOOLS)
    job_id = "nightly-" + "x" * 120
    session = await instance.engine.sessions.create_cron_session(
        job_id, "20261214T0700", actor=instance.db.system_actor,
    )
    session_id = session["id"]
    assert len(session_id) > 128
    runtime.answer = "the run is done"
    await instance.engine.run(
        session_id, "run the nightly job", source="cron", channel="cron",
        actor=instance.db.system_actor,
    )

    [entry] = (await _search(instance, alice, query="nightly job"))["sessions"]
    read = _payload(await instance.result(
        alice, None, AGENT_SESSION, {"session_id": entry["session_id"]},
    ))
    runtime.answer = "run again"
    sent = await _send(instance, alice, None, "run it again", entry["session_id"])
    again = await _read(instance, alice, None, session_id)
    await _settle(instance, session_id)

    assert entry["session_id"] == session_id
    assert read["status"] == "done" and read["answer"] == "the run is done"
    assert sent == {"session_id": session_id, "status": "running"}
    assert again["status"] == "done" and again["answer"] == "run again"

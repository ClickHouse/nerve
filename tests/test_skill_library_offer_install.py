"""The tool ``library_offer_install``: the install card of the web chat.

The agent offers items of the library; the person ticks them and clicks
Install or Not now on a card. Nerve installs the ticked items in the name of
the person who clicked, never of the session's cause. The pause goes through
the session's interaction hub, as ``ask_form`` does.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from urllib.parse import parse_qs
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio

import nerve.config as cfg
from nerve.agent.interactive import (
    InteractiveToolHandler,
    get_handler,
    register_handler,
    unregister_handler,
)
from nerve.agent.prompts import onboarding_prompt
from nerve.agent.tools.claude_sdk_adapter import build_session_mcp_server
from nerve.agent.tools.handlers import build_default_registry
from nerve.agent.tools.handlers.library import (
    LOCKED,
    NO_CARD,
    NO_LIBRARY,
    NOT_PERSON,
    library_offer_install_handler,
)
from nerve.agent.tools.handlers.skills import skill_get_handler
from nerve.agent.tools.registry import ToolContext
from nerve.channels.router import ChannelRouter
from nerve.config import NerveConfig
from nerve.identity import ACTOR_KIND_HUMAN, ACTOR_KIND_SYSTEM, Actor
from nerve.memory import loom_prompts
from nerve.skills.install_offers import INSTALL_FAILED_SENTENCE, INSTALL_SENTENCES
from nerve.skills.library import (
    REASON_ITEM_NOT_AVAILABLE,
    REASON_LIMIT_EXCEEDED,
    REASON_NOT_TURNED_ON,
    REASON_PRINCIPAL_REFUSED,
    LibraryWriteError,
    parse_library,
)
from nerve.skills.library_browse import LibraryBrowser
from nerve.skills.library_proposals import LIBRARY_GUIDANCE, OFFER_INSTALL_TOOL
from tests.test_mcp_server import _invoke_call_tool
from tests.test_skill_library import _engine, _initialize, _session
from tests.test_skill_library_browse import BrowsingGateway
from tests.test_skill_library_proposals import _config, _document, _json, _library

SID = "web-0001"
#: The person who clicks, and another person: the session's cause.
CLICKER = Actor("11111111-1111-4111-8111-111111111111", ACTOR_KIND_HUMAN)
CAUSE = "22222222-2222-4222-8222-222222222222"
#: Available in the browse answer, and not in the agent's document.
MEETING = "@nerve/meeting-notes"
#: Available in the browse answer, and installed by the console.
HANDOVER = "@org/handover-notes"
#: Required in the browse answer and in the document.
RELEASE = "@nerve/release-notes"
#: Installed by default in the browse answer, and not in the document.
TEAM = "@org/team-default"
#: Not in the browse answer.
UNKNOWN = "@org/not-there"
#: Available in the browse answer once the test adds it.
DECK = "@org/deck"


@pytest.fixture
def external(monkeypatch):
    monkeypatch.setenv("NERVE_AUTH_MODE", "external")


@pytest.fixture
def hub():
    messages: list[tuple[str, dict]] = []

    async def broadcast(channel: str, message: dict) -> None:
        messages.append((channel, message))

    handler = InteractiveToolHandler(SID, broadcast, interactive_capable=True)
    handler.messages = messages  # type: ignore[attr-defined]
    register_handler(SID, handler)
    yield handler
    unregister_handler(SID)


class IdBrowse:
    """The browse route of the MCP gateway for a lookup by id: a page of the
    one item with that id, or an empty page."""

    def __init__(self) -> None:
        self.queries: list[dict[str, list[str]]] = []
        self.items = {item["id"]: item for item in _json("browse.json")["items"]}

    def add(self, item_id: str, **changes) -> None:
        self.items[item_id] = {**self.items[HANDOVER], "id": item_id, **changes}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "GET" and request.url.path == "/library/browse"
        query = parse_qs(request.url.query.decode(), keep_blank_values=True)
        self.queries.append(query)
        found = [self.items[i] for i in query.get("id", []) if i in self.items]
        tags = sorted({tag for item in found for tag in item["tags"]})
        return httpx.Response(200, json={
            "schemaVersion": 2, "items": found, "tags": [{"tag": tag, "count": 1} for tag in tags],
            "total": len(found), "page": 1, "pages": 1,
        })


@pytest_asyncio.fixture
async def rig(tmp_path, external):
    """The library without the meeting notes in the document, the browse
    route with an extra Available item, and an engine whose install is a
    mock."""
    browse = IdBrowse()
    browse.add(DECK, name="Slide deck", description="", tags=[], version=4)
    browse.add(TEAM, availability="default")
    library = _library(tmp_path, transport=httpx.MockTransport(browse))
    library.catalog = parse_library(
        _document(items=[i for i in _json("document.json")["items"] if i["id"] != MEETING]),
    )
    engine = SimpleNamespace(
        library=library, library_browser=LibraryBrowser(library), config=_config(),
        install_library_item=AsyncMock(), add_session_skills=lambda session_id, skill_ids: None,
        runs_unattended=lambda session_id: False,
    )
    yield SimpleNamespace(engine=engine, browse=browse, library=library)
    await library.close()


def _ctx(rig) -> ToolContext:
    return ToolContext(session_id=SID, engine=rig.engine, db=MagicMock(), cause=CAUSE)


async def _offer(hub, rig, args: dict, ctx: ToolContext | None = None) -> tuple[asyncio.Task, dict]:
    """Start the call and wait until the card is out."""
    task = asyncio.create_task(library_offer_install_handler(ctx or _ctx(rig), args))
    for _ in range(400):
        if hub.has_pending:
            break
        if task.done():
            raise AssertionError(f"the card never showed: {task.result().text_content}")
        await asyncio.sleep(0.005)
    else:
        raise AssertionError("the card never showed")
    event = next(m for (_c, m) in hub.messages if m["type"] == "interaction")
    return task, event


def _payload(result) -> dict:
    return json.loads(result.text_content.splitlines()[-1])


@pytest.mark.asyncio
class TestTheCard:
    async def test_the_card_shows_the_library_text_and_installs_in_the_clickers_name(self, hub, rig):
        task, event = await _offer(hub, rig, {
            "items": [MEETING, DECK, HANDOVER, RELEASE, TEAM, MEETING],
            "reason": "These fit\n the  release work.",
        })
        assert event["interaction_type"] == "library_install"
        assert event["tool_name"] == OFFER_INSTALL_TOOL
        # The library's own text, in the order of the call, with no repeat.
        assert event["tool_input"] == {
            "reason": "These fit the release work.",
            "items": [
                {
                    "id": MEETING, "name": "Meeting notes",
                    "description": "Write the notes of a meeting from its transcript.",
                    "version": 1, "tags": ["meetings", "writing"],
                },
                {"id": DECK, "name": "Slide deck", "description": "", "version": 4, "tags": []},
            ],
        }
        assert hub.pending_interaction_types() == ["library_install"]
        assert hub.resolve(event["interaction_id"], {"install": [DECK, "@org/forged"]}, answered_by=CLICKER)
        result = await task
        assert not result.is_error
        rig.engine.install_library_item.assert_awaited_once_with(DECK, CLICKER.actor_id)
        payload = _payload(result)
        assert payload == result.structured
        assert payload == {
            "outcome": "installed", "items": event["tool_input"]["items"],
            "installed": [DECK], "not_on": [], "failed": [], "not_chosen": [MEETING],
            "sent": [],
            "left_out": [
                {"id": HANDOVER, "why": "installed"},
                {"id": RELEASE, "why": "installed"},
                {"id": TEAM, "why": "not_offered"},
            ],
        }
        text = result.text_content
        assert f"Installed and on, in the name of the person: {DECK}." in text
        assert f"Not installed, the person did not tick them: {MEETING}." in text
        assert f"installed on this agent already: {HANDOVER}, {RELEASE}." in text
        assert f"does not offer it to this agent: {TEAM}." in text
        # The installed items need no lookup.
        assert rig.browse.queries == [{"id": [i]} for i in (MEETING, DECK, TEAM)]

    async def test_not_now_installs_nothing(self, hub, rig):
        task, event = await _offer(hub, rig, {"items": [MEETING, DECK], "reason": "They fit."})
        hub.resolve(event["interaction_id"], {"install": []}, answered_by=CLICKER)
        result = await task
        assert not result.is_error
        rig.engine.install_library_item.assert_not_awaited()
        assert _payload(result)["outcome"] == "declined"
        assert _payload(result)["not_chosen"] == [MEETING, DECK]
        assert "chose not to install these skills" in result.text_content
        assert "Do not offer them again in this session" in result.text_content

    @pytest.mark.parametrize("answer", [None, {}, {"install": "all"}, {"install": ["@org/other"]}])
    async def test_an_answer_that_ticks_nothing_on_the_card_is_not_now(self, hub, rig, answer):
        task, event = await _offer(hub, rig, {"items": [MEETING], "reason": "It fits."})
        hub.resolve(event["interaction_id"], answer, answered_by=CLICKER)
        result = await task
        rig.engine.install_library_item.assert_not_awaited()
        assert _payload(result)["outcome"] == "declined"

    @pytest.mark.parametrize("clicker", [None, Actor("nerve-system", ACTOR_KIND_SYSTEM)])
    async def test_an_answer_from_no_person_installs_nothing(self, hub, rig, clicker):
        task, event = await _offer(hub, rig, {"items": [MEETING], "reason": "It fits."})
        hub.resolve(event["interaction_id"], {"install": [MEETING]}, answered_by=clicker)
        result = await task
        assert result.is_error and result.structured["error"]["code"] == NOT_PERSON
        rig.engine.install_library_item.assert_not_awaited()

    async def test_each_failed_install_says_why_and_the_others_go_on(self, hub, rig):
        reasons = {MEETING: LibraryWriteError(REASON_LIMIT_EXCEEDED), DECK: RuntimeError("boom")}

        async def install(item_id, principal):
            if item_id in reasons:
                raise reasons[item_id]

        rig.engine.install_library_item.side_effect = install
        rig.browse.add("@org/third")
        task, event = await _offer(hub, rig, {"items": [MEETING, DECK, "@org/third"], "reason": "They fit."})
        hub.resolve(event["interaction_id"], {"install": [MEETING, DECK, "@org/third"]}, answered_by=CLICKER)
        payload = _payload(await task)
        assert payload["installed"] == ["@org/third"]
        assert payload["failed"] == [
            {"id": MEETING, "message": INSTALL_SENTENCES[REASON_LIMIT_EXCEEDED]},
            {"id": DECK, "message": INSTALL_FAILED_SENTENCE},
        ]

    @pytest.mark.parametrize("reason", [
        REASON_PRINCIPAL_REFUSED, REASON_ITEM_NOT_AVAILABLE, "a_later_reason",
    ])
    async def test_a_write_refusal_has_a_sentence(self, hub, rig, reason):
        rig.engine.install_library_item.side_effect = LibraryWriteError(reason)
        task, event = await _offer(hub, rig, {"items": [MEETING], "reason": "It fits."})
        hub.resolve(event["interaction_id"], {"install": [MEETING]}, answered_by=CLICKER)
        payload = _payload(await task)
        assert payload["failed"] == [{"id": MEETING, "message": INSTALL_SENTENCES.get(reason, INSTALL_FAILED_SENTENCE)}]

    async def test_an_install_that_nerve_cannot_turn_on_is_installed_and_off(self, hub, rig):
        """The write is done: the agent must not offer the skill again or say
        that it is not installed."""
        rig.engine.install_library_item.side_effect = LibraryWriteError(REASON_NOT_TURNED_ON)
        task, event = await _offer(hub, rig, {"items": [MEETING], "reason": "It fits."})
        hub.resolve(event["interaction_id"], {"install": [MEETING]}, answered_by=CLICKER)
        result = await task
        payload = _payload(result)
        assert payload["installed"] == [] and payload["failed"] == []
        assert payload["not_on"] == [{"id": MEETING, "message": INSTALL_SENTENCES[REASON_NOT_TURNED_ON]}]
        assert f"Installed, but not on: {MEETING}." in result.text_content
        assert "Not installed" not in result.text_content

    async def test_nothing_to_offer_shows_no_card(self, hub, rig):
        result = await library_offer_install_handler(_ctx(rig), {"items": [HANDOVER, UNKNOWN], "reason": "x"})
        assert not result.is_error and not hub.messages
        assert _payload(result) == {
            "outcome": "nothing_to_offer", "items": [], "installed": [], "not_on": [], "failed": [],
            "not_chosen": [], "sent": [],
            "left_out": [{"id": HANDOVER, "why": "installed"}, {"id": UNKNOWN, "why": "not_offered"}],
        }
        assert rig.browse.queries == [{"id": [UNKNOWN]}]

    async def test_a_closed_card_and_a_stop_install_nothing(self, hub, rig):
        task, event = await _offer(hub, rig, {"items": [MEETING], "reason": "It fits."})
        hub.deny(event["interaction_id"], "Not now.")
        result = await task
        assert result.is_error and "closed without an answer (Not now)" in result.text_content
        hub.messages.clear()
        task, _event = await _offer(hub, rig, {"items": [MEETING], "reason": "It fits."})
        hub.cancel_all()
        result = await task
        assert result.is_error and "Nothing was installed" in result.text_content
        rig.engine.install_library_item.assert_not_awaited()

    async def test_no_answer_within_the_wait(self, hub, rig, monkeypatch):
        monkeypatch.setattr("nerve.agent.tools.handlers.library.OFFER_TIMEOUT", 0.05)
        result = await library_offer_install_handler(_ctx(rig), {"items": [MEETING], "reason": "It fits."})
        assert result.is_error and "did not answer the card" in result.text_content
        rig.engine.install_library_item.assert_not_awaited()


@pytest.mark.asyncio
class TestWhereNoCardShows:
    async def test_without_a_library_document(self, hub, rig):
        rig.library.catalog = None
        result = await library_offer_install_handler(_ctx(rig), {"items": [MEETING], "reason": "x"})
        assert result.is_error and result.structured["error"]["code"] == NO_LIBRARY
        assert not hub.messages and rig.browse.queries == []

    async def test_without_the_web_chat_and_without_notifications(self, rig):
        """No hub (an outside client), or a hub of a channel without cards.
        With notifications the offer goes there (test_skill_install_offers)."""
        result = await library_offer_install_handler(_ctx(rig), {"items": [MEETING], "reason": "x"})
        assert result.is_error and result.structured["error"]["code"] == NO_CARD
        handler = InteractiveToolHandler(SID, AsyncMock(), interactive_capable=False)
        register_handler(SID, handler)
        try:
            result = await library_offer_install_handler(_ctx(rig), {"items": [MEETING], "reason": "x"})
        finally:
            unregister_handler(SID)
        assert result.structured["error"]["code"] == NO_CARD
        assert "Skills page" in result.text_content and rig.browse.queries == []

    async def test_on_a_locked_instance(self, hub, rig, monkeypatch):
        monkeypatch.setattr("nerve.agent.tools.handlers.library.is_locked", lambda: True)
        result = await library_offer_install_handler(_ctx(rig), {"items": [MEETING], "reason": "x"})
        assert result.is_error and result.structured["error"]["code"] == LOCKED
        assert not hub.messages

    @pytest.mark.parametrize("args, problem", [
        ({"reason": "x"}, "items: a list"),
        ({"items": [], "reason": "x"}, "items: a list"),
        ({"items": ["handover-notes"], "reason": "x"}, "items[0]: not the ID"),
        ({"items": [f"@org/s{n}" for n in range(6)], "reason": "x"}, "at most 5 skills"),
        ({"items": [MEETING]}, "reason: one short sentence"),
        ({"items": [MEETING], "reason": "  "}, "reason: one short sentence"),
        ({"items": [MEETING], "reason": "x" * 301}, "reason: at most 300"),
    ])
    async def test_an_invalid_call_shows_nothing(self, hub, rig, args, problem):
        result = await library_offer_install_handler(_ctx(rig), args)
        assert result.is_error and problem in result.text_content
        assert not hub.messages and rig.browse.queries == []


class TestTheAnswerNamesWhoClicked:
    @pytest.mark.asyncio
    async def test_the_router_passes_the_actor_to_the_hub(self, hub):
        task = asyncio.create_task(hub.request_interaction(OFFER_INSTALL_TOOL, {"items": []}))
        for _ in range(200):
            if hub.has_pending:
                break
            await asyncio.sleep(0.005)
        event = next(m for (_c, m) in hub.messages if m["type"] == "interaction")
        router = ChannelRouter(MagicMock())
        assert await router.handle_interaction_response(
            SID, event["interaction_id"], {"install": []}, actor=CLICKER,
        )
        outcome = await task
        assert outcome.answered_by == CLICKER and outcome.result == {"install": []}

    def test_the_websocket_answer_passes_its_connection(self):
        """The WebSocket names the person of the connection, which the
        server resolved when the socket opened."""
        import inspect

        from nerve.gateway import server

        source = inspect.getsource(server)
        start = source.index('elif msg_type == "answer_interaction":')
        assert "actor=connection.actor" in source[start:source.index("elif msg_type", start + 10)]


class TestTheText:
    def test_the_tool_is_in_the_registry_with_its_rules(self):
        description = build_default_registry().get(OFFER_INSTALL_TOOL).description
        assert "You do not install them" in description and "Say that a skill is installed only" in description

    def test_the_guidance_offers_and_does_not_install(self):
        assert OFFER_INSTALL_TOOL in LIBRARY_GUIDANCE
        assert "Only the person installs" in LIBRARY_GUIDANCE
        assert "Do not ask in a message first" in LIBRARY_GUIDANCE

    @pytest.mark.parametrize("mode", ["worker", "personal"])
    @pytest.mark.parametrize("backend", ["memu", "loom"])
    def test_the_onboarding_has_the_library_step_only_with_the_library(self, mode, backend):
        on = onboarding_prompt(mode, "review pull requests in org/repo-a", memory_backend=backend, library=True)
        off = onboarding_prompt(mode, "review pull requests in org/repo-a", memory_backend=backend)
        assert "library" not in off.lower()
        assert "### Skills from the organization's library" in on
        assert on.index("### 2. Ask") < on.index("### Skills from the organization") < on.index("### 3. Propose")
        assert "`library_search`" in on and f"`{OFFER_INSTALL_TOOL}`" in on
        assert "- **Skills**: first the library skills that the person installed on the card" in on
        assert "skills (the library skills installed on the card among them)" in on
        if backend == "loom":
            for _memu, loom in loom_prompts.CONVERSATION_EDITS:
                assert loom in on


class TestTheOnboardingStart:
    def test_the_flag_follows_the_library_tools(self, tmp_path, monkeypatch):
        from nerve import onboarding

        monkeypatch.setenv("NERVE_AUTH_MODE", "external")
        library = _library(tmp_path)
        assert onboarding._library_on(SimpleNamespace(config=_config(), library=library)) is True
        library.catalog = None
        assert onboarding._library_on(SimpleNamespace(config=_config(), library=library)) is False
        assert onboarding._library_on(SimpleNamespace(config=_config(), library=None)) is False
        assert onboarding._library_on(SimpleNamespace(library=library)) is False
        monkeypatch.delenv("NERVE_AUTH_MODE")
        library.catalog = parse_library(_json("document.json"))
        assert onboarding._library_on(SimpleNamespace(config=_config(), library=library)) is False


@pytest.mark.asyncio
class TestTheSessionGetsTheSkill:
    """An installed skill works in the turn that installed it. The engine,
    the library, the scan and the tools are the real ones."""

    @pytest_asyncio.fixture
    async def chat(self, tmp_path, db, external, monkeypatch):
        """An agent with two chats and one skill, and a library with two
        more. ``call`` calls a tool of a chat as a Claude client does: its
        server keeps one context while the client lives."""
        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))
        gateway = BrowsingGateway()
        gateway.publish("plan")
        for slug in ("deck", "memo"):
            gateway.publish(slug, installed_by="available", scope="org")
        engine, backend = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        servers = {}
        for sid in (SID, "web-0002"):
            await _session(engine, db, sid)
            servers[sid] = build_session_mcp_server(engine.registry, backend.tool_contexts[-1])["instance"]

        async def call(sid, tool, **args) -> str:
            result = await _invoke_call_tool(servers[sid], tool, args)
            return result.content[0].text

        async def install(*ids) -> str:
            hub = get_handler(SID)
            task = asyncio.create_task(call(SID, OFFER_INSTALL_TOOL, items=list(ids), reason="They fit."))
            async with asyncio.timeout(5):
                while not hub.has_pending:
                    await asyncio.sleep(0.005)
            (interaction_id,) = hub._pending
            hub.resolve(interaction_id, {"install": list(ids)}, answered_by=CLICKER)
            return await task

        yield SimpleNamespace(gateway=gateway, engine=engine, backend=backend, call=call, install=install)
        await engine.shutdown()

    async def test_the_agent_loads_it_in_the_same_turn(self, chat):
        assert "not found" in await chat.call(SID, "skill_get", name=DECK)
        result = await chat.install(DECK)
        assert f"You can load these now with `skill_get`: {DECK}." in result
        assert "later turn" not in result
        assert "Use deck 1." in await chat.call(SID, "skill_get", name=DECK)
        assert DECK in await chat.call(SID, "skill_list")
        # Codex: a new context at each call.
        context = chat.engine._build_tool_context(SID)
        assert "Use deck 1." in (await skill_get_handler(context, {"name": DECK})).text_content

    async def test_the_next_turn_builds_the_client_again_as_before(self, chat):
        built = dict(chat.engine._client_catalogs)
        await chat.install(DECK)
        assert chat.engine._client_catalogs == built
        assert chat.engine._library_generation == built[SID][1] + 1
        assert len(chat.backend.specs) == 2

    async def test_another_session_keeps_its_skills(self, chat):
        before = chat.engine.session_skill_set("web-0002")
        await chat.install(DECK)
        assert chat.engine.session_skill_set("web-0002") is before
        assert "not available in this session" in await chat.call("web-0002", "skill_get", name=DECK)

    async def test_a_skill_of_the_session_keeps_its_release(self, chat):
        old = chat.engine.session_skill_set(SID).get("@nerve/plan")
        chat.gateway.publish("plan", version=2)
        await chat.install(DECK)
        assert chat.engine._library.catalog.item("@nerve/plan").version == 2
        assert chat.engine.add_session_skills(SID, ["@nerve/plan"]).get("@nerve/plan") is old
        assert "Use plan 1." in await chat.call(SID, "skill_get", name="@nerve/plan")

    async def test_a_skill_that_is_not_on_is_not_added(self, chat, monkeypatch):
        monkeypatch.setattr(chat.engine._skill_manager, "turn_on", AsyncMock(side_effect=RuntimeError("no")))
        result = await chat.install(DECK)
        assert f"Installed, but not on: {DECK}." in result and "skill_get" not in result
        assert chat.engine.session_skill_set(SID).get(DECK) is None

    async def test_a_skill_that_is_not_in_the_scan_comes_later(self, chat):
        """The archive of one of the two did not arrive."""
        digest = chat.gateway.items["@org/memo"]["digest"]
        chat.gateway.blob_status[digest.removeprefix("sha256:")] = 503
        result = await chat.install(DECK, "@org/memo")
        assert f"You can load these now with `skill_get`: {DECK}." in result
        assert "These reach this session at a later turn, and every new session: @org/memo." in result
        assert set(chat.engine.session_skill_set(SID).skills) == {"@nerve/plan", DECK}

    async def test_the_cache_and_the_report_hold_it(self, chat, monkeypatch):
        await chat.install(DECK)
        digest = chat.engine.session_skill_set(SID).get(DECK).digest
        assert (DECK, digest, "1") in chat.engine._library_in_use()
        # Also when the last scan does not have it.
        monkeypatch.setattr(chat.engine, "_skill_manager", None)
        assert digest in chat.engine._held_library_digests()

    async def test_a_session_without_a_client_gets_nothing(self, chat):
        await chat.engine._discard_client(SID)
        assert chat.engine.add_session_skills(SID, ["@nerve/plan"]) is None
        assert chat.engine.session_skill_set(SID) is None

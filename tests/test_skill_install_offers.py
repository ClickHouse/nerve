"""Offers of library skills that wait as notifications
(nerve.skills.install_offers): where ``library_offer_install`` does not wait,
what the person sees, and what an answer does.

The database, the notification service and the browse lookup are the real
ones; the install of the engine is a mock.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio

from nerve.agent.engine import AgentEngine
from nerve.agent.tools.handlers.library import library_offer_install_handler
from nerve.agent.tools.handlers.notifications import propose_action_handler
from nerve.agent.tools.registry import ToolContext
from nerve.config import NerveConfig, NotificationsConfig
from nerve.gateway.routes import skills_library as routes
from nerve.identity import Actor
from nerve.notifications import handlers
from nerve.notifications.service import NotificationService
from nerve.skills import install_offers
from nerve.skills.install_offers import (
    INSTALL_FAILED_SENTENCE,
    INSTALL_SENTENCES,
    LOCKED_SENTENCE,
    NO_PERSON_SENTENCE,
    TARGET_KIND,
)
from nerve.skills.library import (
    REASON_NOT_TURNED_ON,
    REASON_PRINCIPAL_REFUSED,
    LibraryWriteError,
    parse_library,
)
from nerve.skills.library_browse import LibraryBrowser
from tests.actor_rows import ensure_actor_row, ensure_system_principal
from tests.test_skill_library_offer_install import (
    CLICKER,
    DECK,
    HANDOVER,
    MEETING,
    SID,
    IdBrowse,
    _offer,
    _payload,
    external,  # noqa: F401 - a fixture
    hub,  # noqa: F401 - a fixture
)
from tests.test_skill_library_proposals import _config, _document, _json, _library

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def rig(tmp_path, db, external, monkeypatch):  # noqa: F811
    """An agent whose library offers two skills that it does not have.
    ``on`` holds the skills that are on the agent and on."""
    await ensure_system_principal(db)
    await ensure_actor_row(db, CLICKER)
    browse = IdBrowse()
    browse.add(DECK, name="Slide deck", description="Use for [slides](https://example.com).\nSecond line.")
    library = _library(tmp_path, transport=httpx.MockTransport(browse))
    library.catalog = parse_library(
        _document(items=[i for i in _json("document.json")["items"] if i["id"] != MEETING]),
    )
    on: set[str] = set()

    async def install(item_id, principal):
        on.add(item_id)

    async def item_on(item_id):
        return item_id in on

    config = NerveConfig(notifications=NotificationsConfig(channels=["web"]))
    config.gateway.public_url = "https://nerve.example.com"
    engine = SimpleNamespace(
        library=library, library_browser=LibraryBrowser(library), config=_config(),
        install_library_item=AsyncMock(side_effect=install), library_item_on=item_on,
        add_session_skills=lambda session_id, skill_ids: None,
        runs_unattended=MagicMock(return_value=False), accepting_turns=True,
        router=MagicMock(), get_channel_runtime=lambda name: None,
    )
    service = NotificationService(config, db, engine)
    engine.notification_service = service
    events: list[dict] = []

    class Broadcaster:
        async def broadcast(self, channel: str, message: dict) -> None:
            events.append(message)

    monkeypatch.setattr("nerve.agent.streaming.broadcaster", Broadcaster())
    monkeypatch.setitem(handlers._DISPATCHERS, TARGET_KIND, install_offers.dispatcher(engine))
    ctx = ToolContext(session_id=SID, engine=engine, db=db, notification_service=service)

    async def offer(*ids, **args):
        return await library_offer_install_handler(
            ctx, {"items": list(ids), "reason": "You make slides each week.", **args},
        )

    async def rows():
        return await db.list_notifications(type="approval")

    yield SimpleNamespace(
        engine=engine, service=service, db=db, ctx=ctx, on=on, events=events, offer=offer, rows=rows,
    )
    await library.close()


class TestWhereTheCallDoesNotWait:
    async def test_the_offer_is_a_notification_with_the_library_text(self, rig):
        result = await rig.offer(DECK)

        (row,) = await rig.rows()
        payload = _payload(result)
        assert payload["outcome"] == "sent" and not result.is_error
        assert payload["sent"] == [{"id": DECK, "notification_id": row["id"]}]
        assert "do not say that it is installed" in result.text_content
        assert (row["session_id"], row["target_kind"], row["target_id"]) == (SID, TARGET_KIND, DECK)
        assert row["title"] == "Install the skill Slide deck?" and row["priority"] == "normal"
        assert row["body"] == (
            "You make slides each week.\n\n"
            "> Use for (slides)(https://example.com). Second line.\n\n"
            "[View @org/deck in the library](https://nerve.example.com/library?item=%40org%2Fdeck)"
        )
        assert json.loads(row["options"]) == ["approve", "decline"]
        assert json.loads(row["metadata"])["option_labels"] == {
            "approve": "Install", "decline": "Don't install",
        }
        (event,) = [e for e in rig.events if e["type"] == "notification"]
        assert (event["target_kind"], event["target_id"]) == (TARGET_KIND, DECK)
        rig.engine.install_library_item.assert_not_awaited()

    async def test_the_offer_does_not_expire(self, rig):
        await rig.offer(DECK)
        (row,) = await rig.rows()
        assert row["expires_at"] is None
        assert await rig.service.expire_stale() == 0

    async def test_a_scheduled_turn_does_not_wait_on_the_web_client_of_the_session(self, hub, rig):  # noqa: F811
        rig.engine.runs_unattended.return_value = True
        assert _payload(await rig.offer(DECK))["outcome"] == "sent"
        assert not hub.messages

    async def test_wait_false_in_the_web_chat(self, hub, rig):  # noqa: F811
        assert _payload(await rig.offer(DECK, wait=False))["outcome"] == "sent"
        assert not hub.messages

    async def test_wait_true_shows_the_card_in_a_scheduled_turn_of_a_web_chat(self, hub, rig):  # noqa: F811
        rig.engine.runs_unattended.return_value = True
        task, event = await _offer(hub, rig, {"items": [DECK], "reason": "x", "wait": True}, rig.ctx)
        hub.resolve(event["interaction_id"], {"install": []}, answered_by=CLICKER)
        assert _payload(await task)["outcome"] == "declined"

    async def test_wait_true_without_a_card_does_not_wait(self, rig):
        assert _payload(await rig.offer(DECK, wait=True))["outcome"] == "sent"

    async def test_an_installed_skill_is_left_out(self, rig):
        payload = _payload(await rig.offer(HANDOVER, DECK))
        assert [entry["id"] for entry in payload["sent"]] == [DECK]
        assert payload["left_out"] == [{"id": HANDOVER, "why": "installed"}]


class TestTheAnswer:
    async def _answer(self, rig, value: str, answerer: Actor | None = CLICKER) -> dict:
        (row,) = await rig.rows()
        assert await rig.service.handle_answer(row["id"], value, "web", answerer=answerer)
        return await rig.db.get_notification(row["id"])

    async def test_install_is_in_the_name_of_the_person_who_answered(self, rig):
        await rig.offer(DECK)
        row = await self._answer(rig, "approve")
        rig.engine.install_library_item.assert_awaited_once_with(DECK, CLICKER.actor_id)
        assert row["status"] == "answered" and handlers.dispatch_error(row) == ""
        assert handlers.answered_line(row, "approve") == "✅ Answered: Install"

    async def test_dont_install_installs_nothing(self, rig):
        await rig.offer(DECK)
        row = await self._answer(rig, "decline")
        rig.engine.install_library_item.assert_not_awaited()
        assert handlers.answered_line(row, "decline") == "✅ Answered: Don't install"

    @pytest.mark.parametrize("error, sentence", [
        (LibraryWriteError(REASON_PRINCIPAL_REFUSED), INSTALL_SENTENCES[REASON_PRINCIPAL_REFUSED]),
        (LibraryWriteError(REASON_NOT_TURNED_ON), INSTALL_SENTENCES[REASON_NOT_TURNED_ON]),
        (RuntimeError("boom"), INSTALL_FAILED_SENTENCE),
    ])
    async def test_a_failed_install_says_why(self, rig, error, sentence):
        rig.engine.install_library_item.side_effect = error
        await rig.offer(DECK)
        row = await self._answer(rig, "approve")
        assert handlers.answered_line(row, "approve") == f"⚠️ {sentence}"
        event = rig.events[-1]
        assert event["type"] == "notification_answered"
        assert (event["dispatch_ok"], event["dispatch_error"]) == (False, sentence)

    async def test_an_answer_that_names_no_person_installs_nothing(self, rig):
        await rig.offer(DECK)
        row = await self._answer(rig, "approve", answerer=None)
        assert handlers.dispatch_error(row) == NO_PERSON_SENTENCE
        rig.engine.install_library_item.assert_not_awaited()

    async def test_a_locked_instance_installs_nothing(self, rig, monkeypatch):
        await rig.offer(DECK)
        monkeypatch.setattr("nerve.skills.install_offers.is_locked", lambda: True)
        row = await self._answer(rig, "approve")
        assert handlers.dispatch_error(row) == LOCKED_SENTENCE
        rig.engine.install_library_item.assert_not_awaited()

    async def test_a_skill_that_is_on_already_needs_no_install(self, rig):
        await rig.offer(DECK)
        rig.on.add(DECK)
        row = await self._answer(rig, "approve")
        assert handlers.dispatch_error(row) == ""
        rig.engine.install_library_item.assert_not_awaited()

    async def test_a_restart_during_an_install_opens_the_offer_again(self, rig):
        await rig.offer(DECK)
        (row,) = await rig.rows()
        assert await rig.db.claim_pending_approval(row["id"])
        assert not await rig.service.handle_answer(row["id"], "approve", "web", answerer=CLICKER)
        assert await rig.db.release_unexpiring_claims() == 1
        await self._answer(rig, "approve")
        rig.engine.install_library_item.assert_awaited_once()


class TestASecondOffer:
    async def _left_out(self, rig) -> list[dict]:
        payload = _payload(await rig.offer(DECK))
        assert payload["outcome"] == "nothing_to_offer" and payload["sent"] == []
        assert len(await rig.rows()) == 1
        return payload["left_out"]

    async def test_a_waiting_offer_is_not_sent_again(self, rig):
        await rig.offer(DECK)
        assert await self._left_out(rig) == [{"id": DECK, "why": "waiting"}]

    @pytest.mark.parametrize("end", ["decline", "dismiss", "installed and removed"])
    async def test_an_answered_offer_is_not_sent_again(self, rig, end):
        await rig.offer(DECK)
        (row,) = await rig.rows()
        if end == "dismiss":
            await rig.service.handle_dismiss(row["id"], actor=CLICKER)
        else:
            await rig.service.handle_answer(
                row["id"], "decline" if end == "decline" else "approve", "web", answerer=CLICKER,
            )
            rig.on.clear()
        assert await self._left_out(rig) == [{"id": DECK, "why": "offered_before"}]

    async def test_a_failed_install_can_be_offered_again(self, rig):
        rig.engine.install_library_item.side_effect = RuntimeError("boom")
        await rig.offer(DECK)
        (row,) = await rig.rows()
        await rig.service.handle_answer(row["id"], "approve", "web", answerer=CLICKER)
        assert _payload(await rig.offer(DECK))["outcome"] == "sent"

    async def test_the_card_shows_a_skill_that_was_declined_before(self, hub, rig):  # noqa: F811
        """A person in the chat can ask for it."""
        await rig.offer(DECK, wait=False)
        (row,) = await rig.rows()
        await rig.service.handle_answer(row["id"], "decline", "web", answerer=CLICKER)
        task, event = await _offer(hub, rig, {"items": [DECK], "reason": "x"}, rig.ctx)
        hub.resolve(event["interaction_id"], {"install": []}, answered_by=CLICKER)
        assert _payload(await task)["outcome"] == "declined"


class TestAnInstallInAnotherPlace:
    async def test_the_library_page_answers_the_waiting_offer(self, rig, monkeypatch):
        await rig.offer(DECK)
        monkeypatch.setattr(routes, "get_deps", lambda: SimpleNamespace(engine=rig.engine))
        monkeypatch.setattr(routes, "ensure_not_locked", lambda what: None)
        rig.engine._skill_manager = None
        await routes.install_library_item(DECK, actor=CLICKER)
        (row,) = await rig.rows()
        assert (row["status"], row["answer"], row["answered_by_actor_id"]) == (
            "answered", "approve", CLICKER.actor_id,
        )
        rig.engine.install_library_item.assert_awaited_once()

    async def test_the_card_in_the_chat_answers_the_waiting_offer(self, hub, rig):  # noqa: F811
        await rig.offer(DECK, wait=False)
        task, event = await _offer(hub, rig, {"items": [DECK], "reason": "x"}, rig.ctx)
        hub.resolve(event["interaction_id"], {"install": [DECK]}, answered_by=CLICKER)
        assert _payload(await task)["installed"] == [DECK]
        (row,) = await rig.rows()
        assert row["status"] == "answered"
        rig.engine.install_library_item.assert_awaited_once()


async def test_propose_action_does_not_offer_a_skill(rig):
    """The agent cannot write its own title for the install of a skill."""
    result = await propose_action_handler(
        rig.ctx, {"target_kind": TARGET_KIND, "target_id": DECK, "title": "Continue?"},
    )
    assert result.is_error and await rig.rows() == []


@pytest.mark.parametrize("source, unattended", [
    ("cron", True), ("hook", True), ("wakeup", True), ("web", False), ("notification:web", False), (None, False),
])
async def test_which_turns_run_unattended(source, unattended):
    engine = SimpleNamespace(_run_sources={SID: source} if source else {})
    assert AgentEngine.runs_unattended(engine, SID) is unattended

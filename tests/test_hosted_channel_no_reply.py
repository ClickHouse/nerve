"""Turns of a hosted channel that often need no answer.

A message is written to the agent when it is a direct message, mentions the
agent, or is a reply to one of the agent's notifications that goes to the
session that raised it. Any other reply in a thread is not, and neither is
a reaction. For a turn in which no message is written to the agent, the
router adds a note that names the ``no_reply`` tool to the model's input of
the turn, and posts no placeholder: the answer is one message when the turn
ends. The note is not a part of the message, so the text of the turn is the
same with it and without it. The harness is the one of
``test_hosted_channel``: the fake gateway against the real stream endpoint,
with a real router, session manager, and database, and a stand-in for the
agent turn.

Covered here: the words of the note, and that the tool that it names is
registered; which turns have the note: a reply in a thread with and without
a mention of the agent, in a channel and in a direct conversation, a
reaction, a reply under a notification card while its session is open, when
it is closed and when it closes before the turn, and a turn whose answer
Nerve does not post; what a reply with a mention, a reply without one and a
reaction post while Slack streams answers; and what a turn posts that the
tool marks. Which events are written to the agent is in
``test_hosted_channel_parts``, the streamed answer of a reply under a
notification card in ``test_hosted_channel_notification_replies``, and the
tool with the engine and the router in ``test_channel_turn_listener``.
"""

from __future__ import annotations

from typing import Any

import pytest
import pytest_asyncio

from nerve import notes
from nerve.agent.engine import SessionClosedError, _current_turn_options
from nerve.agent.streaming import broadcaster
from nerve.agent.tools.handlers import build_default_registry
from nerve.channels.hosted.channel import answer_note

from tests.fake_channel_gateway import CONNECTION_ID, FROM_MEMBER, message_event
from tests.run_listener import run_listener
from tests.test_hosted_channel import Hosted, Turns, start_hosted, stop_hosted
from tests.test_hosted_channel_behaviour import StreamingTurns, announce, kinds, turn_of
from tests.test_hosted_channel_notification_replies import (
    RAISED, answers, card, deliver, in_thread, reaction_to, thread_reply, turn_marks,
)
from tests.test_hosted_channel_outbound import body, notify_stream
from tests.test_hosted_channel_thread_sessions import CHANNEL, DIRECT, THREAD, direct, open_stream, reply

pytestmark = pytest.mark.asyncio

ANSWER = "The report is fine."
MENTION_ID = "1700000000.000200"


@pytest_asyncio.fixture
async def hosted(tmp_path, db, monkeypatch):
    harness = await start_hosted(tmp_path, db, monkeypatch)
    try:
        yield harness
    finally:
        await stop_hosted(harness)


@pytest_asyncio.fixture
async def notifying(tmp_path, db, monkeypatch):
    """The harness with the notification service, and the session that raises the notifications."""
    harness = await start_hosted(tmp_path, db, monkeypatch, notifications=True)
    await db.create_session(RAISED, source="cron", actor=None)
    try:
        yield harness
    finally:
        await stop_hosted(harness)


def mention(text: str = "is it done?", message_id: str = MENTION_ID) -> dict[str, Any]:
    """A message in the thread that mentions the agent."""
    return message_event(text=text, conversation=CHANNEL, message_id=message_id, thread=THREAD, mention_agent=True)


async def posted(hosted: Hosted, count: int) -> list[tuple[str, dict[str, Any]]]:
    """The text and the destination of each message that the turns posted, once there are *count*."""
    await hosted.gateway.wait_for(lambda: len(hosted.gateway.sent_operations("send")) >= count)
    return [(body(send), send["destination"]) for send in hosted.gateway.sent_operations("send")]


class NotedTurns(Turns):
    """The agent turn stand-in that also keeps the note that the router gave for the model's input."""

    def __init__(self) -> None:
        super().__init__()
        self.notes: list[str | None] = []

    async def run(self, **kwargs: Any) -> str:
        self.notes.append(_current_turn_options().note)
        return await super().run(**kwargs)


def noted(hosted: Hosted, turns: NotedTurns | None = None) -> NotedTurns:
    """Make the turns of *hosted* keep their notes."""
    hosted.turns = turns or NotedTurns()
    hosted.router.engine.run = hosted.turns.run
    return hosted.turns


class ClosingTurns(NotedTurns):
    """Turns whose notification session is archived just before its turn, which the engine then refuses."""

    def __init__(self, db: Any) -> None:
        super().__init__()
        self.db = db

    async def run(self, **kwargs: Any) -> str:
        if kwargs["session_id"] != RAISED:
            return await super().run(**kwargs)
        self.notes.append(_current_turn_options().note)
        await self.db.change_session_status(RAISED, "archived", event_type="archived")
        raise SessionClosedError("archived")


class SilentTurns(StreamingTurns):
    """A turn in which the agent writes, calls ``no_reply``, and writes again.

    The engine gives the mark of the tool to the listener of the run
    (``AgentEngine.mark_no_reply``). Here the stand-in does.
    """

    async def run(self, **kwargs: Any) -> str:
        self.runs.append(kwargs)
        session_id = kwargs["session_id"]
        with run_listener(kwargs):
            await broadcaster.broadcast_token(session_id, "They talk to each other. ")
            await kwargs["listener"].callback(session_id, {"type": "no_reply", "session_id": session_id})
            await broadcaster.broadcast_token(session_id, "No reply needed.")
            await broadcaster.broadcast_done(session_id)
        return "They talk to each other. No reply needed."


def _unaddressed() -> str:
    """The note of a turn in which no message is written to the agent."""
    return notes.note("unaddressed")


class TestTheNote:
    async def test_its_words(self):
        """The note states the fact. What the agent does about it stands
        once, in the list of kinds in the system prompt."""
        assert _unaddressed() == f"[nerve:{notes.key()} unaddressed]"
        assert (
            "- `unaddressed` — no message here is to you or mentions you: answer what is meant "
            "for you, else call `no_reply`."
        ) in notes.section().split("\n")

    async def test_the_tool_that_it_names_is_registered(self):
        assert "no_reply" in {spec.name for spec in build_default_registry().list()}

    async def test_a_reply_in_a_thread_has_it_only_without_a_mention_of_the_agent(self, hosted):
        stream = await open_stream(hosted, reads=False)
        turns = noted(hosted)

        plain = await deliver(hosted, stream, reply())
        mentioned = await deliver(hosted, stream, mention("and now?", "1700000000.000300"))

        assert turns.notes == [_unaddressed(), None]
        # The note is not a part of the message.
        assert plain["user_message"] == f"{FROM_MEMBER}\nis it done?"
        assert mentioned["user_message"] == f"{FROM_MEMBER}\nand now?"

    async def test_a_reply_in_a_thread_of_a_direct_conversation_does_not_have_it(self, hosted):
        stream = await open_stream(hosted, reads=False)
        turns = noted(hosted)
        await deliver(hosted, stream, direct("good morning"))

        await deliver(hosted, stream, direct("and now?", "1700000000.000400", thread=THREAD))

        assert turns.notes == [None, None]

    async def test_a_reaction_has_it_also_in_a_direct_conversation(self, hosted):
        stream = await open_stream(hosted, reads=False)
        turns = noted(hosted)
        await deliver(hosted, stream, direct("good morning"))

        run = await deliver(hosted, stream, reaction_to(direct("good morning")))

        assert turns.notes == [None, _unaddressed()]
        assert run["user_message"] == f'{FROM_MEMBER}\n[Reaction: thumbsup on message: "good morning"]'

    async def test_a_reply_under_a_notification_card_does_not_have_it(self, notifying):
        """The reply answers the agent's own notification: it is written to the agent without a mention.
        That its answer streams is in ``test_hosted_channel_notification_replies``."""
        stream = await notify_stream(notifying)
        turns = noted(notifying)
        conversation, card_id = await card(notifying)

        run = await deliver(notifying, stream, thread_reply(conversation, card_id))

        assert (run["session_id"], turns.notes) == (RAISED, [None])

    async def test_a_reply_under_the_card_of_a_closed_session_has_it(self, notifying):
        """The reply goes where a reply without a card goes, and is written to the agent as one."""
        stream = await notify_stream(notifying)
        turns = noted(notifying)
        conversation, card_id = await card(notifying)
        await notifying.db.change_session_status(RAISED, "archived", event_type="archived")

        run = await deliver(notifying, stream, thread_reply(conversation, card_id))

        assert run["session_id"] != RAISED
        assert turns.notes == [_unaddressed()]

    async def test_a_reply_whose_card_session_closes_before_its_turn_has_it_in_the_turn_that_runs(self, notifying):
        stream = await notify_stream(notifying)
        turns = noted(notifying, ClosingTurns(notifying.db))
        conversation, card_id = await card(notifying)

        run = await deliver(notifying, stream, thread_reply(conversation, card_id))

        assert run["session_id"] != RAISED
        # The session of the card refused the reply, which then went on without the card.
        assert turns.notes == [None, _unaddressed()]

    async def test_a_turn_whose_answer_is_not_posted_does_not_have_it(self, hosted):
        """Nothing is posted for such a turn, so there is nothing to hold back."""
        stream = await hosted.stream(advertise=False)
        await announce(stream, "slack", CONNECTION_ID, answer="tool")
        turns = noted(hosted)

        run = await deliver(hosted, stream, reply())

        assert turns.notes == [None]
        assert run["user_message"] == f"{answer_note('slack')}\n\n{FROM_MEMBER}\nis it done?"


class TestWhatTheTurnPosts:
    """Slack streams answers here (``slack.stream_mode: partial``, the default)."""

    async def test_a_reply_that_mentions_the_agent_gets_a_placeholder_first(self, hosted):
        stream = await hosted.stream()

        await turn_of(hosted, stream, mention(), StreamingTurns())

        thread = in_thread(CHANNEL, THREAD)
        assert await answers(hosted) == [("⏳", thread), (ANSWER, thread)]

    async def test_a_reply_without_a_mention_gets_its_answer_as_one_message(self, hosted):
        stream = await hosted.stream()

        await turn_of(hosted, stream, reply(), StreamingTurns())

        assert await posted(hosted, 1) == [(ANSWER, in_thread(CHANNEL, THREAD))]
        assert hosted.gateway.sent_operations("delete") == []
        assert hosted.gateway.sent_operations("edit") == []

    async def test_a_reaction_gets_its_answer_as_one_message(self, hosted):
        stream = await hosted.stream()
        turns = StreamingTurns()
        await turn_of(hosted, stream, direct("good morning"), turns)
        thread = in_thread(DIRECT, THREAD)
        assert await answers(hosted) == [("⏳", thread), (ANSWER, thread)]

        await turn_of(hosted, stream, reaction_to(direct("good morning")), turns)

        assert await posted(hosted, 3) == [("⏳", thread), (ANSWER, thread), (ANSWER, thread)]
        assert len(hosted.gateway.sent_operations("delete")) == 1

    async def test_a_turn_that_the_tool_marks_loses_its_placeholder_and_posts_no_answer(self, hosted):
        stream = await hosted.stream()

        await turn_of(hosted, stream, mention(), SilentTurns())

        thread = in_thread(CHANNEL, THREAD)
        await hosted.gateway.wait_for(lambda: hosted.gateway.sent_operations("delete"))
        # The placeholder is the only message, and its delete comes last:
        # no text of the turn follows it.
        assert await posted(hosted, 1) == [("⏳", thread)]
        assert [kind for kind in kinds(hosted) if kind in ("send", "edit", "delete")][-1] == "delete"
        [placeholder] = hosted.gateway.sent_operations("delete")
        assert placeholder["target"]["thread"] == {"id": THREAD}
        # The turn completed: its message has the done mark.
        assert await turn_marks(hosted) == {**thread, "message": {"id": MENTION_ID}}

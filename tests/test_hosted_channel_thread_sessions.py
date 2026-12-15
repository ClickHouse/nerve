"""The session of a thread in a hosted channel, and direct conversations in threads.

A turn whose target has a thread continues the last session of that thread
however long the session was idle, until the session is archived. A direct
conversation of Slack is answered in threads: each top-level message roots
its own thread and session. The harness is the one of
``test_hosted_channel``: the fake gateway against the real stream endpoint,
with a real router, session manager, and database, and a stand-in for the
agent turn.

Covered here: a message and a reaction in a thread whose session is idle
past the sticky period, on a connection that reads messages and on one that
does not; the session that starts after the old one is archived, with the
line that names the call that reads the thread; a session that is archived
just before a turn of its thread; a top-level direct message with its
answer, the next one, and a reply in a thread; and a reaction on a top-level
post of the agent. A direct conversation without threads is in
``test_hosted_channel_notification_replies``.
"""

from __future__ import annotations

from typing import Any

import pytest
import pytest_asyncio

from nerve.agent.engine import SessionClosedError
from nerve.channels.base import OutboundMessage
from nerve.channels.hosted.channel import thread_note

from tests.fake_channel_gateway import FROM_MEMBER, message_event
from tests.test_hosted_channel import Hosted, Turns, start_hosted, stop_hosted
from tests.test_hosted_channel_behaviour import LONG_AGO, StreamingTurns, turn_of
from tests.test_hosted_channel_notification_replies import answers, deliver, in_thread, reaction_to, session_of
from tests.test_hosted_channel_outbound import FIRST_MESSAGE_ID

pytestmark = pytest.mark.asyncio

CHANNEL = "C0123ABCD"
THREAD = "1700000000.000100"
KEY = f"slack:{CHANNEL}:{THREAD}"
REACTION = f'{FROM_MEMBER}\n[Reaction: thumbsup on message: "is it done?"]'
DIRECT = "D0123ABCD"


@pytest_asyncio.fixture
async def hosted(tmp_path, db, monkeypatch):
    harness = await start_hosted(tmp_path, db, monkeypatch)
    try:
        yield harness
    finally:
        await stop_hosted(harness)


async def open_stream(hosted: Hosted, *, reads: bool):
    """A stream whose connection reads messages (advertises ``history_read``), or does not."""
    stream = await hosted.stream(advertise=reads)
    if not reads:
        await stream.advertise(operations=["send", "reaction"])
    await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("history_read" if reads else "send"))
    return stream


def reply(text: str = "is it done?", message_id: str = "1700000000.000200") -> dict[str, Any]:
    """A message in the thread."""
    return message_event(text=text, conversation=CHANNEL, message_id=message_id, thread=THREAD)


def following(kind: str) -> tuple[dict[str, Any], str]:
    """The event that follows the first reply, a message or a reaction on that reply, and the text of its turn."""
    if kind == "reaction":
        return reaction_to(reply()), REACTION
    return reply("and now?", "1700000000.000300"), f"{FROM_MEMBER}\nand now?"


@pytest.mark.parametrize("kind", ["message", "reaction"])
@pytest.mark.parametrize("reads", [True, False], ids=["reads_messages", "reads_nothing"])
class TestThreadKeepsItsSession:
    async def test_a_turn_long_after_the_last_one_continues_the_session(self, hosted, kind, reads):
        stream = await open_stream(hosted, reads=reads)
        first = await deliver(hosted, stream, reply())
        await hosted.db.update_session_fields(first["session_id"], {"status": "idle", "last_activity_at": LONG_AGO})
        event, text = following(kind)

        run = await deliver(hosted, stream, event)

        assert (run["session_id"], run["user_message"]) == (first["session_id"], text)
        assert await session_of(hosted, KEY) == first["session_id"]

    async def test_after_the_session_is_archived_the_thread_starts_a_new_one(self, hosted, kind, reads):
        stream = await open_stream(hosted, reads=reads)
        first = await deliver(hosted, stream, reply())
        await hosted.db.change_session_status(first["session_id"], "archived", event_type="archived")
        event, text = following(kind)

        run = await deliver(hosted, stream, event)

        assert run["session_id"] == await session_of(hosted, KEY) != first["session_id"]
        # A turn that starts a session in the middle of a thread names the call that reads the thread,
        # and the line of a reaction says that the reaction is on a message of the thread.
        note = thread_note("slack", f"{CHANNEL}:{THREAD}", reaction=kind == "reaction")
        assert run["user_message"] == (f"{note}\n\n{text}" if reads else text)
        assert note.startswith("This reaction is on" if kind == "reaction" else "This message is a reply")


class ClosingTurns(Turns):
    """Turns whose session *closing* is archived just before its turn, which the engine then refuses."""

    def __init__(self, db: Any, closing: str) -> None:
        super().__init__()
        self.db, self.closing = db, closing

    async def run(self, **kwargs: Any) -> str:
        if kwargs["session_id"] == self.closing:
            await self.db.change_session_status(self.closing, "archived", event_type="archived")
            raise SessionClosedError("archived")
        return await super().run(**kwargs)


class TestSessionClosesBeforeTheTurn:
    async def test_a_reaction_stays_in_the_thread_of_its_message(self, hosted):
        stream = await hosted.stream()
        first = await deliver(hosted, stream, reply())
        hosted.turns = ClosingTurns(hosted.db, first["session_id"])
        hosted.router.engine.run = hosted.turns.run

        run = await deliver(hosted, stream, reaction_to(reply()))

        assert run["session_id"] == await session_of(hosted, KEY) != first["session_id"]
        assert run["user_message"] == REACTION
        # The message that the reaction is on roots no thread.
        assert await session_of(hosted, f"slack:{CHANNEL}:{reply()['message']['id']}") is None

    @pytest.mark.parametrize("kind", ["message", "reaction"])
    async def test_a_turn_on_a_connection_that_reads_nothing_starts_a_new_session(self, hosted, kind):
        """No tool reads the thread there, so the turn gets its session only when it runs."""
        stream = await open_stream(hosted, reads=False)
        first = await deliver(hosted, stream, reply())
        hosted.turns = ClosingTurns(hosted.db, first["session_id"])
        hosted.router.engine.run = hosted.turns.run
        event, text = following(kind)

        run = await deliver(hosted, stream, event)

        assert run["session_id"] == await session_of(hosted, KEY) != first["session_id"]
        assert run["user_message"] == text


def direct(text: str, message_id: str = THREAD, **changes: Any) -> dict[str, Any]:
    """A message of the direct conversation, which roots its own thread unless it replies in one."""
    return message_event(text=text, conversation=DIRECT, conversation_kind="direct", message_id=message_id, **changes)


class TestDirectConversationInThreads:
    async def test_a_top_level_message_is_answered_in_the_thread_that_it_roots(self, hosted):
        stream = await hosted.stream()

        run = await turn_of(hosted, stream, direct("what is on today?"), StreamingTurns())

        assert run["session_id"] == await session_of(hosted, f"slack:{DIRECT}:{THREAD}")
        assert await session_of(hosted, f"slack:{DIRECT}") is None
        thread = in_thread(DIRECT, THREAD)
        assert await answers(hosted) == [("⏳", thread), ("The report is fine.", thread)]
        # The typing mark is on the message itself.
        [typing] = hosted.gateway.sent_operations("reaction")
        assert typing["target"] == {"conversation": {"id": DIRECT}, "message": {"id": THREAD}}

    async def test_each_top_level_message_starts_a_session_and_a_reply_continues_that_of_its_thread(self, hosted):
        stream = await hosted.stream()
        first = await deliver(hosted, stream, direct("good morning"))
        second = await deliver(hosted, stream, direct("another matter", "1700000000.000300"))
        await hosted.db.update_session_fields(first["session_id"], {"status": "idle", "last_activity_at": LONG_AGO})

        reply = await deliver(hosted, stream, direct("and now?", "1700000000.000400", thread=THREAD))

        assert reply["session_id"] == first["session_id"] != second["session_id"]
        assert await session_of(hosted, f"slack:{DIRECT}:1700000000.000300") == second["session_id"]
        assert await session_of(hosted, f"slack:{DIRECT}") is None

    async def test_a_reaction_on_a_top_level_post_of_the_agent_starts_the_session_of_its_thread(self, hosted):
        stream = await hosted.stream()
        await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("send"))
        await hosted.runtime.channels["slack"].send(OutboundMessage(target=DIRECT, text="The report is ready."))
        [post] = hosted.gateway.sent_operations("send")

        run = await deliver(hosted, stream, reaction_to(direct("The report is ready.", FIRST_MESSAGE_ID)))

        # The post stays at the top level, and roots the thread of the reaction.
        assert post["destination"] == {"conversation": {"id": DIRECT}}
        assert run["session_id"] == await session_of(hosted, f"slack:{DIRECT}:{FIRST_MESSAGE_ID}")
        assert await session_of(hosted, f"slack:{DIRECT}") is None
        line = thread_note("slack", f"{DIRECT}:{FIRST_MESSAGE_ID}", reaction=True)
        assert run["user_message"] == (
            f'{line}\n\n{FROM_MEMBER}\n[Reaction: thumbsup on message: "The report is ready."]'
        )

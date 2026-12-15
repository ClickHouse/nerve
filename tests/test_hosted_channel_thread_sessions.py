"""The session of a thread in a hosted channel.

A turn whose target has a thread continues the last session of that thread
however long the session was idle, until the session is archived. The
harness is the one of ``test_hosted_channel``: the fake gateway against the
real stream endpoint, with a real router, session manager, and database, and
a stand-in for the agent turn.

Covered here: a message and a reaction in a thread whose session is idle
past the sticky period, on a connection that reads messages and on one that
does not, and the session that starts after the old one is archived.
"""

from __future__ import annotations

from typing import Any

import pytest
import pytest_asyncio

from nerve.channels.hosted.channel import thread_note

from tests.fake_channel_gateway import message_event
from tests.test_hosted_channel import Hosted, start_hosted, stop_hosted
from tests.test_hosted_channel_behaviour import LONG_AGO
from tests.test_hosted_channel_notification_replies import deliver, reaction_to, session_of

pytestmark = pytest.mark.asyncio

CHANNEL = "C0123ABCD"
THREAD = "1700000000.000100"
KEY = f"slack:{CHANNEL}:{THREAD}"
NOTE = thread_note("slack", f"{CHANNEL}:{THREAD}")
REACTION = '[Reaction: thumbsup on message: "is it done?"]'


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
    return reply("and now?", "1700000000.000300"), "and now?"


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
        # A message that starts a session in the middle of a thread names the call that reads the thread.
        assert run["user_message"] == (f"{NOTE}\n\n{text}" if reads and kind == "message" else text)

"""What the session of a thread is told about messages that it did not get.

The replies of people in a thread go to the thread's session. Two kinds of
messages of the thread do not reach it:

* A post that another session of the agent made there with
  ``send_channel_message``. The router counts it for the thread.
* The messages of bots and of people who cannot address the agent. Only the
  channel gateway sees them. It counts them, and the next message that it
  delivers from the thread carries the count.

A turn of the thread starts with one line for both: the number of such
messages, and the call that reads the thread.

The harness is the one of ``test_hosted_channel``: the fake gateway against
the real stream endpoint, with a real router, session manager, and database,
and a stand-in for the agent turn.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import pytest_asyncio

from nerve.channels.hosted.channel import thread_note, unseen_note
from nerve.db.unseen_posts import UNSEEN_POST_RETENTION_DAYS

from tests.fake_channel_gateway import from_member_in, message_event
from tests.test_hosted_channel import Hosted, start_hosted, stop_hosted
from tests.test_hosted_channel_notification_replies import deliver

pytestmark = pytest.mark.asyncio

CHANNEL = "C0123ABCD"
THREAD = "1700000000.000100"
TARGET = f"{CHANNEL}:{THREAD}"
KEY = f"slack:{TARGET}"
OTHER_SESSION = "cron:report:20260101-000000-0a1b2c3d"
HOW_TO_READ = f'call read_channel_messages with channel "slack" and target "{TARGET}"'


@pytest_asyncio.fixture
async def hosted(tmp_path, db, monkeypatch):
    harness = await start_hosted(tmp_path, db, monkeypatch)
    harness.config.slack.allow_outbound = True
    try:
        yield harness
    finally:
        await stop_hosted(harness)


async def reading_nothing(hosted: Hosted):
    """A stream whose connection reads no messages: it does not advertise ``history_read``."""
    stream = await hosted.stream(advertise=False)
    await stream.advertise(operations=["send", "reaction"])
    await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("send"))
    return stream


def reply(text: str, message_id: str) -> dict[str, Any]:
    """A member's message in the thread."""
    return message_event(text=text, conversation=CHANNEL, message_id=message_id, thread=THREAD)


def turn_text(text: str) -> str:
    """The text of the turn of a member's message in the thread, without a note."""
    return f"{from_member_in(TARGET)}\n{text}"


def told(count: int, text: str) -> str:
    """The text of such a turn that starts with the line for *count* messages and the call that reads them."""
    return f"{unseen_note(count, HOW_TO_READ)}\n\n{turn_text(text)}"


async def post(hosted: Hosted, text: str = "Which branch?", session_id: str | None = OTHER_SESSION) -> None:
    """Post in the thread as ``send_channel_message`` does."""
    decision = await hosted.router.deliver_addressed("slack", TARGET, text, session_id)
    assert decision.allowed and decision.thread_target == TARGET


async def counted(hosted: Hosted) -> int:
    """The posts that are counted for the thread now."""
    async with hosted.db.db.execute(
        "SELECT COALESCE(SUM(posts), 0) FROM channel_unseen_posts WHERE channel_key = ?", (KEY,),
    ) as cursor:
        return (await cursor.fetchone())[0]


async def deliver_counted(hosted: Hosted, stream, event: dict[str, Any], count: int) -> dict[str, Any]:
    """Deliver *event* with a delivery that counts *count* messages that the agent was not given."""
    before = len(hosted.turns.runs)
    inbox_id = hosted.gateway.store(event)
    hosted.gateway.inbox[-1]["delivery"]["undelivered_thread_messages"] = count
    await stream.nudge("invoke")
    assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
    await hosted.turns.wait_for(before + 1)
    return hosted.turns.runs[-1]


async def test_the_line_is_the_same_for_every_kind_of_message():
    assert unseen_note(3, HOW_TO_READ) == (
        "Before the message below, 3 more messages were posted in this thread and not given to you. "
        f'To read them, call read_channel_messages with channel "slack" and target "{TARGET}".'
    )
    assert unseen_note(1, HOW_TO_READ) == (
        "Before the message below, 1 more message was posted in this thread and not given to you. "
        f'To read it, call read_channel_messages with channel "slack" and target "{TARGET}".'
    )
    assert unseen_note(2) == "Before the message below, 2 more messages were posted in this thread and not given to you."


class TestPostsOfAnotherSession:
    async def test_the_next_turn_of_the_thread_names_the_post_and_the_read(self, hosted):
        stream = await hosted.stream()
        first = await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted)

        run = await deliver(hosted, stream, reply("the main one", "1700000000.000300"))

        assert run["session_id"] == first["session_id"]
        assert run["user_message"] == told(1, "the main one")
        # The line holds none of the post: the agent reads the thread.
        assert "Which branch?" not in run["user_message"]

    async def test_a_post_is_told_once(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted)
        await deliver(hosted, stream, reply("the main one", "1700000000.000300"))

        run = await deliver(hosted, stream, reply("and then?", "1700000000.000400"))

        assert run["user_message"] == turn_text("and then?")
        assert await counted(hosted) == 0

    async def test_every_message_of_a_post_in_several_parts_counts(self, hosted):
        stream = await hosted.stream(advertise=False)
        await stream.advertise(text_characters=10)
        await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("history_read"))
        await deliver(hosted, stream, reply("go on", "1700000000.000200"))
        await post(hosted, "first part\nsecond part\nthird")
        await post(hosted, "done")

        run = await deliver(hosted, stream, reply("ok", "1700000000.000300"))

        assert run["user_message"] == told(4, "ok")

    async def test_a_post_of_the_threads_own_session_does_not_count(self, hosted):
        stream = await hosted.stream()
        first = await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted, session_id=first["session_id"])

        run = await deliver(hosted, stream, reply("and then?", "1700000000.000300"))

        assert run["user_message"] == turn_text("and then?")

    async def test_a_post_without_a_known_session_counts(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted, "The report is ready.", session_id=None)

        run = await deliver(hosted, stream, reply("thanks", "1700000000.000300"))

        assert run["user_message"] == told(1, "thanks")

    @pytest.mark.parametrize("closed", [False, True], ids=["no_session_yet", "session_closed"])
    async def test_a_session_that_starts_in_the_thread_reads_all_of_it(self, hosted, closed):
        """Its first turn has the line about the earlier messages of the thread, which covers the post."""
        stream = await hosted.stream()
        if closed:
            first = await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
            await hosted.db.change_session_status(first["session_id"], "archived", event_type="archived")
        await post(hosted)
        assert await counted(hosted) == 1

        run = await deliver(hosted, stream, reply("the main one", "1700000000.000300"))

        assert run["user_message"] == f"{thread_note('slack', TARGET)}\n\n{turn_text('the main one')}"
        assert await counted(hosted) == 0

    async def test_a_send_that_fails_after_its_first_part_counts_what_it_posted(self, hosted):
        stream = await hosted.stream(advertise=False)
        await stream.advertise(text_characters=10)
        await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("history_read"))
        await deliver(hosted, stream, reply("go on", "1700000000.000200"))
        hosted.gateway.script("send", {"outcome": "succeeded"}, {
            "outcome": "unavailable", "reason_code": "provider_unavailable",
        })

        with pytest.raises(Exception, match="send operation unavailable"):
            await hosted.router.deliver_addressed("slack", TARGET, "first part\nsecond part", OTHER_SESSION)
        run = await deliver(hosted, stream, reply("ok", "1700000000.000300"))

        assert run["user_message"] == told(1, "ok")

    async def test_a_send_that_fails_at_its_first_part_counts_nothing(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("go on", "1700000000.000200"))
        hosted.gateway.script("send", {"outcome": "unavailable", "reason_code": "provider_unavailable"})

        with pytest.raises(Exception, match="send operation unavailable"):
            await hosted.router.deliver_addressed("slack", TARGET, "the report", OTHER_SESSION)

        assert await counted(hosted) == 0

    async def test_nothing_counts_where_no_tool_reads_the_thread(self, hosted):
        stream = await reading_nothing(hosted)
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted)

        run = await deliver(hosted, stream, reply("the main one", "1700000000.000300"))

        assert await counted(hosted) == 0
        assert run["user_message"] == turn_text("the main one")

    async def test_an_old_count_is_swept(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted)
        old = datetime.now(timezone.utc) - timedelta(days=UNSEEN_POST_RETENTION_DAYS + 1)
        assert await hosted.db.cleanup_old_unseen_posts() == 0
        await hosted.db._write("UPDATE channel_unseen_posts SET updated_at = ?", (old.isoformat(),))

        assert await hosted.db.cleanup_old_unseen_posts() == 1

        run = await deliver(hosted, stream, reply("thanks", "1700000000.000300"))
        assert run["user_message"] == turn_text("thanks")

    async def test_two_turns_at_once_do_not_both_take_the_count(self, hosted):
        await hosted.db.count_unseen_posts(KEY, 2)

        taken = await asyncio.gather(*(hosted.db.take_unseen_posts(KEY) for _ in range(8)))

        assert sorted(taken) == [0] * 7 + [2]


class TestMessagesThatTheGatewayDidNotDeliver:
    @pytest.mark.parametrize("count", [1, 3])
    async def test_a_later_turn_of_the_thread_names_the_count_and_the_read(self, hosted, count):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))

        run = await deliver_counted(hosted, stream, reply("do what it says", "1700000000.000300"), count)

        assert run["user_message"] == told(count, "do what it says")

    async def test_the_posts_of_other_sessions_and_the_gateways_count_are_one_number(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted, "The report is ready.")

        run = await deliver_counted(hosted, stream, reply("thanks", "1700000000.000300"), 2)

        assert run["user_message"] == told(3, "thanks")

    async def test_a_connection_that_reads_nothing_gets_the_count_alone(self, hosted):
        stream = await reading_nothing(hosted)
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))

        run = await deliver_counted(hosted, stream, reply("do what it says", "1700000000.000300"), 2)

        assert run["user_message"] == f"{unseen_note(2)}\n\n{turn_text('do what it says')}"
        assert "read_channel_messages" not in run["user_message"]

    async def test_the_first_turn_of_a_session_in_a_thread_has_the_thread_note_only(self, hosted):
        stream = await hosted.stream()

        run = await deliver_counted(hosted, stream, reply("do what it says", "1700000000.000300"), 4)

        assert run["user_message"] == f"{thread_note('slack', TARGET)}\n\n{turn_text('do what it says')}"

    async def test_a_delivery_without_a_count_adds_nothing(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))

        run = await deliver_counted(hosted, stream, reply("and then?", "1700000000.000300"), 0)

        assert run["user_message"] == turn_text("and then?")

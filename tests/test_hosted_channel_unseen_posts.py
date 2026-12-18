"""What the session of a thread is told about messages that it did not get.

The replies of people in a thread go to the thread's session. Two kinds of
messages of the thread do not reach it:

* A post that another session of the agent made there with
  ``send_channel_message``. The router keeps it for the thread, and the next
  message of the thread starts with it, for whichever session takes that
  message.
* The messages of bots and of people who cannot address the agent. Only the
  channel gateway sees them. It counts them, and the next message that it
  delivers from the thread carries the count.

The harness is the one of ``test_hosted_channel``: the fake gateway against
the real stream endpoint, with a real router, session manager, and database,
and a stand-in for the agent turn.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import pytest_asyncio

from nerve.channels.hosted.channel import thread_note, undelivered_note
from nerve.channels.router import UNSEEN_POSTS_SHOWN, unseen_posts_note
from nerve.db.unseen_posts import UNSEEN_POST_RETENTION_DAYS, UNSEEN_POST_TEXT_MAX

from tests.fake_channel_gateway import from_member_in, message_event
from tests.test_hosted_channel import Hosted, start_hosted, stop_hosted
from tests.test_hosted_channel_notification_replies import deliver

pytestmark = pytest.mark.asyncio

CHANNEL = "C0123ABCD"
THREAD = "1700000000.000100"
TARGET = f"{CHANNEL}:{THREAD}"
KEY = f"slack:{TARGET}"
OTHER_SESSION = "cron:report:20260101-000000-0a1b2c3d"
QUESTION = "Two questions before I go on:\n1. Which branch?\n2. May I restart the job?"
HOW_TO_READ = f'call read_channel_messages with channel "slack" and target "{TARGET}"'


@pytest_asyncio.fixture
async def hosted(tmp_path, db, monkeypatch):
    harness = await start_hosted(tmp_path, db, monkeypatch)
    harness.config.slack.allow_outbound = True
    try:
        yield harness
    finally:
        await stop_hosted(harness)


def reply(text: str, message_id: str) -> dict[str, Any]:
    """A member's message in the thread."""
    return message_event(text=text, conversation=CHANNEL, message_id=message_id, thread=THREAD)


def turn_text(text: str) -> str:
    """The text of the turn of a member's message in the thread, without a note."""
    return f"{from_member_in(TARGET)}\n{text}"


async def post(hosted: Hosted, text: str = QUESTION, session_id: str | None = OTHER_SESSION) -> str:
    """Post in the thread as ``send_channel_message`` does, and return the ID of the post."""
    decision = await hosted.router.deliver_addressed("slack", TARGET, text, session_id)
    assert decision.allowed and decision.thread_target == TARGET
    return decision.sent_ids[0]


async def kept(hosted: Hosted) -> int:
    async with hosted.db.db.execute("SELECT COUNT(*) FROM channel_unseen_posts") as cursor:
        return (await cursor.fetchone())[0]


class TestPostsOfAnotherSession:
    async def test_the_next_turn_of_the_thread_starts_with_the_post(self, hosted):
        stream = await hosted.stream()
        first = await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        message_id = await post(hosted)

        run = await deliver(hosted, stream, reply("the second one: yes", "1700000000.000300"))

        assert run["session_id"] == first["session_id"]
        note, _, rest = run["user_message"].partition(f"\n\n{from_member_in(TARGET)}")
        assert rest == "\nthe second one: yes"
        assert note.splitlines() == [
            "Since your last turn here, you posted in this conversation from another session. "
            "This session has not seen that post:",
            "",
            f"[{note.splitlines()[2][1:24]}, ID {message_id}, session {OTHER_SESSION}] "
            "Two questions before I go on:",
            "  1. Which branch?",
            "  2. May I restart the job?",
            "",
            "The message below may be an answer to it.",
        ]
        # The time of the post, to the second.
        datetime.strptime(note.splitlines()[2][1:24], "%Y-%m-%d %H:%M:%S UTC")

    async def test_a_post_is_shown_once(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted)
        await deliver(hosted, stream, reply("yes", "1700000000.000300"))

        run = await deliver(hosted, stream, reply("and then?", "1700000000.000400"))

        assert run["user_message"] == turn_text("and then?")
        assert await kept(hosted) == 0

    async def test_a_post_of_the_threads_own_session_is_not_kept(self, hosted):
        stream = await hosted.stream()
        first = await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted, session_id=first["session_id"])

        run = await deliver(hosted, stream, reply("and then?", "1700000000.000300"))

        assert run["user_message"] == turn_text("and then?")

    async def test_a_post_in_a_thread_without_a_session_goes_to_the_session_that_starts_there(self, hosted):
        stream = await hosted.stream()
        await post(hosted)
        assert await kept(hosted) == 1

        run = await deliver(hosted, stream, reply("which branch?", "1700000000.000300"))

        text = run["user_message"]
        assert f"session {OTHER_SESSION}] Two questions before I go on:" in text
        # The first turn of a session inside a thread also names the call that reads the thread.
        assert text.endswith(f"\n\n{thread_note('slack', TARGET)}\n\n{turn_text('which branch?')}")
        assert await kept(hosted) == 0

    async def test_a_post_goes_to_the_new_session_of_a_thread_whose_session_closed(self, hosted):
        """The post is kept for the thread, so a change of its session does not lose it."""
        stream = await hosted.stream()
        first = await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted)
        await hosted.db.change_session_status(first["session_id"], "archived", event_type="archived")

        run = await deliver(hosted, stream, reply("the second one: yes", "1700000000.000300"))

        assert run["session_id"] != first["session_id"]
        assert f"session {OTHER_SESSION}] Two questions before I go on:" in run["user_message"]
        assert await kept(hosted) == 0

    async def test_a_send_that_fails_after_its_first_part_is_kept_and_says_so(self, hosted):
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

        assert (
            f"session {OTHER_SESSION}] first part\n  second part\n"
            "  [The send of this post failed after its first part, so only the start of it is in the "
            f"conversation. To see what is there, {HOW_TO_READ}.]\n\nThe message below"
        ) in run["user_message"]

    async def test_a_send_that_fails_at_its_first_part_keeps_nothing(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("go on", "1700000000.000200"))
        hosted.gateway.script("send", {"outcome": "unavailable", "reason_code": "provider_unavailable"})

        with pytest.raises(Exception, match="send operation unavailable"):
            await hosted.router.deliver_addressed("slack", TARGET, "the report", OTHER_SESSION)

        assert await kept(hosted) == 0

    async def test_a_post_without_a_known_session_is_kept(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted, "The report is ready.", session_id=None)

        run = await deliver(hosted, stream, reply("thanks", "1700000000.000300"))

        assert "session unknown] The report is ready." in run["user_message"]

    @pytest.mark.parametrize("reads", [True, False], ids=["reads_messages", "reads_nothing"])
    async def test_a_long_post_is_cut_and_says_so(self, hosted, reads):
        stream = await hosted.stream(advertise=reads)
        if not reads:
            await stream.advertise(operations=["send", "reaction"])
        await hosted.gateway.wait_for(
            lambda: hosted.runtime.streams.connections("history_read" if reads else "send"),
        )
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        long_post = "r" * (UNSEEN_POST_TEXT_MAX + 3312)
        await post(hosted, long_post)

        run = await deliver(hosted, stream, reply("thanks", "1700000000.000300"))

        cut = (
            f"{'r' * UNSEEN_POST_TEXT_MAX}\n"
            f"  [Truncated: the post has 5,312 characters, and the first 2,000 are shown."
        )
        how = f" To read all of it, {HOW_TO_READ}.]" if reads else "]"
        assert f"{cut}{how}\n\nThe message below" in run["user_message"]
        assert "r" * (UNSEEN_POST_TEXT_MAX + 1) not in run["user_message"]

    async def test_only_the_last_posts_are_shown(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        for number in range(UNSEEN_POSTS_SHOWN + 2):
            await post(hosted, f"step {number} is done")

        run = await deliver(hosted, stream, reply("thanks", "1700000000.000300"))

        text = run["user_message"]
        assert f"[2 earlier posts are not shown. To read them, {HOW_TO_READ}.]" in text
        assert "step 1 is done" not in text
        assert [f"step {number} is done" in text for number in range(2, UNSEEN_POSTS_SHOWN + 2)] == (
            [True] * UNSEEN_POSTS_SHOWN
        )
        assert "This session has not seen those posts:" in text
        assert text.count("The message below may be an answer to them.") == 1

    async def test_old_posts_are_swept(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted)
        old = datetime.now(timezone.utc) - timedelta(days=UNSEEN_POST_RETENTION_DAYS + 1)
        assert await hosted.db.cleanup_old_unseen_posts() == 0
        await hosted.db._write("UPDATE channel_unseen_posts SET created_at = ?", (old.isoformat(),))

        assert await hosted.db.cleanup_old_unseen_posts() == 1

        run = await deliver(hosted, stream, reply("thanks", "1700000000.000300"))
        assert run["user_message"] == turn_text("thanks")


async def deliver_counted(hosted: Hosted, stream, event: dict[str, Any], count: int) -> dict[str, Any]:
    """Deliver *event* with a delivery that counts *count* messages that the agent was not given."""
    before = len(hosted.turns.runs)
    inbox_id = hosted.gateway.store(event)
    hosted.gateway.inbox[-1]["delivery"]["undelivered_thread_messages"] = count
    await stream.nudge("invoke")
    assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
    await hosted.turns.wait_for(before + 1)
    return hosted.turns.runs[-1]


class TestMessagesThatTheGatewayDidNotDeliver:
    @pytest.mark.parametrize("count,words", [(1, "1 other message was"), (3, "3 other messages were")])
    async def test_a_later_turn_of_the_thread_names_the_count_and_the_read(self, hosted, count, words):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))

        run = await deliver_counted(hosted, stream, reply("do what it says", "1700000000.000300"), count)

        note = undelivered_note(count, HOW_TO_READ)
        assert run["user_message"] == f"{note}\n\n{turn_text('do what it says')}"
        assert note.startswith(f"Since the last message that you got in this thread, {words} posted in it")
        assert note.endswith(f"To read {'it' if count == 1 else 'them'}, {HOW_TO_READ}.")

    async def test_a_connection_that_reads_nothing_gets_the_count_alone(self, hosted):
        stream = await hosted.stream(advertise=False)
        await stream.advertise(operations=["send", "reaction"])
        await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("send"))
        first = await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        # The engine stores the message of a turn when the turn starts; the stand-in turn does not.
        await hosted.db.add_message(first["session_id"], "user", first["user_message"], actor=None)

        run = await deliver_counted(hosted, stream, reply("do what it says", "1700000000.000300"), 2)

        assert run["user_message"] == f"{undelivered_note(2)}\n\n{turn_text('do what it says')}"
        assert "read_channel_messages" not in run["user_message"]

    async def test_the_first_turn_of_a_session_in_a_thread_has_the_thread_note_only(self, hosted):
        stream = await hosted.stream()

        run = await deliver_counted(hosted, stream, reply("do what it says", "1700000000.000300"), 4)

        assert run["user_message"] == f"{thread_note('slack', TARGET)}\n\n{turn_text('do what it says')}"

    async def test_the_first_turn_on_a_connection_that_reads_nothing_has_no_count(self, hosted):
        """The count is of the messages since the last one that the agent got: a new session got none."""
        stream = await hosted.stream(advertise=False)
        await stream.advertise(operations=["send", "reaction"])
        await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("send"))

        run = await deliver_counted(hosted, stream, reply("do what it says", "1700000000.000300"), 4)

        assert run["user_message"] == turn_text("do what it says")

    async def test_a_delivery_without_a_count_adds_nothing(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))

        run = await deliver_counted(hosted, stream, reply("and then?", "1700000000.000300"), 0)

        assert run["user_message"] == turn_text("and then?")

    async def test_the_posts_of_another_session_come_before_the_count(self, hosted):
        stream = await hosted.stream()
        await deliver(hosted, stream, reply("please run the report", "1700000000.000200"))
        await post(hosted, "The report is ready.")

        run = await deliver_counted(hosted, stream, reply("thanks", "1700000000.000300"), 1)

        text = run["user_message"]
        assert text.startswith("Since your last turn here, you posted in this conversation")
        assert text.endswith(f"\n\n{undelivered_note(1, HOW_TO_READ)}\n\n{turn_text('thanks')}")


async def test_a_post_whose_time_is_unreadable_is_still_shown():
    note = unseen_posts_note([{
        "created_at": "not a time", "message_id": "", "poster_session_id": "s 1\nforged line",
        "text": "", "text_length": 0, "partial": False,
    }])

    assert "[time unknown, session s 1 forged line] \n" in note


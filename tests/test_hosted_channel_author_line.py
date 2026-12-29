"""The line that names the author of a turn in a hosted channel.

The text of a Slack message does not say who wrote it, so the text of each
turn of hosted Slack has a line that names the person who wrote the message
or left the reaction, as a mention with the ID and a name:
``From <@U0123ABCD|Jane Doe>:``. The harness is the one of
``test_hosted_channel``: the fake gateway against the real stream endpoint,
with a real router, session manager, and database, and a stand-in for the
agent turn.

Covered here: the line of a message in a thread, of a top-level direct
message, and of a reaction, which shows its message without the line of that
message; two people in one thread; what comes before the line, which is the
line of a thread and the note of the ``tool`` answer mode, and what comes
after it, the files of the message; the name that the line shows; and the
target of the message's thread, which the line names while the agent may
post to a conversation that it names. The line itself is in
``test_hosted_channel_parts``. A provider whose entry does not ask for the
line is in ``test_hosted_channel_behaviour`` and ``test_hosted_email_channel``.
"""

from __future__ import annotations

from typing import Any

import pytest
import pytest_asyncio

from nerve import notes
from nerve.gateway.auth import AUTH_MODE_ENV, AUTH_MODE_EXTERNAL, pin_auth_mode

from tests.fake_channel_gateway import CONNECTION_ID, FROM_MEMBER, MESSAGE_EVENT, from_member_in, message_event
from tests.test_hosted_channel import start_hosted, stop_hosted
from tests.test_hosted_channel_actor import linked_to, person
from tests.test_hosted_channel_behaviour import announce
from tests.test_hosted_channel_notification_replies import deliver, reaction_to
from tests.test_hosted_channel_outbound import saved_line
from tests.test_hosted_channel_thread_sessions import CHANNEL, DIRECT, THREAD, direct, open_stream, reply

pytestmark = pytest.mark.asyncio

FROM_JANE = "From <@U0123ABCD|Jane Doe>:"
# The person that the gateway resolved from the author of every event here, and another person.
PERSON = MESSAGE_EVENT["admission"]["invoke"]["resolved_principal_id"]
ANOTHER_PERSON = "5b3e9d1c-2f4a-4c6e-8a0b-7d9f1e3c5a2b"
LOG = {"id": "F_LOG", "name": "rollback.log", "media_type": "text/plain", "size_bytes": 12}


@pytest.fixture
def external(monkeypatch):
    """Run the test in external mode, as ``create_app()`` would pin it."""
    monkeypatch.setenv(AUTH_MODE_ENV, AUTH_MODE_EXTERNAL)
    pin_auth_mode(AUTH_MODE_EXTERNAL)


@pytest_asyncio.fixture
async def hosted(tmp_path, db, monkeypatch):
    harness = await start_hosted(tmp_path, db, monkeypatch)
    try:
        yield harness
    finally:
        await stop_hosted(harness)


def by_jane(event: dict[str, Any]) -> dict[str, Any]:
    """*event* as the event of another member."""
    event["author"] = {"id": "U0123ABCD", "kind": "human", "display_name": "Jane Doe"}
    return event


class TestAuthorLine:
    async def test_a_message_in_a_thread_of_a_channel_starts_with_the_line(self, hosted):
        stream = await open_stream(hosted, reads=False)

        run = await deliver(hosted, stream, by_jane(reply()))

        assert run["user_message"] == f"{FROM_JANE}\nis it done?"

    async def test_a_top_level_direct_message_starts_with_the_line(self, hosted):
        stream = await open_stream(hosted, reads=False)

        run = await deliver(hosted, stream, by_jane(direct("what is on today?")))

        assert run["user_message"] == f"{FROM_JANE}\nwhat is on today?"

    async def test_a_reaction_names_who_left_it_and_shows_its_message_without_the_line_of_that_message(self, hosted):
        stream = await open_stream(hosted, reads=False)

        message = await deliver(hosted, stream, reply())
        reaction = await deliver(hosted, stream, by_jane(reaction_to(reply())))

        assert message["user_message"] == f"{FROM_MEMBER}\nis it done?"
        assert reaction["user_message"] == f"{FROM_JANE}\n{notes.reaction('thumbsup', 'is it done?')}"

    async def test_each_turn_of_two_people_in_one_thread_names_its_own_author(self, hosted):
        stream = await open_stream(hosted, reads=False)

        first = await deliver(hosted, stream, reply())
        second = await deliver(hosted, stream, by_jane(reply("not yet", "1700000000.000300")))

        assert first["session_id"] == second["session_id"]
        assert (first["user_message"], second["user_message"]) == (
            f"{FROM_MEMBER}\nis it done?", f"{FROM_JANE}\nnot yet",
        )


class TestWhatComesBeforeTheLine:
    """The notes of Nerve come before the line. What the person sent comes after it: the files, then
    the text."""

    async def test_the_line_of_a_thread_comes_before_it(self, hosted):
        stream = await open_stream(hosted, reads=True)

        run = await deliver(hosted, stream, reply())

        assert run["user_message"] == f"{notes.thread('slack', f'{CHANNEL}:{THREAD}')}\n\n{FROM_MEMBER}\nis it done?"

    async def test_the_note_of_the_tool_answer_mode_comes_before_it(self, hosted):
        stream = await hosted.stream(advertise=False)
        await announce(stream, "slack", CONNECTION_ID, answer="tool")

        run = await deliver(hosted, stream, direct("what is on today?"))

        assert run["user_message"] == f"{notes.unsent()}\n\n{FROM_MEMBER}\nwhat is on today?"

    @pytest.mark.parametrize(("said", "end"), [
        ("see the log", "\n\nsee the log"), ("", ""),
    ], ids=["with_text", "without_text"])
    async def test_the_files_of_the_message_come_after_it(self, hosted, said, end):
        hosted.gateway.files = {"F_LOG": b"rollback log"}
        stream = await hosted.stream()

        text = (await deliver(hosted, stream, {**direct(said), "attachments": [LOG]}))["user_message"]

        log = notes.file(
            "file", "0 KB", name="rollback.log", media_type="text/plain",
            saved=str(saved_line(text, "rollback.log (text/plain)")), inline="rollback log",
        )
        assert text == f"{FROM_MEMBER}\n{log}{end}"


class TestNameInTheLine:
    """The line shows the first name that there is: the stored name of the turn's actor, the name of
    the person that the event links to the author, when that is the resolved person, and the author's
    own name."""

    async def test_the_stored_name_of_the_actor_comes_first(self, external, hosted):
        await hosted.db.upsert_external_actor(PERSON, "Jane Doe")
        stream = await open_stream(hosted, reads=False)

        run = await deliver(hosted, stream, linked_to(reply(), PERSON, "J. Doe"))

        assert run["actor"] == person(PERSON, "Jane Doe")
        assert run["user_message"] == "From <@U_FIXTURE_MEMBER|Jane Doe>:\nis it done?"

    async def test_without_an_actor_the_linked_person_gives_the_name(self, hosted):
        stream = await open_stream(hosted, reads=False)

        run = await deliver(hosted, stream, linked_to(reply(), PERSON, "J. Doe"))

        assert run["actor"] is None
        assert run["user_message"] == "From <@U_FIXTURE_MEMBER|J. Doe>:\nis it done?"

    async def test_without_both_the_author_has_its_own_name(self, external, hosted):
        """The actor has no stored name, and the event links the author to another person."""
        stream = await open_stream(hosted, reads=False)

        run = await deliver(hosted, stream, linked_to(reply(), ANOTHER_PERSON, "J. Doe"))

        assert run["actor"] == person(PERSON)
        assert run["user_message"] == "From <@U_FIXTURE_MEMBER|Example Member>:\nis it done?"

    async def test_an_author_without_any_name_is_its_id_alone(self, hosted):
        stream = await open_stream(hosted, reads=False)
        event = reply()
        del event["author"]["display_name"]

        run = await deliver(hosted, stream, event)

        assert run["user_message"] == "From <@U_FIXTURE_MEMBER>:\nis it done?"


class TestTargetInTheLine:
    """While the agent may post to a conversation that it names (``slack.allow_outbound``), the line
    also names the target of the message's thread. A task or a cron run that gets it posts in the
    thread later. Without the switch, the line names the author alone, as in every other test here."""

    @pytest_asyncio.fixture
    async def posting(self, hosted):
        hosted.config.slack.allow_outbound = True
        return hosted

    async def test_a_top_level_message_of_a_channel_names_the_thread_that_it_roots(self, posting):
        stream = await open_stream(posting, reads=False)
        mention = message_event(
            text="summarize the deploys", conversation=CHANNEL, message_id="1700000500.000100", mention_agent=True,
        )

        run = await deliver(posting, stream, mention)

        assert run["user_message"] == f"{from_member_in(f'{CHANNEL}:1700000500.000100')}\nsummarize the deploys"

    async def test_a_reply_and_a_reaction_name_the_thread_of_their_message(self, posting):
        stream = await open_stream(posting, reads=False)

        message = await deliver(posting, stream, reply())
        reaction = await deliver(posting, stream, reaction_to(reply()))

        line = from_member_in(f"{CHANNEL}:{THREAD}")
        assert message["user_message"] == f"{line}\nis it done?"
        assert reaction["user_message"] == f"{line}\n{notes.reaction('thumbsup', 'is it done?')}"

    async def test_a_top_level_direct_message_names_the_thread_that_it_roots(self, posting):
        stream = await open_stream(posting, reads=False)

        run = await deliver(posting, stream, direct("what is on today?"))

        assert run["user_message"] == f"{from_member_in(f'{DIRECT}:{THREAD}')}\nwhat is on today?"

    async def test_the_line_of_a_thread_names_the_same_target_before_it(self, posting):
        stream = await open_stream(posting, reads=True)

        run = await deliver(posting, stream, reply())

        target = f"{CHANNEL}:{THREAD}"
        assert run["user_message"] == f"{notes.thread('slack', target)}\n\n{from_member_in(target)}\nis it done?"

    async def test_the_switch_is_read_for_each_turn(self, posting):
        stream = await open_stream(posting, reads=False)

        first = await deliver(posting, stream, reply())
        posting.config.slack.allow_outbound = False
        second = await deliver(posting, stream, reply("and now?", "1700000000.000300"))

        assert first["user_message"] == f"{from_member_in(f'{CHANNEL}:{THREAD}')}\nis it done?"
        assert second["user_message"] == f"{FROM_MEMBER}\nand now?"

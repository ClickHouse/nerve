"""The checks that Nerve applies to channel contract frames.

The gateway checks the contract itself. These tests cover only what Nerve's
own code relies on: the frame kinds that it handles, the members that it
reads, the values that it branches on, and its size bounds.
"""

from __future__ import annotations

import copy
import dataclasses
import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from nerve.channels.hosted.contract import (
    AuthorReference,
    ConnectionBehaviour,
    Drain,
    Envelope,
    Heartbeat,
    HistoryPage,
    HistoryReadOperation,
    InboxAck,
    InboxAckItem,
    InboxRead,
    LinkedPrincipal,
    MetadataEntry,
    Negotiation,
    Operation,
    OperationResult,
    Payload,
    Rejected,
    RepoWatch,
    SourceFilters,
    SourceSubscription,
    Subscriptions,
    decode_envelope,
    decode_history_page,
    encode_envelope,
    validate_inbox_read_result,
    validate_operation_result,
)
from nerve.channels.hosted.contract.model import (
    ActionElement,
    ActionsContent,
    AttachmentReference,
    AttachmentTarget,
    ContentPart,
    ContentReference,
    ConversationListOperation,
    ConversationLookupOperation,
    ConversationReference,
    DeleteOperation,
    EditOperation,
    FileReadOperation,
    FileSendOperation,
    FileUpload,
    InteractionOperation,
    InteractionTarget,
    MessageContainer,
    MessageReference,
    MessageTarget,
    NotifyOperation,
    Reaction,
    ReactionOperation,
    SendOperation,
    TextContent,
    ThreadReference,
    TransferChunk,
    TypingOperation,
)
from nerve.channels.hosted.contract.model import (
    MAX_LIST_RESULTS,
    MAX_LOOKUP_RESULTS,
    MAX_TEXT_BYTES,
    RETRY_SAFE_OPERATIONS,
    SEND_ALSO_IN_CONVERSATION,
)
from nerve.channels.hosted.contract.wire import decode_record, dumps, encode_record
from nerve.channels.hosted.runtime import RECEIVE_LIMITS
from tests.fake_channel_gateway import (
    CONNECTION_ID,
    capabilities,
    gateway_negotiation,
    history_event,
    history_page,
    message_event,
    source_record_event,
)


def direct_message(**changes: Any) -> dict[str, Any]:
    return message_event(conversation="D0DIRECT", conversation_kind="direct", **changes)


def frame(kind: str, body: dict[str, Any], **envelope: Any) -> dict[str, Any]:
    return {"version": "1", "kind": kind, "request_id": "g-1", **envelope, "payload": {kind: body}}


def page(*events: dict[str, Any]) -> dict[str, Any]:
    stored = []
    for index, event in enumerate(events):
        event = copy.deepcopy(event)
        event["delivery"] = {"inbox_id": str(1000 + index), "received_at": "2026-09-16T10:00:00.350Z"}
        stored.append(event)
    body = {"outcome": "succeeded", "events": stored}
    return {"version": "1", "kind": "inbox_read_result", "correlation_id": "n-1",
            "payload": {"inbox_read_result": body}}


def decode(value: dict[str, Any] | str, limit: int = 262144) -> Envelope:
    return decode_envelope(value if isinstance(value, str) else json.dumps(value), limit)


def reason(value: dict[str, Any] | str, limit: int = 262144) -> str:
    with pytest.raises(Rejected) as error:
        decode(value, limit)
    return error.value.reason


class TestDecoding:
    def test_a_page_decodes_into_the_members_that_nerve_reads(self):
        event = decode(page(direct_message(thread="1.0"))).body.events[0]

        assert event.delivery.inbox_id == "1000"
        assert event.admission.purpose == "invoke"
        assert event.connection_id == uuid.UUID(CONNECTION_ID)
        assert event.thread.id == "1.0"
        assert event.content[0].text.body == "hello"
        assert event.occurred_at == datetime(2026, 9, 16, 10, 0, 0, 100000, tzinfo=timezone.utc)

    def test_an_event_can_name_the_message_that_it_replies_to(self):
        reply, plain = (
            decode(page(direct_message(thread="1.0", **members))).body.events[0]
            for members in ({"reply_to": "card-7"}, {})
        )

        assert reply.reply_to == MessageReference(id="card-7")
        assert json.loads(dumps(reply))["reply_to"] == {"id": "card-7"}
        # An older gateway leaves the member out, and so does the encoding.
        assert plain.reply_to is None
        assert "reply_to" not in json.loads(dumps(plain))
        assert dataclasses.replace(reply, reply_to=None) == plain

    def test_unknown_members_are_ignored(self):
        value = page(direct_message())
        value["trace"] = {"traceparent": "00-" + "1" * 32 + "-" + "2" * 16 + "-01"}
        value["payload"]["inbox_read_result"]["events"][0]["new_member"] = {"any": ["shape"]}

        assert decode(value).body.events[0].kind == "message"

    def test_a_mention_of_the_agent_carries_the_self_flag(self):
        [mention, text] = decode(page(message_event(mention_agent=True))).body.events[0].content

        assert (mention.reference.id, mention.reference.self) == ("U_FIXTURE_AGENT", True)
        assert text.reference is None

    def test_a_member_of_another_type_is_malformed(self):
        value = page(direct_message())
        value["payload"]["inbox_read_result"]["events"][0]["connection_id"] = 7

        assert reason(value) == "malformed_frame"

    def test_invalid_json_is_malformed(self):
        assert reason('{"version": "1",') == "malformed_frame"

    def test_a_timestamp_with_an_offset_and_nanoseconds_decodes(self):
        value = frame("heartbeat", {"sequence": 1, "sent_at": "2026-09-16T12:00:00.123456789+02:00"})

        sent_at = decode(value).body.sent_at
        assert sent_at == datetime(2026, 9, 16, 10, 0, 0, 123456, tzinfo=timezone.utc)

    def test_a_frame_above_the_receive_limit_is_refused_before_parsing(self):
        assert reason("x" * 16385, 16384) == "frame_too_large"


class TestFrameChecks:
    def test_another_protocol_version_is_refused(self):
        assert reason({**frame("heartbeat", {"sequence": 1}), "version": "2"}) == "version_unsupported"

    @pytest.mark.parametrize("kind", ["inbox_read", "operation", "platform_control", "unknown"])
    def test_a_kind_that_nerve_does_not_take_from_the_gateway_is_refused(self, kind):
        assert reason(frame(kind, {})) == "kind_unsupported"

    def test_a_frame_without_its_payload_member_is_malformed(self):
        value = frame("heartbeat", {"sequence": 1})
        value["payload"] = {"drain": {"reason": "rollout"}}

        assert reason(value) == "malformed_frame"

    def test_capabilities_name_their_connection(self):
        assert reason(frame("capabilities", capabilities())) == "scope_mismatch"
        body = decode(frame("capabilities", capabilities(), connection_id=CONNECTION_ID)).body
        assert "send" in body.operations and body.limits.text_characters == 4000

    @pytest.mark.parametrize("change", [{"supported_versions": ["2"]}, {"delivery_modes": ["push"]}])
    def test_a_negotiation_needs_version_1_and_pull(self, change):
        assert reason(frame("negotiation", {**gateway_negotiation(), **change})) == "version_unsupported"

    @pytest.mark.parametrize("limits", [{"frame_bytes": 16383}, {"in_flight_requests": 0}])
    def test_a_negotiation_needs_usable_limits(self, limits):
        assert reason(frame("negotiation", gateway_negotiation(**limits))) == "limit_exceeded"


class TestInboxPages:
    @pytest.mark.parametrize("member", ["event_id", "delivery", "admission", "message", "author"])
    def test_an_event_needs_the_members_that_nerve_reads(self, member):
        value = page(direct_message())
        del value["payload"]["inbox_read_result"]["events"][0][member]

        assert reason(value) == "malformed_frame"

    def test_an_invoke_needs_its_invoke_member(self):
        value = page(direct_message())
        del value["payload"]["inbox_read_result"]["events"][0]["admission"]["invoke"]

        assert reason(value) == "malformed_frame"

    def test_an_unknown_admission_purpose_is_refused(self):
        value = page(direct_message())
        value["payload"]["inbox_read_result"]["events"][0]["admission"]["purpose"] = "inspect"

        assert reason(value) == "kind_unsupported"

    def test_an_unknown_inbox_outcome_is_refused(self):
        value = page()
        value["payload"]["inbox_read_result"]["outcome"] = "partial"

        assert reason(value) == "kind_unsupported"

    def test_a_page_larger_than_the_read_is_refused(self):
        result = decode(page(direct_message(message_id="1"), direct_message(message_id="2"))).body

        with pytest.raises(Rejected) as error:
            validate_inbox_read_result(InboxRead(maximum_events=1, maximum_bytes=16384), result, 1000)
        assert error.value.reason == "limit_exceeded"
        with pytest.raises(Rejected):
            validate_inbox_read_result(InboxRead(maximum_events=2, maximum_bytes=16384), result, 16385)

    def test_one_event_may_exceed_the_read_byte_limit(self):
        result = decode(page(direct_message())).body

        validate_inbox_read_result(InboxRead(maximum_events=1, maximum_bytes=16384), result, 20000)


PERSON_ID = "40306775-652f-4543-b432-4cb8ec5250c3"


def linked(event: dict[str, Any], person: Any) -> dict[str, Any]:
    event["author"]["linked_principal"] = person
    return event


def author_of(value: dict[str, Any]) -> AuthorReference:
    return decode(value).body.events[0].author


class TestLinkedPrincipal:
    """The person that the gateway linked to the author: attribution only."""

    @pytest.mark.parametrize("purpose", ["invoke", "observe"])
    def test_a_linked_person_decodes(self, purpose):
        event = direct_message() if purpose == "invoke" else message_event(purpose="observe")
        event = linked(event, {"id": PERSON_ID, "display_name": "Ada Lovelace"})

        author = author_of(page(event))

        assert author.linked_person == LinkedPrincipal(id=uuid.UUID(PERSON_ID), display_name="Ada Lovelace")
        assert (author.id, author.display_name) == ("U_FIXTURE_MEMBER", "Example Member")

    def test_an_event_from_an_older_gateway_has_no_linked_person(self):
        author = author_of(page(message_event(purpose="observe")))

        assert (author.linked_principal, author.linked_person) == (None, None)

    @pytest.mark.parametrize("person", [
        {"id": PERSON_ID},
        {"id": PERSON_ID, "display_name": ""},
        {"id": PERSON_ID, "display_name": "é" * 128},
        {"id": PERSON_ID, "display_name": "Ada", "email": "ada@example.com"},
    ], ids=["no_name", "empty_name", "name_at_the_limit", "unknown_member"])
    def test_a_linked_person_that_the_gateway_takes_is_kept(self, person):
        author = author_of(page(linked(direct_message(), person)))

        assert author.linked_person is not None
        assert author.linked_person.id == uuid.UUID(PERSON_ID)

    @pytest.mark.parametrize("person", [
        {"id": "00000000-0000-0000-0000-000000000000", "display_name": "Ada"},
        {"display_name": "Ada"},
        {},
        {"id": PERSON_ID, "display_name": "é" * 128 + "a"},
        {"id": PERSON_ID, "display_name": "   "},
        {"id": PERSON_ID, "display_name": "Ada\nLovelace"},
    ], ids=["nil_id", "no_id", "empty", "name_above_the_limit", "blank_name", "control_character"])
    def test_a_linked_person_that_is_not_valid_is_no_linked_person(self, person):
        event = decode(page(linked(message_event(purpose="observe"), person))).body.events[0]

        assert event.author.linked_principal is not None
        assert event.author.linked_person is None
        assert event.author.id == "U_FIXTURE_MEMBER"

    @pytest.mark.parametrize("person", [
        PERSON_ID,
        {"id": "not-a-uuid"},
        {"id": 7},
        {"id": PERSON_ID, "display_name": 7},
    ], ids=["not_an_object", "id_not_a_uuid", "id_not_a_string", "name_not_a_string"])
    def test_a_member_of_another_type_is_malformed(self, person):
        assert reason(page(linked(direct_message(), person))) == "malformed_frame"

    def test_the_member_changes_nothing_else_that_nerve_reads(self):
        plain = message_event(purpose="observe")
        with_person = linked(copy.deepcopy(plain), {"id": PERSON_ID, "display_name": "Ada Lovelace"})

        without, linked_event = (decode(page(event)).body.events[0] for event in (plain, with_person))

        assert linked_event.author.linked_principal is not None
        assert dataclasses.replace(linked_event, author=dataclasses.replace(
            linked_event.author, linked_principal=None,
        )) == without


class TestOperationResults:
    SEND = Operation(kind="send", deadline_millis=30000, send=SendOperation())
    READ = Operation(kind="file_read", deadline_millis=30000, file_read=FileReadOperation(length_bytes=10))

    def result(self, **members: Any) -> OperationResult:
        value = frame("operation_result", members, connection_id=CONNECTION_ID)
        del value["request_id"]
        value["correlation_id"] = "n-1"
        return decode(value).body

    def refused(self, operation: Operation, **members: Any) -> str:
        with pytest.raises(Rejected) as error:
            validate_operation_result(operation, self.result(**members))
        return error.value.reason

    def test_a_result_needs_a_known_outcome(self):
        value = frame("operation_result", {"kind": "send", "outcome": "done"}, connection_id=CONNECTION_ID)

        assert reason(value) == "kind_unsupported"

    def test_a_result_answers_its_own_operation_kind(self):
        assert self.refused(self.SEND, kind="edit", outcome="succeeded") == "scope_mismatch"

    def test_a_successful_send_and_read_carry_the_output_that_nerve_reads(self):
        assert self.refused(self.SEND, kind="send", outcome="succeeded") == "malformed_frame"
        assert self.refused(self.READ, kind="file_read", outcome="succeeded") == "malformed_frame"
        validate_operation_result(self.SEND, self.result(kind="send", outcome="forbidden"))

    NOTIFY = Operation(kind="notify", deadline_millis=30000, notify=NotifyOperation())
    NOTIFY_TARGET: dict[str, Any] = {"conversation": {"id": "C0NOTICES"}, "message": {"id": "1.2"}}

    def test_a_successful_notify_names_the_conversation_that_the_gateway_chose(self):
        result = self.result(kind="notify", outcome="succeeded", target=self.NOTIFY_TARGET)

        validate_operation_result(self.NOTIFY, result)
        assert (result.target.conversation.id, result.target.message.id) == ("C0NOTICES", "1.2")
        assert self.refused(self.NOTIFY, kind="send", outcome="succeeded", target=self.NOTIFY_TARGET) == (
            "scope_mismatch"
        )
        validate_operation_result(
            self.NOTIFY, self.result(kind="notify", outcome="forbidden", reason_code="invalid_target"),
        )

    def test_a_notify_message_may_root_its_own_thread(self):
        target = {**self.NOTIFY_TARGET, "thread": {"id": "1.2"}}

        validate_operation_result(self.NOTIFY, self.result(kind="notify", outcome="succeeded", target=target))

    def test_a_successful_notify_needs_a_target(self):
        assert self.refused(self.NOTIFY, kind="notify", outcome="succeeded") == "malformed_frame"

    @pytest.mark.parametrize(("change", "expected"), [
        ({"message": {}}, "malformed_frame"),
        ({"message": {"id": ""}}, "malformed_frame"),
        ({"message": {"id": "1" * 257}}, "malformed_frame"),
        ({"message": {"id": "1.\x072"}}, "malformed_frame"),
        ({"message": {"id": "   "}}, "malformed_frame"),
        ({"conversation": {}}, "malformed_frame"),
        ({"conversation": {"id": "C0NOTICES", "kind": "channel"}}, "malformed_frame"),
        ({"conversation": {"id": "C0NOTICES", "display_name": "notices"}}, "malformed_frame"),
        ({"thread": {"id": ""}}, "malformed_frame"),
        ({"thread": {"id": "1.1"}}, "scope_mismatch"),
        ({"topic": {"id": "T1"}}, "scope_mismatch"),
    ], ids=[
        "no_message", "empty_message", "long_message", "control_character", "blank_message", "no_conversation",
        "conversation_kind", "conversation_name", "empty_thread", "another_thread", "topic",
    ])
    def test_a_notify_target_that_the_gateway_would_refuse_is_refused(self, change, expected):
        target = {**self.NOTIFY_TARGET, **change}

        assert self.refused(self.NOTIFY, kind="notify", outcome="succeeded", target=target) == expected

    def test_results_and_transfers_name_their_connection(self):
        assert reason(frame("operation_result", {"kind": "send", "outcome": "forbidden"})) == "scope_mismatch"
        assert reason(frame("transfer", {"transfer_id": "t", "total_bytes": 1, "data": "AA=="})) == "scope_mismatch"

    def test_only_a_successful_read_carries_a_transfer(self):
        transfer = {"transfer_id": "t", "total_bytes": 4}
        target = {"conversation": {"id": "C1"}, "message": {"id": "1.2"}}

        assert self.refused(self.READ, kind="file_read", outcome="unavailable", transfer=transfer) == "malformed_frame"
        assert self.refused(
            self.SEND, kind="send", outcome="succeeded", target=target, transfer=transfer,
        ) == "malformed_frame"

    def test_a_chunk_stays_inside_its_transfer_and_ends_with_it(self):
        def chunk(**members: Any) -> dict[str, Any]:
            body = {"transfer_id": "t", "offset": 0, "total_bytes": 3, "data": "AAA=", "final": False, **members}
            return frame("transfer", body, connection_id=CONNECTION_ID)

        assert reason(chunk(offset=2, final=True)) == "limit_exceeded"
        assert reason(chunk(final=True)) == "malformed_frame"
        assert reason(chunk(offset=1)) == "malformed_frame"

    def test_capabilities_need_usable_limits(self):
        assert reason(frame("capabilities", capabilities(text_characters=0), connection_id=CONNECTION_ID)) == (
            "limit_exceeded"
        )
        value = frame("capabilities", capabilities(), connection_id=CONNECTION_ID)
        del value["payload"]["capabilities"]["limits"]
        assert reason(value) == "limit_exceeded"


# A copy of the channel contract's sample of a connection that announces its
# provider and behaviour. It must stay byte for byte the same as the
# contract's ``testdata/frames/gateway/capabilities_behaviour.json``.
BEHAVIOUR_SAMPLE = Path(__file__).parent / "fixtures" / "channel_contract" / "capabilities_behaviour.json"
# The SHA-256 of the contract's sample, which the copy must match.
BEHAVIOUR_SAMPLE_SHA256 = "62b4e7b2549cbe19e41bf44699f621db0db8685b35c612f6387b0b28a61f83ed"
# A copy of the contract's sample of the email connection that reads the
# files of a mail: ``testdata/frames/gateway/capabilities_email.json``.
EMAIL_SAMPLE = Path(__file__).parent / "fixtures" / "channel_contract" / "capabilities_email.json"
EMAIL_SAMPLE_SHA256 = "37c05d0aaff8d7a28fb9d1481e35a54caf38f6fea96bcb8869044c0b28d8e50b"


def behaviour_frame(**behaviour: Any) -> dict[str, Any]:
    body = capabilities()
    body["provider"] = "slack"
    body["behaviour"] = behaviour
    return frame("capabilities", body, connection_id=CONNECTION_ID)


class TestConnectionBehaviour:
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self):
        assert hashlib.sha256(BEHAVIOUR_SAMPLE.read_bytes()).hexdigest() == BEHAVIOUR_SAMPLE_SHA256

    def test_the_contract_sample_decodes_into_its_provider_and_behaviour(self):
        envelope = decode(BEHAVIOUR_SAMPLE.read_text(encoding="utf-8"))
        body = envelope.body

        assert envelope.connection_id == uuid.UUID("8c82bd61-913c-40f2-b7cb-c50ba5c56a07")
        assert (body.provider, body.operations, body.limits.text_characters) == ("email", (), 4000)
        assert body.behaviour == ConnectionBehaviour(answer="tool", reply_tool="mcp__email__send", session="keep")
        assert (body.behaviour.posts_answer, body.behaviour.keeps_session) == (False, True)
        assert body.serves("email") and not body.serves("slack")

    def test_the_copy_of_the_email_sample_has_its_exact_bytes(self):
        assert hashlib.sha256(EMAIL_SAMPLE.read_bytes()).hexdigest() == EMAIL_SAMPLE_SHA256

    def test_the_email_sample_with_its_self_decodes_into_file_read_and_its_behaviour(self):
        """Nerve reads no ``self``: the member is ignored, as in a Slack frame."""
        envelope = decode(EMAIL_SAMPLE.read_text(encoding="utf-8"))
        body = envelope.body

        assert json.loads(EMAIL_SAMPLE.read_text(encoding="utf-8"))["payload"]["capabilities"]["self"]["kind"] == "app"
        assert envelope.connection_id == uuid.UUID("8c82bd61-913c-40f2-b7cb-c50ba5c56a07")
        assert (body.provider, body.operations, body.limits.file_bytes) == ("email", ("file_read",), 16777216)
        assert body.behaviour == ConnectionBehaviour(answer="tool", reply_tool="mcp__email__send", session="keep")
        assert body.serves("email") and not body.serves("slack")

    def test_without_provider_and_behaviour_the_defaults_apply(self):
        body = decode(frame("capabilities", capabilities(), connection_id=CONNECTION_ID)).body

        assert (body.provider, body.behaviour) == ("", ConnectionBehaviour())
        assert (body.behaviour.posts_answer, body.behaviour.keeps_session) == (True, False)
        assert body.serves("slack") and body.serves("email")

    @pytest.mark.parametrize("behaviour", [{}, {"answer": "post", "session": "rotate"}, {"answer": "", "session": ""}])
    def test_the_slack_behaviour_is_the_default(self, behaviour):
        body = decode(behaviour_frame(**behaviour)).body

        assert (body.provider, body.behaviour.posts_answer, body.behaviour.keeps_session) == ("slack", True, False)

    def test_a_tool_answer_needs_no_reply_tool(self):
        body = decode(behaviour_frame(answer="tool")).body

        assert (body.behaviour.posts_answer, body.behaviour.reply_tool) == (False, "")

    def test_unknown_behaviour_members_are_ignored(self):
        body = decode(behaviour_frame(answer="tool", presence="none")).body

        assert body.behaviour == ConnectionBehaviour(answer="tool")

    @pytest.mark.parametrize("behaviour", [{"answer": "none"}, {"session": "pinned"}, {"answer": "POST"}])
    def test_an_unknown_mode_is_refused(self, behaviour):
        assert reason(behaviour_frame(**behaviour)) == "kind_unsupported"

    @pytest.mark.parametrize("behaviour", [
        {"reply_tool": "send"},
        {"answer": "post", "reply_tool": "send"},
        {"answer": "tool", "reply_tool": "Send"},
        {"answer": "tool", "reply_tool": "send-reply"},
        {"answer": "tool", "reply_tool": "x" * 129},
        {"answer": "tool", "reply_tool": "send\n"},
    ], ids=["no_answer_mode", "post", "upper_case", "hyphen", "too_long", "line_feed"])
    def test_a_reply_tool_outside_its_rules_is_malformed(self, behaviour):
        assert reason(behaviour_frame(**behaviour)) == "malformed_frame"

    def test_a_reply_tool_of_128_characters_is_taken(self):
        body = decode(behaviour_frame(answer="tool", reply_tool="x" * 128)).body

        assert body.behaviour.reply_tool == "x" * 128

    @pytest.mark.parametrize("provider", ["Slack", "slack chat", "x" * 65])
    def test_a_provider_that_is_not_a_lowercase_token_is_malformed(self, provider):
        value = behaviour_frame()
        value["payload"]["capabilities"]["provider"] = provider

        assert reason(value) == "malformed_frame"

    def test_a_behaviour_of_another_type_is_malformed(self):
        value = behaviour_frame()
        value["payload"]["capabilities"]["behaviour"] = "tool"

        assert reason(value) == "malformed_frame"


FIXTURES = Path(__file__).parent / "fixtures" / "channel_contract"
# Copies of the contract's samples of a channel list and a lookup by name:
# ``testdata/frames/nerve/operation_conversation_list.json``,
# ``testdata/frames/nerve/operation_conversation_lookup_name.json`` and
# ``testdata/frames/gateway/operation_result_conversation_list.json``. Each
# copy must match the SHA-256 of its sample.
CHANNEL_LIST_SAMPLES = {
    "operation_conversation_list.json": "99d7d59045a974ee7d489c17170153e24a6fcc4278a1ac3dc89156e7fe25ee73",
    "operation_conversation_lookup_name.json": "56f83b27a437cc9539b6311dc47436665c5ced0dcd986c9006508c75acc28cc1",
    "operation_result_conversation_list.json": "9e7ccc0e4a3e0252d76c623b36194dc74eb1ad98fd59cdbfbea0320c8a07c744",
}
LIST = Operation(kind="conversation_list", deadline_millis=10000, conversation_list=ConversationListOperation())
LOOKUP = Operation(
    kind="conversation_lookup", deadline_millis=10000,
    conversation_lookup=ConversationLookupOperation(name="deploys"),
)


def sample(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def channel(number: int, **members: Any) -> dict[str, Any]:
    return {"id": f"C_FIXTURE_{number:04d}", "kind": "channel", "display_name": f"room-{number:04d}", **members}


def listed(operation: Operation, *conversations: dict[str, Any]) -> OperationResult:
    """A successful result of *operation* with *conversations*, decoded and checked as a frame."""
    body: dict[str, Any] = {"kind": operation.kind, "outcome": "succeeded"}
    if conversations:
        body["conversations"] = list(conversations)
    value = frame("operation_result", body, connection_id=CONNECTION_ID)
    del value["request_id"]
    value["correlation_id"] = "n-29"
    return decode(value).body


# Copies of the contract's samples of a connection that accepts a send into
# a thread that the conversation shows as well, and of such a send:
# ``testdata/frames/gateway/capabilities_operation_options.json`` and
# ``testdata/frames/nerve/operation_send_also_in_conversation.json``. Each
# copy must match the SHA-256 of its sample.
OPERATION_OPTION_SAMPLES = {
    "capabilities_operation_options.json": "110505e17e667839a5225906efcd159ba27989806331f2393c38e731fd986c4e",
    "operation_send_also_in_conversation.json": "87926514db31d851482b6ecab184fd34695bff9ab3ae785bbe321fdcd5eea518",
}
ALSO_IN_CONVERSATION = Operation(kind="send", deadline_millis=30000, send=SendOperation(
    destination=MessageContainer(
        conversation=ConversationReference(id="C_FIXTURE_CHANNEL"),
        thread=ThreadReference(id="1700000000.000100"),
    ),
    content=(ContentPart(kind="text", text=TextContent(format="markdown", body="The deployment is done.")),),
    also_in_conversation=True,
))


class TestOperationOptions:
    @pytest.mark.parametrize("name", sorted(OPERATION_OPTION_SAMPLES))
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self, name):
        assert hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() == OPERATION_OPTION_SAMPLES[name]

    def test_the_capabilities_sample_decodes_into_its_operation_option(self):
        body = decode(json.dumps(sample("capabilities_operation_options.json"))).body

        assert body.operation_options == (SEND_ALSO_IN_CONVERSATION,)
        assert "send" in body.operations and body.serves("slack")

    def test_capabilities_without_the_member_have_no_option(self):
        body = decode(frame("capabilities", capabilities(), connection_id=CONNECTION_ID)).body

        assert body.operation_options == ()

    def test_nerve_sends_the_operation_of_the_sample(self):
        value = sample("operation_send_also_in_conversation.json")["payload"]["operation"]

        assert encode_record(ALSO_IN_CONVERSATION) == value
        assert decode_record(Operation, value) == ALSO_IN_CONVERSATION

    def test_a_send_without_the_option_has_no_such_member(self):
        plain = dataclasses.replace(ALSO_IN_CONVERSATION.send, also_in_conversation=False)

        assert "also_in_conversation" not in encode_record(plain)


class TestChannelLists:
    @pytest.mark.parametrize("name", sorted(CHANNEL_LIST_SAMPLES))
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self, name):
        assert hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() == CHANNEL_LIST_SAMPLES[name]

    @pytest.mark.parametrize(("name", "operation"), [
        ("operation_conversation_list.json", LIST),
        ("operation_conversation_lookup_name.json", LOOKUP),
    ])
    def test_nerve_sends_the_operation_of_the_sample(self, name, operation):
        value = sample(name)["payload"]["operation"]

        assert encode_record(operation) == value
        assert decode_record(Operation, value) == operation

    def test_the_result_sample_decodes_into_its_channels_and_passes_the_checks(self):
        envelope = decode(json.dumps(sample("operation_result_conversation_list.json")))
        result = envelope.body

        validate_operation_result(LIST, result)
        assert result.conversations == (
            ConversationReference(id="C_FIXTURE_DEPLOYS", kind="channel", display_name="deploys"),
        )
        assert encode_record(result) == sample("operation_result_conversation_list.json")["payload"][
            "operation_result"
        ]

    def test_both_operations_are_sent_again_when_their_result_is_lost(self):
        assert {"conversation_list", "conversation_lookup"} <= RETRY_SAFE_OPERATIONS

    def test_an_empty_answer_has_no_conversations_member(self):
        result = listed(LIST)

        validate_operation_result(LIST, result)
        assert result.conversations == ()
        assert "conversations" not in encode_record(result)

    @pytest.mark.parametrize(("operation", "maximum"), [(LIST, MAX_LIST_RESULTS), (LOOKUP, MAX_LOOKUP_RESULTS)])
    def test_each_kind_has_its_own_bound(self, operation, maximum):
        assert (MAX_LIST_RESULTS, MAX_LOOKUP_RESULTS) == (1000, 10)
        validate_operation_result(operation, listed(operation, *(channel(n) for n in range(maximum))))

        with pytest.raises(Rejected) as error:
            validate_operation_result(operation, listed(operation, *(channel(n) for n in range(maximum + 1))))
        assert error.value.reason == "limit_exceeded"

    @pytest.mark.parametrize("operation", [LIST, LOOKUP], ids=["list", "lookup"])
    @pytest.mark.parametrize("change", [
        {"kind": "direct"},
        {"kind": ""},
        {"display_name": ""},
        {"display_name": "   "},
        {"display_name": "deploys\x07"},
        {"display_name": "é" * 128 + "a"},
        {"id": ""},
        {"id": "C1\n"},
        {"id": "C" * 257},
    ], ids=[
        "direct", "no_kind", "no_name", "blank_name", "control_character_in_name", "long_name",
        "no_id", "control_character_in_id", "long_id",
    ])
    def test_an_entry_that_is_not_a_named_channel_is_malformed(self, operation, change):
        with pytest.raises(Rejected) as error:
            validate_operation_result(operation, listed(operation, channel(1), channel(2, **change)))
        assert error.value.reason == "malformed_frame"

    def test_a_display_name_at_the_limit_is_taken(self):
        validate_operation_result(LOOKUP, listed(LOOKUP, channel(1, display_name="é" * 128)))

    def test_a_failed_result_without_channels_is_taken(self):
        value = frame("operation_result", {
            "kind": "conversation_list", "outcome": "unavailable", "reason_code": "content_too_large",
        }, connection_id=CONNECTION_ID)

        validate_operation_result(LIST, decode(value).body)

    @pytest.mark.parametrize("outcome", ["unavailable", "unsupported", "forbidden", "rate_limited"])
    def test_a_failed_result_with_channels_is_malformed(self, outcome):
        value = frame("operation_result", {
            "kind": "conversation_lookup", "outcome": outcome, "conversations": [channel(1)],
        }, connection_id=CONNECTION_ID)

        with pytest.raises(Rejected) as error:
            validate_operation_result(LOOKUP, decode(value).body)
        assert error.value.reason == "malformed_frame"

    @pytest.mark.parametrize("operation", [LIST, LOOKUP], ids=["list", "lookup"])
    @pytest.mark.parametrize("output", [
        {"target": {"conversation": {"id": "C1"}, "message": {"id": "1.2"}}},
        {"author": {"id": "U_FIXTURE_MEMBER", "kind": "human"}},
        {"transfer": {"transfer_id": "t", "total_bytes": 4}},
    ], ids=["target", "author", "transfer"])
    def test_a_successful_list_or_lookup_with_other_output_is_malformed(self, operation, output):
        value = frame("operation_result", {
            "kind": operation.kind, "outcome": "succeeded", "conversations": [channel(1)], **output,
        }, connection_id=CONNECTION_ID)

        with pytest.raises(Rejected) as error:
            validate_operation_result(operation, decode(value).body)
        assert error.value.reason == "malformed_frame"


# The contract's example of a read of one thread, with small bounds.
HISTORY = Operation(kind="history_read", deadline_millis=30000, history_read=HistoryReadOperation(
    conversation=ConversationReference(id="C0123ABCD"), thread=ThreadReference(id="1700000000.000100"),
    maximum_events=2, maximum_bytes=4096,
))
PAGE_TRANSFER = {
    "transfer_id": "t-1", "kind": "history_page", "serialization": "history_page_json_v1", "total_bytes": 1234,
}


def thread_message(message_id: str = "1700000001.000200", **changes: Any) -> dict[str, Any]:
    """A reply in the thread that ``HISTORY`` reads."""
    values = {"conversation": "C0123ABCD", "thread": "1700000000.000100", "message_id": message_id, **changes}
    return history_event(**values)


def read_page(value: dict[str, Any] | bytes, read: HistoryReadOperation = HISTORY.history_read) -> HistoryPage:
    data = value if isinstance(value, bytes) else json.dumps(value).encode()
    return decode_history_page(data, read, uuid.UUID(CONNECTION_ID))


def page_reason(value: dict[str, Any] | bytes) -> str:
    with pytest.raises(Rejected) as error:
        read_page(value)
    return error.value.reason


def history_result(**members: Any) -> OperationResult:
    value = frame("operation_result", {"kind": "history_read", **members}, connection_id=CONNECTION_ID)
    del value["request_id"]
    value["correlation_id"] = "n-7"
    return decode(value).body


class TestHistoryPages:
    def test_a_page_decodes_into_its_events_and_its_next_cursor(self):
        root = history_event(conversation="C0123ABCD", message_id="1700000000.000100", author_kind="bot")

        page = read_page(history_page(root, thread_message(), next_cursor="next-1"))

        assert [event.message.id for event in page.events] == ["1700000000.000100", "1700000001.000200"]
        # The root of the thread carries no thread, and no event has an admission or a delivery.
        assert (page.events[0].thread, page.events[0].author.kind) == (None, "bot")
        assert not page.events[0].author.self
        assert (page.events[1].admission, page.events[1].delivery) == (None, None)
        assert (page.next_cursor, page.complete) == ("next-1", False)
        assert read_page(history_page()) == HistoryPage(version="1", complete=True)

    def test_a_read_of_a_conversation_names_no_thread_and_takes_every_message_of_it(self):
        read = dataclasses.replace(HISTORY.history_read, thread=None)

        assert encode_record(read) == {"conversation": {"id": "C0123ABCD"}, "maximum_events": 2, "maximum_bytes": 4096}
        assert len(read_page(history_page(thread_message(), history_event(conversation="C0123ABCD")), read).events) == 2

    def test_another_version_is_refused(self):
        assert page_reason({**history_page(), "version": "2"}) == "version_unsupported"

    @pytest.mark.parametrize("member", [{"admission": {"purpose": "observe"}}, {"delivery": {"inbox_id": "1000"}}])
    def test_an_event_with_an_admission_or_a_delivery_is_refused(self, member):
        assert page_reason(history_page({**thread_message(), **member})) == "malformed_frame"

    @pytest.mark.parametrize("change", [
        {"conversation": "C0OTHER"},
        {"thread": "1700000000.000999"},
        {"thread": None},
        {"connection_id": str(uuid.uuid4())},
    ], ids=["another_conversation", "another_thread", "outside_the_thread", "another_connection"])
    def test_an_event_outside_the_read_refuses_the_whole_page(self, change):
        outside = thread_message("1700000002.000300", **change)

        assert page_reason(history_page(thread_message(), outside)) == "scope_mismatch"

    @pytest.mark.parametrize("change", [
        {"complete": True, "next_cursor": "next-1"},
        {"complete": False},
        {"complete": False, "next_cursor": ""},
        {"complete": False, "next_cursor": "x" * 257},
        {"complete": None},
        {"events": None},
    ], ids=["complete_with_a_cursor", "no_cursor", "empty_cursor", "long_cursor", "no_complete", "no_events"])
    def test_a_page_has_its_events_and_a_next_cursor_exactly_while_it_is_not_complete(self, change):
        value = {**history_page(), **change}

        assert page_reason({name: member for name, member in value.items() if member is not None}) == "malformed_frame"

    def test_a_page_beyond_the_bounds_of_its_read_is_refused(self):
        too_many = history_page(*(thread_message(f"170000000{n}.000200") for n in range(1, 4)))

        assert page_reason(too_many) == "limit_exceeded"
        assert page_reason(history_page(thread_message(text="x" * 5000))) == "limit_exceeded"

    @pytest.mark.parametrize("data", [b"\xff", b"[]", b'{"version": "1", "events": [{}], "complete": true}'])
    def test_a_transfer_that_is_not_a_page_of_events_is_malformed(self, data):
        assert page_reason(data) == "malformed_frame"

    def test_an_event_is_a_message_whose_author_has_a_known_kind(self):
        reaction = {**thread_message(), "kind": "reaction_added", "reaction": {"action": "add", "name": "eyes"}}

        assert page_reason(history_page(reaction)) == "kind_unsupported"
        assert page_reason(history_page(thread_message(author_kind="robot"))) == "kind_unsupported"
        for kind in ("human", "bot", "app", "system", "unknown"):
            read_page(history_page(thread_message(author_kind=kind)))

    @pytest.mark.parametrize("kind", ["human", "app", "system", "unknown"])
    def test_only_a_bot_can_be_the_connection_user(self, kind):
        event = thread_message(author_kind=kind)
        event["author"]["self"] = True
        assert page_reason(history_page(event)) == "malformed_frame"

    def test_a_successful_read_declares_the_transfer_of_a_page(self):
        result = history_result(outcome="succeeded", transfer=PAGE_TRANSFER)

        validate_operation_result(HISTORY, result)
        assert (result.transfer.kind, result.transfer.serialization) == ("history_page", "history_page_json_v1")
        validate_operation_result(HISTORY, history_result(outcome="forbidden", reason_code="policy_denied"))
        # A read that is lost is sent again, as a file read is.
        assert {"history_read", "file_read"} <= RETRY_SAFE_OPERATIONS

    @pytest.mark.parametrize(("transfer", "expected"), [
        (None, "malformed_frame"),
        ({**PAGE_TRANSFER, "kind": "file_bytes", "serialization": "raw"}, "kind_unsupported"),
        ({**PAGE_TRANSFER, "serialization": "history_page_json_v2"}, "kind_unsupported"),
    ], ids=["no_transfer", "file_bytes", "another_serialization"])
    def test_a_successful_read_with_another_transfer_is_refused(self, transfer, expected):
        members = {"outcome": "succeeded", **({"transfer": transfer} if transfer else {})}

        with pytest.raises(Rejected) as error:
            validate_operation_result(HISTORY, history_result(**members))
        assert error.value.reason == expected


# Copies of the contract's samples of a history read. A read of one thread
# (``testdata/frames/nerve/operation_history_read.json``) and the result that
# refuses it (``testdata/frames/gateway/operation_result_history_read.json``).
# A read that succeeds (``testdata/frames/nerve/operation_history_read_page.json``),
# its result with the transfer of a page
# (``testdata/frames/gateway/operation_result_history_read_page.json``), and the
# transfer chunk that carries the page
# (``testdata/frames/gateway/transfer_history_read.json``). Each copy must match
# the SHA-256 of its sample.
HISTORY_SAMPLES = {
    "operation_history_read.json": "84edc082f5eb5b1f4cfefa054017122eb359ad3684adc9c472d45ed56cbdc5c1",
    "operation_result_history_read.json": "4da234c5b7465f2a49c5cb6955de7e308a135aac9be738129cf409bf0e7dc8f6",
    "operation_history_read_page.json": "d3ced41444512cb0213d94700640e401cda1547f0ce5c9f777f1e994c23cfff6",
    "operation_result_history_read_page.json": "36c03189ba5e7b6f3b7989210bd8d734b4b7700e48c6add15a9270db6b81bca3",
    "transfer_history_read.json": "ee533995deffecdf6bcbf6f68c992ebcb0f164967a6c6405c511e9ab61d42861",
}


def sample_read(maximum_events: int, maximum_bytes: int) -> Operation:
    """The read of the samples' thread, with the bounds of one of the two operation samples."""
    return Operation(kind="history_read", deadline_millis=30000, history_read=HistoryReadOperation(
        conversation=ConversationReference(id="C_FIXTURE_CHANNEL"), thread=ThreadReference(id="1700000000.000100"),
        maximum_events=maximum_events, maximum_bytes=maximum_bytes,
    ))


class TestHistorySamples:
    @pytest.mark.parametrize("name", sorted(HISTORY_SAMPLES))
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self, name):
        assert hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() == HISTORY_SAMPLES[name]

    @pytest.mark.parametrize(("name", "operation"), [
        ("operation_history_read.json", sample_read(50, 1048576)),
        ("operation_history_read_page.json", sample_read(2, 65536)),
    ])
    def test_nerve_sends_the_operation_of_the_sample(self, name, operation):
        value = sample(name)["payload"]["operation"]

        assert encode_record(operation) == value
        assert decode_record(Operation, value) == operation

    def test_the_result_sample_that_refuses_a_read_passes_the_checks(self):
        result = decode(sample("operation_result_history_read.json")).body

        validate_operation_result(sample_read(50, 1048576), result)
        assert (result.outcome, result.reason_code, result.transfer) == ("forbidden", "policy_denied", None)

    def test_the_page_of_the_samples_decodes_against_the_read_that_it_answers(self):
        read = sample_read(2, 65536)
        result = decode(sample("operation_result_history_read_page.json")).body
        carried = sample("transfer_history_read.json")
        chunk = decode(carried).body

        validate_operation_result(read, result)
        assert (result.transfer.kind, result.transfer.serialization) == ("history_page", "history_page_json_v1")
        # The one chunk carries the whole transfer that the result declares.
        assert (chunk.transfer_id, chunk.offset, chunk.final) == (result.transfer.transfer_id, 0, True)
        assert len(chunk.data) == chunk.total_bytes == result.transfer.total_bytes

        page = decode_history_page(chunk.data, read.history_read, uuid.UUID(carried["connection_id"]))

        assert [event.message.id for event in page.events] == ["1700000000.000100", "1700000001.000200"]
        # The root of the thread carries no thread; the reply names it.
        assert (page.events[0].thread, page.events[1].thread) == (None, ThreadReference(id="1700000000.000100"))
        assert [event.author.self for event in page.events] == [False, True]
        assert (page.next_cursor, page.complete) == ("fixture-history-cursor-2", False)



TIME =datetime(2026, 9, 16, 10, 0, 0, 250000, tzinfo=timezone.utc)
MESSAGE = MessageTarget(conversation=ConversationReference(id="C1"), message=MessageReference(id="1.2"))
MESSAGE_JSON = {"conversation": {"id": "C1"}, "message": {"id": "1.2"}}

# The payloads that Nerve sends, member for member. The gateway refuses a
# frame with an unknown member or without a required one.
SENT: list[tuple[str, Any, dict[str, Any]]] = [
    ("negotiation", Negotiation(
        preferred_version="1", supported_versions=("1",), delivery_modes=("pull",), receive_limits=RECEIVE_LIMITS,
    ), {
        "preferred_version": "1", "supported_versions": ["1"], "delivery_modes": ["pull"],
        "receive_limits": {
            "frame_bytes": 262144, "transfer_bytes": 16777216, "memory_bytes": 33554432, "in_flight_requests": 64,
        },
    }),
    ("heartbeat", Heartbeat(sequence=3, sent_at=TIME), {"sequence": 3, "sent_at": "2026-09-16T10:00:00.25Z"}),
    ("drain", Drain(reason="shutdown", initiated_at=TIME, deadline=TIME.replace(second=10)), {
        "reason": "shutdown", "initiated_at": "2026-09-16T10:00:00.25Z", "deadline": "2026-09-16T10:00:10.25Z",
    }),
    ("inbox_read", InboxRead(maximum_events=25, maximum_bytes=131072), {"maximum_events": 25, "maximum_bytes": 131072}),
    ("operation", Operation(kind="send", deadline_millis=30000, send=SendOperation(
        destination=MessageContainer(conversation=ConversationReference(id="C1"), thread=ThreadReference(id="1.1")),
        content=(
            ContentPart(kind="text", text=TextContent(format="markdown", body="Deploy now?")),
            ContentPart(kind="actions", actions=ActionsContent(elements=(
                ActionElement(kind="button", action_id="notif:n1:yes", label="Yes", value="yes", style="primary"),
            ))),
        ),
    )), {"kind": "send", "deadline_millis": 30000, "send": {
        "destination": {"conversation": {"id": "C1"}, "thread": {"id": "1.1"}},
        "content": [
            {"kind": "text", "text": {"format": "markdown", "body": "Deploy now?"}},
            {"kind": "actions", "actions": {"elements": [{
                "kind": "button", "action_id": "notif:n1:yes", "label": "Yes", "value": "yes", "style": "primary",
            }]}},
        ],
    }}),
    ("operation", Operation(kind="notify", deadline_millis=10000, notify=NotifyOperation(content=(
        ContentPart(kind="text", text=TextContent(format="markdown", body="Deploy now?")),
        ContentPart(kind="actions", actions=ActionsContent(elements=(
            ActionElement(kind="button", action_id="notif:n1:yes", label="Yes", value="yes"),
        ))),
    ))), {"kind": "notify", "deadline_millis": 10000, "notify": {"content": [
        {"kind": "text", "text": {"format": "markdown", "body": "Deploy now?"}},
        {"kind": "actions", "actions": {"elements": [
            {"kind": "button", "action_id": "notif:n1:yes", "label": "Yes", "value": "yes"},
        ]}},
    ]}}),
    ("operation", Operation(kind="edit", deadline_millis=30000, edit=EditOperation(
        target=MESSAGE, content=(ContentPart(kind="text", text=TextContent(format="markdown", body="Done")),),
    )), {"kind": "edit", "deadline_millis": 30000, "edit": {
        "target": MESSAGE_JSON, "content": [{"kind": "text", "text": {"format": "markdown", "body": "Done"}}],
    }}),
    ("operation", Operation(kind="delete", deadline_millis=30000, delete=DeleteOperation(target=MESSAGE)), {
        "kind": "delete", "deadline_millis": 30000, "delete": {"target": MESSAGE_JSON},
    }),
    ("operation", Operation(kind="reaction", deadline_millis=30000, reaction=ReactionOperation(
        target=MESSAGE, reaction=Reaction(action="add", name="custom:partyparrot"),
    )), {"kind": "reaction", "deadline_millis": 30000, "reaction": {
        "target": MESSAGE_JSON, "reaction": {"action": "add", "name": "custom:partyparrot"},
    }}),
    ("operation", Operation(kind="interaction", deadline_millis=30000, interaction=InteractionOperation(
        target=InteractionTarget(origin=MESSAGE, interaction_id="press-1"), response="update",
        content=(ContentPart(kind="reference", reference=ContentReference(
            kind="mention", mention_kind="user", id="U1",
        )),),
    )), {"kind": "interaction", "deadline_millis": 30000, "interaction": {
        "target": {"origin": MESSAGE_JSON, "interaction_id": "press-1"}, "response": "update",
        "content": [{"kind": "reference", "reference": {"kind": "mention", "mention_kind": "user", "id": "U1"}}],
    }}),
    ("operation", Operation(kind="file_read", deadline_millis=30000, file_read=FileReadOperation(
        target=AttachmentTarget(origin=MESSAGE, attachment=AttachmentReference(id="F1", name="a.txt")),
        offset_bytes=0, length_bytes=4096,
    )), {"kind": "file_read", "deadline_millis": 30000, "file_read": {
        "target": {"origin": MESSAGE_JSON, "attachment": {"id": "F1", "name": "a.txt"}},
        "offset_bytes": 0, "length_bytes": 4096,
    }}),
    ("operation", Operation(kind="file_send", deadline_millis=30000, file_send=FileSendOperation(
        destination=MessageContainer(conversation=ConversationReference(id="C1")),
        file=FileUpload(transfer_id="upload-1", name="a.txt", media_type="text/plain", total_bytes=3),
    )), {"kind": "file_send", "deadline_millis": 30000, "file_send": {
        "destination": {"conversation": {"id": "C1"}},
        "file": {"transfer_id": "upload-1", "name": "a.txt", "media_type": "text/plain", "total_bytes": 3},
    }}),
    ("operation", Operation(kind="typing", deadline_millis=30000, typing=TypingOperation(
        target=MessageContainer(conversation=ConversationReference(id="C1")),
    )), {"kind": "typing", "deadline_millis": 30000, "typing": {"target": {"conversation": {"id": "C1"}}}}),
    ("operation", Operation(
        kind="conversation_list", deadline_millis=10000, conversation_list=ConversationListOperation(),
    ), {"kind": "conversation_list", "deadline_millis": 10000, "conversation_list": {}}),
    ("operation", Operation(
        kind="conversation_lookup", deadline_millis=10000,
        conversation_lookup=ConversationLookupOperation(name="deploys"),
    ), {"kind": "conversation_lookup", "deadline_millis": 10000, "conversation_lookup": {"name": "deploys"}}),
    ("operation", Operation(kind="history_read", deadline_millis=30000, history_read=HistoryReadOperation(
        conversation=ConversationReference(id="C0123ABCD"), thread=ThreadReference(id="1700000000.000100"),
        cursor="opaque", maximum_events=50, maximum_bytes=1048576,
    )), {"kind": "history_read", "deadline_millis": 30000, "history_read": {
        "conversation": {"id": "C0123ABCD"}, "thread": {"id": "1700000000.000100"}, "cursor": "opaque",
        "maximum_events": 50, "maximum_bytes": 1048576,
    }}),
    ("transfer", TransferChunk(transfer_id="upload-1", offset=0, total_bytes=3, data=b"abc", final=True), {
        "transfer_id": "upload-1", "offset": 0, "total_bytes": 3, "data": "YWJj", "final": True,
    }),
    ("inbox_ack", InboxAck(items=(
        InboxAckItem(inbox_id="1007", outcome="accepted"),
        InboxAckItem(inbox_id="1008", outcome="rejected", reason_code="admission_rejected"),
    )), {"items": [
        {"inbox_id": "1007", "outcome": "accepted"},
        {"inbox_id": "1008", "outcome": "rejected", "reason_code": "admission_rejected"},
    ]}),
]


class TestEncoding:
    @pytest.mark.parametrize(
        ("kind", "body", "expected"), SENT,
        ids=[getattr(body, "kind", kind) for kind, body, _ in SENT],
    )
    def test_nerve_sends_exactly_the_contract_members(self, kind, body, expected):
        envelope = Envelope(version="1", kind=kind, request_id="n-1", payload=Payload(**{kind: body}))

        value = json.loads(encode_envelope(envelope))

        assert value == {"version": "1", "kind": kind, "request_id": "n-1", "payload": {kind: expected}}

    def test_nerve_frames_are_compact_and_omit_empty_members(self):
        envelope = Envelope(
            version="1", kind="inbox_ack", request_id="n-1",
            payload=Payload(inbox_ack=InboxAck(items=(InboxAckItem(inbox_id="1000", outcome="accepted"),))),
        )

        assert encode_envelope(envelope) == (
            '{"version":"1","kind":"inbox_ack","request_id":"n-1",'
            '"payload":{"inbox_ack":{"items":[{"inbox_id":"1000","outcome":"accepted"}]}}}'
        )

    def test_times_are_sent_in_utc(self):
        sent_at = datetime(2026, 9, 16, 14, 0, 0, 120000, tzinfo=timezone(timedelta(hours=2)))
        envelope = Envelope(
            version="1", kind="heartbeat", request_id="o-1",
            payload=Payload(heartbeat=Heartbeat(sequence=1, sent_at=sent_at)),
        )

        assert '"sent_at":"2026-09-16T12:00:00.12Z"' in encode_envelope(envelope)

    def test_a_frame_larger_than_the_gateway_limit_is_not_sent(self):
        items = tuple(InboxAckItem(inbox_id=str(n), outcome="accepted") for n in range(1000))
        envelope = Envelope(version="1", kind="inbox_ack", request_id="n-1", payload=Payload(inbox_ack=InboxAck(items)))

        with pytest.raises(Rejected) as error:
            encode_envelope(envelope, 16384)
        assert error.value.reason == "frame_too_large"


def record_page(**changes: Any) -> dict[str, Any]:
    return page(source_record_event(**changes))


def record_of(value: dict[str, Any]) -> dict[str, Any]:
    return value["payload"]["inbox_read_result"]["events"][0]["record"]


class TestSourceRecords:
    def test_a_record_decodes_into_its_typed_members(self):
        event = decode(record_page()).body.events[0]

        assert (event.provider, event.kind, event.admission.purpose) == ("github", "source_record", "observe")
        assert (event.conversation.id, event.conversation.kind) == ("owner/repo", "repository")
        assert event.message is None
        record = event.record
        assert (record.id, record.record_type) == ("9000000001", "github_notification")
        assert record.summary == "[owner/repo] Fix the flaky retry test (mention)"
        assert record.content.startswith("Repository: owner/repo\nType: PullRequest")
        assert record.timestamp.isoformat() == "2026-09-16T10:00:00+00:00"
        entries = {entry.key: entry for entry in record.metadata}
        assert entries["actors"] == MetadataEntry(key="actors", values=("alice", "bob"))
        assert entries["unread"] == MetadataEntry(key="unread", value="true")
        assert entries["ci_branch"] == MetadataEntry(key="ci_branch")

    def test_a_record_needs_no_message_author_or_content(self):
        value = record_page()
        event = value["payload"]["inbox_read_result"]["events"][0]
        del event["author"]
        del event["record"]["content"]
        del event["record"]["metadata"]

        record = decode(value).body.events[0].record
        assert (record.content, record.metadata) == ("", ())

    @pytest.mark.parametrize("member", ["id", "record_type", "summary"])
    def test_a_record_needs_its_id_type_and_summary(self, member):
        value = record_page()
        del record_of(value)[member]

        assert reason(value) == "malformed_frame"

    def test_a_source_record_event_needs_its_record(self):
        value = record_page()
        del value["payload"]["inbox_read_result"]["events"][0]["record"]

        assert reason(value) == "malformed_frame"

    def test_the_base_checks_still_apply(self):
        value = record_page()
        value["payload"]["inbox_read_result"]["events"][0]["conversation"] = {"kind": "repository"}

        assert reason(value) == "malformed_frame"

    def test_a_record_time_needs_a_time_zone(self):
        value = record_page()
        record_of(value)["timestamp"] = "2026-09-16T10:00:00"

        assert reason(value) == "malformed_frame"

    def test_list_metadata_of_another_type_is_malformed(self):
        value = record_page()
        record_of(value)["metadata"][6] = {"key": "actors", "values": "alice"}

        assert reason(value) == "malformed_frame"

    @pytest.mark.parametrize(("member", "size"), [
        ("id", 257), ("record_type", 257), ("summary", MAX_TEXT_BYTES + 1), ("content", MAX_TEXT_BYTES + 1),
    ])
    def test_record_members_above_nerves_limits_are_refused(self, member, size):
        value = record_page()
        record_of(value)[member] = "x" * size

        assert reason(value) == "limit_exceeded"

    def test_the_gateways_own_caps_fit_inside_nerves_limits(self):
        value = record_page()
        record_of(value)["summary"] = "é" * 256        # 512 bytes
        record_of(value)["content"] = "x" * 64 * 1024

        record = decode(value).body.events[0].record
        assert len(record.content) == 64 * 1024

    def test_a_record_member_on_another_kind_is_not_checked(self):
        value = page(direct_message())
        value["payload"]["inbox_read_result"]["events"][0]["record"] = {"id": ""}

        assert decode(value).body.events[0].kind == "message"


def github_subscription(**filters: tuple[str, ...]) -> Subscriptions:
    return Subscriptions(version="1", sources=(
        SourceSubscription(provider="github", filters=SourceFilters(**filters), pr_watch=True),
    ))


class TestSubscriptions:
    def test_nerve_sends_exactly_the_contract_members(self):
        body = github_subscription(
            allow_repos=("owner/*",), deny_repos=("owner/secret",), deny_actors=("codecov", "*-bot"),
            deny_reasons=("subscribed",), deny_ci_branches=("main", "release/*"),
        )
        envelope = Envelope(version="1", kind="subscriptions", request_id="o-2", payload=Payload(subscriptions=body))

        value = json.loads(encode_envelope(envelope))

        assert value == {"version": "1", "kind": "subscriptions", "request_id": "o-2", "payload": {
            "subscriptions": {"version": "1", "sources": [{
                "provider": "github",
                "filters": {
                    "allow_repos": ["owner/*"],
                    "deny_repos": ["owner/secret"],
                    "deny_actors": ["codecov", "*-bot"],
                    "deny_reasons": ["subscribed"],
                    "deny_ci_branches": ["main", "release/*"],
                },
                "pr_watch": True,
            }]},
        }}

    def test_no_sources_subscribes_to_nothing(self):
        envelope = Envelope(
            version="1", kind="subscriptions", request_id="o-2",
            payload=Payload(subscriptions=Subscriptions(version="1")),
        )

        assert json.loads(encode_envelope(envelope))["payload"] == {"subscriptions": {"version": "1"}}

    def test_without_filters_keeps_the_sources_and_the_pull_request_watch(self):
        wide = github_subscription(allow_repos=("owner/*",)).without_filters()

        assert wide.sources == (SourceSubscription(provider="github", filters=SourceFilters(), pr_watch=True),)
        wide.validate()

    def test_an_inbox_is_sent_as_its_sources_inbox_member_and_left_out_when_empty(self):
        def sent(source: SourceSubscription) -> dict[str, Any]:
            body = Subscriptions(version="1", sources=(source,))
            envelope = Envelope(version="1", kind="subscriptions", request_id="o-2", payload=Payload(subscriptions=body))
            return json.loads(encode_envelope(envelope))["payload"]["subscriptions"]["sources"][0]

        assert sent(SourceSubscription(provider="github", inbox="all")) == {
            "provider": "github", "filters": {}, "inbox": "all",
        }
        assert sent(SourceSubscription(provider="github")) == {"provider": "github", "filters": {}}

    @pytest.mark.parametrize("inbox", ["", "participating", "all"])
    def test_an_inbox_the_gateway_takes_is_valid(self, inbox):
        Subscriptions(version="1", sources=(SourceSubscription(provider="github", inbox=inbox),)).validate()

    def test_without_filters_keeps_the_inbox(self):
        narrow = Subscriptions(version="1", sources=(
            SourceSubscription(provider="github", filters=SourceFilters(allow_repos=("owner/*",)), inbox="all"),
        ))

        assert narrow.without_filters().sources == (SourceSubscription(provider="github", inbox="all"),)

    @pytest.mark.parametrize(("subscriptions", "expected"), [
        (Subscriptions(version="2"), "version_unsupported"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="github"),) * 17), "limit_exceeded"),
        (Subscriptions(version="1", sources=(SourceSubscription(),)), "malformed_frame"),
        (github_subscription(deny_repos=tuple(f"owner/r{n}" for n in range(257))), "limit_exceeded"),
        (github_subscription(deny_repos=("x" * 257,)), "limit_exceeded"),
        (github_subscription(allow_actors=("",)), "limit_exceeded"),
        (github_subscription(deny_reasons=("sub\tscribed",)), "limit_exceeded"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="github"),) * 2), "malformed_frame"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="GitHub"),)), "malformed_frame"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="git hub"),)), "malformed_frame"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="gitlab/self"),)), "malformed_frame"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="g" * 65),)), "limit_exceeded"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="github", inbox="mentions"),)), "malformed_frame"),
        (Subscriptions(version="1", sources=(SourceSubscription(provider="github", inbox="All"),)), "malformed_frame"),
    ])
    def test_the_gateways_bounds_are_checked_before_sending(self, subscriptions, expected):
        with pytest.raises(Rejected) as error:
            subscriptions.validate()
        assert error.value.reason == expected

    def test_a_provider_is_any_lowercase_token_within_its_limit(self):
        Subscriptions(version="1", sources=(
            SourceSubscription(provider="github"),
            SourceSubscription(provider="git_hub-2.x"),
            SourceSubscription(provider="g" * 64),
        )).validate()

    def test_the_largest_subscription_within_bounds_is_valid(self):
        github_subscription(deny_repos=tuple("é" * 128 for _ in range(256))).validate()

    def test_the_gateway_never_sends_subscriptions(self):
        assert reason(frame("subscriptions", {"version": "1"})) == "kind_unsupported"


def repo_watch(*repos: RepoWatch, **source: Any) -> Subscriptions:
    """A github_repos subscription of *repos* (one default repository without)."""
    return Subscriptions(version="1", sources=(
        SourceSubscription(provider="github_repos", repos=repos or (watched(),), **source),
    ))


def watched(name: str = "acme/widgets", **settings: Any) -> RepoWatch:
    return RepoWatch(**{"name": name, "types": ("pull_request", "issue"), "include_drafts": True, **settings})


class TestRepositoryWatch:
    def test_every_member_of_a_watched_repository_is_sent(self):
        body = repo_watch(watched(deny_authors=("noisy-*",)), watched("other-org/other-repo", updates=True))
        envelope = Envelope(version="1", kind="subscriptions", request_id="o-2", payload=Payload(subscriptions=body))

        value = json.loads(encode_envelope(envelope))

        assert value["payload"]["subscriptions"]["sources"] == [{
            "provider": "github_repos",
            "filters": {},
            "repos": [
                {"name": "acme/widgets", "types": ["pull_request", "issue"], "include_bots": False,
                 "include_drafts": True, "updates": False, "deny_authors": ["noisy-*"]},
                {"name": "other-org/other-repo", "types": ["pull_request", "issue"], "include_bots": False,
                 "include_drafts": True, "updates": True, "deny_authors": []},
            ],
        }]

    def test_a_github_subscription_sends_no_repos_member(self):
        assert dumps(github_subscription()) == (
            '{"version":"1","sources":[{"provider":"github","filters":{},"pr_watch":true}]}'
        )

    def test_a_watch_the_gateway_takes_is_valid(self):
        Subscriptions(version="1", sources=(
            SourceSubscription(provider="github", pr_watch=True, inbox="all"),
            SourceSubscription(provider="github_repos", repos=tuple(
                watched(f"acme-{n}/r_{n}.x", types=("release",), deny_authors=("x" * 256,) * 256)
                for n in range(50)
            )),
        )).validate()
        repo_watch(watched("a/b", types=("pull_request", "issue", "release", "commit"))).validate()
        repo_watch(watched(types=("commit",), branches=("main", "release/1.2", "b" * 121))).validate()
        repo_watch(watched(types=("commit",), branches=tuple(f"b{n}" for n in range(8)))).validate()
        # A branch may have the name of a tag, and refs in its name.
        repo_watch(watched(types=("commit",), branches=("v1.2.0", "refs", "refsx/main", "feature/refs/heads"))).validate()
        # The repository's name and a branch's: 194 bytes together.
        repo_watch(watched("o" * 39 + "/" + "r" * 100, types=("commit",), branches=("b" * 54,))).validate()

    def test_branches_are_sent_only_when_a_repository_names_one(self):
        """A repository without branches is sent as before the member existed."""
        assert '"branches"' not in dumps(repo_watch(watched(types=("commit",))))
        assert dumps(repo_watch(watched(types=("commit",), branches=("main", "next")))).endswith(
            '"deny_authors":[],"branches":["main","next"]}]}]}'
        )

    @pytest.mark.parametrize(("subscriptions", "expected"), [
        (Subscriptions(version="1", sources=(SourceSubscription(provider="github_repos"),)), "malformed_frame"),
        (repo_watch(*(watched(f"acme/r{n}") for n in range(51))), "limit_exceeded"),
        (repo_watch(watched("acme")), "malformed_frame"),
        (repo_watch(watched("-acme/widgets")), "malformed_frame"),
        (repo_watch(watched("acme/wid gets")), "malformed_frame"),
        (repo_watch(watched("acme/..")), "malformed_frame"),
        (repo_watch(watched("acme/.")), "malformed_frame"),
        (repo_watch(watched("a" * 40 + "/widgets")), "malformed_frame"),
        (repo_watch(watched("acme/widgets"), watched("ACME/Widgets")), "malformed_frame"),
        (repo_watch(watched(types=("pull_request", "commits"))), "kind_unsupported"),
        (repo_watch(watched(types=())), "malformed_frame"),
        (repo_watch(watched(types=("issue", "issue"))), "malformed_frame"),
        (repo_watch(watched(deny_authors=tuple(f"bot-{n}" for n in range(257)))), "limit_exceeded"),
        (repo_watch(watched(deny_authors=("x" * 257,))), "malformed_frame"),
        (repo_watch(watched(deny_authors=("",))), "malformed_frame"),
        (repo_watch(watched(deny_authors=("tab\there",))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=tuple(f"b{n}" for n in range(9)))), "limit_exceeded"),
        (repo_watch(watched(types=("commit",), branches=("main", "main"))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("",))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("-main",))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("a..b",))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("main.lock",))), "malformed_frame"),
        # A branch is named without its ref prefix, and no other ref is one.
        (repo_watch(watched(types=("commit",), branches=("refs/heads/main",))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("main", "refs/heads/main"))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("refs/tags/v1.2.0",))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("refs/pull/1/head",))), "malformed_frame"),
        (repo_watch(watched(types=("commit",), branches=("b" * 122,))), "malformed_frame"),
        (repo_watch(watched("o" * 39 + "/" + "r" * 100, types=("commit",), branches=("b" * 55,))), "malformed_frame"),
        (repo_watch(watched(branches=("my branch",))), "malformed_frame"),
        (repo_watch(filters=SourceFilters(deny_actors=("alice",))), "malformed_frame"),
        (repo_watch(pr_watch=True), "malformed_frame"),
        (repo_watch(inbox="all"), "malformed_frame"),
        (Subscriptions(version="1", sources=(
            SourceSubscription(provider="github", repos=(watched(),)),
        )), "malformed_frame"),
    ])
    def test_the_gateways_bounds_are_checked_before_sending(self, subscriptions, expected):
        with pytest.raises(Rejected) as error:
            subscriptions.validate()
        assert error.value.reason == expected

    def test_without_filters_drops_the_deny_authors_and_keeps_the_rest(self):
        narrow = repo_watch(watched(deny_authors=("noisy-*",), updates=True))

        wide = narrow.without_filters()

        assert wide.sources == (SourceSubscription(
            provider="github_repos", repos=(watched(updates=True),),
        ),)
        wide.validate()

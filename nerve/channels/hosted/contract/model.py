"""The records of version 1 of the channel contract that Nerve uses.

The gateway admits events, keeps them in the tenant and agent scope of the
stream, and checks every frame that Nerve sends. Nerve checks only what its
own code relies on: the frame kinds that it handles, the members that it
reads, the values that it branches on, and the size bounds that protect it.
A frame that fails a check closes its stream.
"""

from __future__ import annotations

import dataclasses
import re
import unicodedata
import uuid
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

from nerve.channels.hosted.contract.wire import (
    RejectionReason,
    decode_record,
    dumps,
    malformed,
    omit_empty,
    parse_json,
    reject,
    source_json,
    struct,
)
from nerve.sources.source_json import SourceJSONError, check_source_json_object, pointer_tokens

_record = dataclasses.dataclass(frozen=True)

PROTOCOL_VERSION = "1"
DELIVERY_MODE_PULL = "pull"
MAX_FRAME_BYTES = 256 * 1024
MIN_FRAME_BYTES = 16 * 1024
MAX_TRANSFER_BYTES = 16 * 1024 * 1024
MAX_TRANSFER_CHUNK_BYTES = 64 * 1024
# Limits of the gateway's checks, which Nerve's own values must respect.
MAX_IDENTIFIER_BYTES = 256
MAX_DISPLAY_NAME_BYTES = 256
MAX_TEXT_BYTES = 128 * 1024
MAX_ACTION_ELEMENTS = 10

NIL_UUID = uuid.UUID(int=0)
ZERO_TIME = datetime(1, 1, 1, tzinfo=timezone.utc)

# The frame kinds that the gateway sends and Nerve handles.
GATEWAY_FRAME_KINDS = frozenset({
    "nudge", "inbox_read_result", "inbox_ack_result", "operation_result",
    "connection_status", "capabilities", "heartbeat", "drain", "negotiation",
    "transfer", "subscriptions_result",
})
# The frame kinds whose envelope names a logical connection.
CONNECTION_SCOPED_KINDS = frozenset({"operation_result", "connection_status", "capabilities", "transfer"})
OPERATION_OUTCOMES = (
    "succeeded", "unsupported", "forbidden", "rate_limited", "unavailable", "ambiguous",
)
# The operations that list the channels of the agent, and find them by name.
CONVERSATION_LIST = "conversation_list"
CONVERSATION_LOOKUP = "conversation_lookup"
# The conversation kind of each entry of their results.
CONVERSATION_KIND_CHANNEL = "channel"
# The most entries that a list and a lookup give. Every listed channel has an
# entry in the agent's channel policy, which holds at most 1000 IDs.
MAX_LIST_RESULTS = 1000
MAX_LOOKUP_RESULTS = 10
# The operation that reads one page of the messages of a conversation, or of
# one of its threads.
HISTORY_READ = "history_read"
# The most events that one history read asks for.
MAX_HISTORY_EVENTS = 100
# The transfer that a successful history read declares: one UTF-8 JSON
# value, the page, of this version.
HISTORY_PAGE_KIND = "history_page"
HISTORY_PAGE_SERIALIZATION = "history_page_json_v1"
HISTORY_PAGE_VERSION = "1"
# The kinds of the author of a history event.
AUTHOR_KINDS = ("human", "bot", "app", "system", "unknown")
# The operations whose successful result declares a transfer.
READ_OPERATIONS = ("file_read", HISTORY_READ)
# The operation option of a connection that accepts ``also_in_conversation``
# on a send (:class:`SendOperation`).
SEND_ALSO_IN_CONVERSATION = "send_also_in_conversation"


def operation_options(kind: str, payload: Any) -> tuple[str, ...]:
    """The operation options that the *payload* of an operation of *kind* uses.

    They are its optional members that a gateway accepts only on a
    connection that lists the option. An operation goes only over a stream
    that lists each of them for its connection.
    """
    if kind == "send" and getattr(payload, "also_in_conversation", False):
        return (SEND_ALSO_IN_CONVERSATION,)
    return ()
# The operation of the platform's connection that carries what waits for a
# person on the agent (:class:`PlatformAttentionOperation`). After a lost
# answer Nerve sends the newest list, so it is not in RETRY_SAFE_OPERATIONS.
PLATFORM_ATTENTION = "platform_attention"
# Operations that the gateway may run again without a second provider effect.
RETRY_SAFE_OPERATIONS = frozenset({
    "file_read", HISTORY_READ, "typing", CONVERSATION_LIST, CONVERSATION_LOOKUP,
})
# The event kind of a hosted source's record. It carries a ``record`` member
# and no message.
EVENT_KIND_SOURCE_RECORD = "source_record"
# The subscriptions payload, and the bounds that the gateway enforces on it.
SUBSCRIPTIONS_VERSION = "1"
MAX_SUBSCRIPTION_SOURCES = 16
MAX_SUBSCRIPTION_PATTERNS = 256
MAX_SUBSCRIPTION_PATTERN_BYTES = 256
# The inboxes that a source subscription may name; empty means participating.
SUBSCRIPTION_INBOXES = ("", "participating", "all")
# The provider whose subscription names repositories to watch, and only it.
REPO_WATCH_PROVIDER = "github_repos"
# The provider of the mail that members send to the agent. Its subscription
# names only the provider, with empty filters.
EMAIL_PROVIDER = "email"
# The provider of the platform's own connection. It advertises
# ``platform_notify`` (:class:`PlatformNotifyOperation`), with which the
# platform delivers Web Push for the agent in external mode,
# :data:`PLATFORM_ATTENTION`, or both.
PLATFORM_PROVIDER = "platform"
PLATFORM_NOTIFY = "platform_notify"
# The bounds of a ``platform_notify`` payload that the gateway enforces.
MAX_PLATFORM_NOTIFICATION_ID_BYTES = 64
MAX_PLATFORM_TOKEN_BYTES = 32
MAX_PLATFORM_TITLE_BYTES = 1024
MAX_PLATFORM_BODY_BYTES = 4096
MAX_PLATFORM_AGENT_NAME_BYTES = 256
_PLATFORM_NOTIFICATION_ID = re.compile(rf"[A-Za-z0-9._:-]{{1,{MAX_PLATFORM_NOTIFICATION_ID_BYTES}}}")
# The type and the priority of a ``platform_notify``: a lowercase token.
_PLATFORM_TOKEN = re.compile(rf"[a-z][a-z0-9_]{{0,{MAX_PLATFORM_TOKEN_BYTES - 1}}}")
# The kinds of an item of a ``platform_attention``, and the bounds of the
# payload. The gateway closes the stream on a value outside them, but
# :data:`MAX_ATTENTION_BYTES` is a rule for the sender: a payload of that size
# fits the smallest frame.
ATTENTION_KINDS = ("input", "question", "approval", "review", "plan")
MAX_ATTENTION_ITEMS = 20
MAX_ATTENTION_CHAT_ID_BYTES = 128
MAX_ATTENTION_TITLE_BYTES = 240
MAX_ATTENTION_COUNT = 999
MAX_ATTENTION_GENERATION = 2**53 - 1
MAX_ATTENTION_BYTES = 12 * 1024
# The year of an RFC 3339 time has four digits, and the zero time is no time.
MIN_ATTENTION_YEAR = 1000
# The provider that says the agent accepts one record of each comment, review
# and description of a GitHub thread (:data:`THREAD_ITEM_RECORD_TYPE`). Its
# subscription names only the provider, with empty filters, as for email.
THREAD_ITEMS_PROVIDER = "github_thread_items"
# The provider that says the runtime reads the gateway's answer to its
# subscriptions (:class:`SubscriptionsResult`). Its subscription names only the
# provider, with empty filters, as for github_thread_items, and a gateway that
# does not know it ignores the entry.
SUBSCRIPTIONS_RESULT_PROVIDER = "subscriptions_result"
# The provider that says the runtime tells a message of a person who is not a
# member of the agent (an invoke event with the nil principal) from a member's
# message. A gateway that admits such messages gives them only to a runtime
# whose subscriptions have the entry. It names only its provider, with empty
# filters, and a gateway that knows the subscriptions but not this entry
# ignores it.
NON_MEMBER_MESSAGES_PROVIDER = "non_member_messages"
# What ends the provider of a no-wake entry. The entry of ``<source>_no_wake``
# says that the records of the source ``<source>`` need not wake the agent:
# nothing here starts for one, so the gateway keeps them until the agent runs.
# It names only its provider, with empty filters, as for github_thread_items,
# and a gateway that does not know it ignores the entry and wakes the agent
# for the records as before. Such a provider is closed and has no records.
NO_WAKE_SUFFIX = "_no_wake"
# The bounds of that answer: an open status or reason token, and a detail.
MAX_SUBSCRIPTION_DETAIL_BYTES = 512
_RESULT_TOKEN = re.compile(r"[a-z][a-z0-9_]{0,31}")
# The record type of such an item. It arrives from the ``github`` provider.
THREAD_ITEM_RECORD_TYPE = "github_thread_item"
# The closed values of a thread item's metadata, by key.
THREAD_ITEM_VALUES: dict[str, tuple[str, ...]] = {
    "subject_type": ("Issue", "PullRequest"),
    "author_kind": ("human", "bot"),
    "item_kind": ("body", "comment", "review", "review_comment"),
    "author_relation": (
        "self", "member", "team", "collaborator", "app", "agent", "listed", "outside",
    ),
    "mentions_agent": ("true", "false"),
    "review_state": ("APPROVED", "CHANGES_REQUESTED", "COMMENTED", "DISMISSED", "PENDING"),
}
# The metadata keys that every thread item carries with a value. A review
# also carries ``review_state``; ``title`` is optional.
THREAD_ITEM_KEYS = (
    "repo_name", "repo_url", "subject_type", "subject_url", "number", "state", "author",
    "author_kind", "item_kind", "item_id", "item_url", "author_relation", "mentions_agent",
)
# Such a subscription names 1 to this many repositories, each once.
MAX_REPO_WATCHES = 50
# What a watched repository may report.
REPO_WATCH_TYPES = ("pull_request", "issue", "release", "commit")
# The type that reports the new commits of a repository's branches: only a
# repository with it names branches, and a gateway that does not know the
# type refuses the whole subscription.
REPO_WATCH_COMMIT = "commit"
# A repository as GitHub names it: owner/name.
_REPO_NAME = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})/[A-Za-z0-9_.-]{1,100}")
# A watched repository names at most this many branches, each a name of this
# shape, and its own name and a branch's have at most this many bytes
# together: the event ID of a commit record names both.
MAX_REPO_WATCH_BRANCHES = 8
MAX_REPO_WATCH_BRANCH_KEY_BYTES = 194
_REPO_BRANCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]{0,120}")
# A provider name is a lowercase token of at most this many bytes.
MAX_PROVIDER_BYTES = 64
_PROVIDER_CHARACTERS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_-.")
# The provider of GitHub notifications and pull request activity.
GITHUB_PROVIDER = "github"
# The providers with a closed vocabulary: their records carry metadata from a
# closed set of keys, and their subscriptions have members of their own.
# Every other provider is a generic source: its records carry a schema and
# data that the provider defines, and its subscriptions carry settings,
# record schemas, and rules (see SourceSubscription).
CLOSED_PROVIDERS = frozenset({
    GITHUB_PROVIDER, REPO_WATCH_PROVIDER, EMAIL_PROVIDER, THREAD_ITEMS_PROVIDER, PLATFORM_PROVIDER,
    SUBSCRIPTIONS_RESULT_PROVIDER, NON_MEMBER_MESSAGES_PROVIDER,
})
# The closed providers that produce no record: github_thread_items,
# subscriptions_result and non_member_messages name no source of their own
# (thread items arrive from github), and platform is the platform's connection, which has no events.
# The provider of a no-wake entry (:func:`no_wake_of`) produces none either.
RECORDLESS_PROVIDERS = frozenset({
    THREAD_ITEMS_PROVIDER, PLATFORM_PROVIDER, SUBSCRIPTIONS_RESULT_PROVIDER, NON_MEMBER_MESSAGES_PROVIDER,
})
# The providers whose subscription carries nothing but its provider, with the
# provider of every no-wake entry.
_BARE_PROVIDERS = (
    EMAIL_PROVIDER, THREAD_ITEMS_PROVIDER, SUBSCRIPTIONS_RESULT_PROVIDER, NON_MEMBER_MESSAGES_PROVIDER,
)
# The conversation kind of a tracked item, such as an issue.
CONVERSATION_KIND_ITEM = "item"
# Bounds of generic sources. The data of a record and the settings of a
# subscription count the UTF-8 bytes of their canonical form.
MAX_SOURCE_DATA_BYTES = 32 * 1024
MAX_SOURCE_SETTINGS_BYTES = 8 * 1024
MAX_RECORD_TYPE_BYTES = 64
MAX_RECORD_SCHEMA_MAJOR_DIGITS = 6
MAX_SUBSCRIPTION_SCHEMAS = 16
MAX_SOURCE_RULES = 16
MAX_SOURCE_RULE_PATTERNS = 64
# The bounds of the text of a generic source record.
MAX_RECORD_SUMMARY_BYTES = 512
MAX_RECORD_CONTENT_BYTES = 64 * 1024
# The name of a generic record type after its provider and "_".
_RECORD_TYPE_NAME = re.compile(r"[a-z0-9_]+")
# The major version of a record schema: decimal, without a leading zero.
_MAJOR_VERSION = re.compile(rf"[1-9][0-9]{{0,{MAX_RECORD_SCHEMA_MAJOR_DIGITS - 1}}}")
# How Nerve answers the turns of a connection's events (ConnectionBehaviour).
ANSWER_POST = "post"
ANSWER_TOOL = "tool"
ANSWER_MODES = (ANSWER_POST, ANSWER_TOOL)
# Which session the turns of a conversation go to (ConnectionBehaviour).
SESSION_ROTATE = "rotate"
SESSION_KEEP = "keep"
SESSION_MODES = (SESSION_ROTATE, SESSION_KEEP)
# The name of a reply tool: 1 to this many characters of a-z, 0-9 and _.
MAX_REPLY_TOOL_BYTES = 128
_REPLY_TOOL = re.compile(rf"[a-z0-9_]{{1,{MAX_REPLY_TOOL_BYTES}}}")


def byte_length(value: str) -> int:
    """UTF-8 length of *value*; a string with a lone surrogate counts as too long."""
    try:
        return len(value.encode("utf-8"))
    except UnicodeEncodeError:
        return MAX_FRAME_BYTES + 1


def valid_platform_token(value: str) -> bool:
    """Whether the gateway takes *value* as the type or the priority of a
    ``platform_notify``: a lowercase letter, then lowercase letters, digits
    and ``_``, at most :data:`MAX_PLATFORM_TOKEN_BYTES` in total."""
    return _PLATFORM_TOKEN.fullmatch(value) is not None


def _one_of(name: str, value: str, allowed: tuple[str, ...]) -> None:
    if value not in allowed:
        reject(RejectionReason.KIND_UNSUPPORTED, f"unknown {name} {value!r}")


def valid_identifier(value: str, maximum: int = MAX_IDENTIFIER_BYTES) -> bool:
    """Whether the gateway takes *value* as an ID or a label.

    That is 1 to *maximum* UTF-8 bytes, not only white space, and no control
    characters.
    """
    return (
        bool(value.strip())
        and byte_length(value) <= maximum
        and not any(unicodedata.category(character) == "Cc" for character in value)
    )


def valid_pattern(pattern: str) -> bool:
    """Whether the gateway takes *pattern* in a subscription filter.

    It must be non-empty, within the pattern byte limit, and free of control
    characters.
    """
    return (
        bool(pattern)
        and byte_length(pattern) <= MAX_SUBSCRIPTION_PATTERN_BYTES
        and not any(unicodedata.category(character) == "Cc" for character in pattern)
    )


def valid_repo_name(name: str) -> bool:
    """Whether the gateway takes *name* as a watched repository.

    An ``owner/repo`` name as GitHub writes them, whose repository part is
    not ``.`` or ``..``.
    """
    return _REPO_NAME.fullmatch(name) is not None and name.split("/", 1)[1] not in (".", "..")


def valid_repo_branch(repo: str, branch: str) -> bool:
    """Whether the gateway takes *branch* as a watched branch of *repo*.

    A letter or a digit, then up to 120 letters, digits, ``_``, ``.``, ``/``
    and ``-``, without ``..``, not starting with ``refs/`` (a branch is named
    without its ref prefix) and not ending in ``.lock``, and no longer with
    the repository's name than :data:`MAX_REPO_WATCH_BRANCH_KEY_BYTES`.
    """
    return (
        _REPO_BRANCH.fullmatch(branch) is not None
        and ".." not in branch
        and not branch.startswith("refs/")
        and not branch.endswith(".lock")
        and byte_length(repo) + byte_length(branch) <= MAX_REPO_WATCH_BRANCH_KEY_BYTES
    )


def valid_provider(provider: str) -> bool:
    """Whether the gateway takes *provider* as a provider name.

    It must be a non-empty token of lowercase ASCII letters, digits, ``_``,
    ``-`` and ``.``, within the provider byte limit.
    """
    return (
        bool(provider)
        and all(character in _PROVIDER_CHARACTERS for character in provider)
        and len(provider) <= MAX_PROVIDER_BYTES
    )


def no_wake_entry(provider: str) -> str:
    """The provider of the subscriptions entry that says that the records of
    the source *provider* need not wake the agent (:data:`NO_WAKE_SUFFIX`)."""
    return provider + NO_WAKE_SUFFIX


def no_wake_of(provider: str) -> str | None:
    """The source whose records the no-wake entry of *provider* speaks of, or
    ``None`` when *provider* is not the provider of such an entry."""
    source = provider.removesuffix(NO_WAKE_SUFFIX)
    return source if source and source != provider else None


def generic_provider(provider: str) -> bool:
    """Whether *provider* is a generic source: not in :data:`CLOSED_PROVIDERS`,
    and not the provider of a no-wake entry, which is closed too."""
    return provider not in CLOSED_PROVIDERS and no_wake_of(provider) is None


def valid_record_type(provider: str, record_type: str) -> bool:
    """Whether a generic *provider* can produce *record_type*.

    That is the provider, ``_``, and a name of lowercase ASCII letters,
    digits and ``_``, at most :data:`MAX_RECORD_TYPE_BYTES` in total, such as
    ``linear_issue_event``.
    """
    prefix = f"{provider}_"
    return (
        record_type.startswith(prefix)
        and byte_length(record_type) <= MAX_RECORD_TYPE_BYTES
        and _RECORD_TYPE_NAME.fullmatch(record_type[len(prefix):]) is not None
    )


def schema_record_type(provider: str, schema: str) -> str:
    """The record type that a record schema of a generic *provider* names.

    A schema is the provider, ``.``, the record type's name, ``/``, and its
    major version (up to :data:`MAX_RECORD_SCHEMA_MAJOR_DIGITS` digits,
    without a leading zero): ``linear.issue_event/1`` names the record type
    ``linear_issue_event``. Anything else is malformed.
    """
    prefix = f"{provider}."
    name, slash, major = schema[len(prefix):].partition("/")
    record_type = f"{provider}_{name}"
    if not (
        schema.startswith(prefix) and slash and generic_provider(provider)
        and valid_record_type(provider, record_type) and _MAJOR_VERSION.fullmatch(major)
    ):
        malformed(f"record schema is not a schema of provider {provider!r}")
    return record_type


def _validate_source_json(name: str, value: dict[str, Any], maximum_bytes: int) -> None:
    """Check a source JSON object (the data of a record, the settings of a subscription)."""
    try:
        check_source_json_object(value, maximum_bytes)
    except SourceJSONError as error:
        reason = RejectionReason.LIMIT_EXCEEDED if error.limit else RejectionReason.MALFORMED_FRAME
        reject(reason, f"{name} {error}")


# ---------------------------------------------------------------------- #
#  References and content                                                 #
# ---------------------------------------------------------------------- #


@_record
class ConversationReference:
    id: str = ""
    kind: str = omit_empty()
    display_name: str = omit_empty()


@_record
class ThreadReference:
    id: str = ""


@_record
class TopicReference:
    id: str = ""


@_record
class MessageReference:
    id: str = ""


@_record
class MessageContainer:
    """The conversation, and optional thread and topic, that holds messages."""

    conversation: ConversationReference = struct(ConversationReference)
    thread: ThreadReference | None = omit_empty(None)
    topic: TopicReference | None = omit_empty(None)


@_record
class MessageTarget:
    """One provider message in its conversation."""

    conversation: ConversationReference = struct(ConversationReference)
    thread: ThreadReference | None = omit_empty(None)
    topic: TopicReference | None = omit_empty(None)
    message: MessageReference = struct(MessageReference)


@_record
class LinkedPrincipal:
    """The tenant person that the gateway linked to a provider author.

    ``display_name`` is untrusted presentation text, never an identity key.
    """

    id: uuid.UUID = NIL_UUID
    display_name: str = omit_empty()


@_record
class AuthorReference:
    """Provider authorship. It grants no authority.

    ``linked_principal`` is the tenant person that the agent's access snapshot
    linked to the author when the gateway stored the event. It is attribution
    only: nothing authorizes with it, and no turn runs as it. An older gateway
    leaves it out. Read it through :attr:`linked_person`.
    """

    id: str = ""
    kind: str = ""
    display_name: str = omit_empty()
    linked_principal: LinkedPrincipal | None = omit_empty(None)
    self: bool = omit_empty(False)

    @property
    def linked_person(self) -> LinkedPrincipal | None:
        """The linked person, or ``None`` when it is absent or not valid.

        A nil ID, or a display name that the gateway's check of a display name
        refuses, gives ``None``. These values do not close the stream, because
        the member is only attribution.
        """
        person = self.linked_principal
        if person is None or person.id == NIL_UUID:
            return None
        if person.display_name and not valid_identifier(person.display_name, MAX_DISPLAY_NAME_BYTES):
            return None
        return person


@_record
class AttachmentReference:
    """Retrievable content, without credentials or a download URL."""

    id: str = ""
    name: str = omit_empty()
    media_type: str = omit_empty()
    size_bytes: int = omit_empty(0)


@_record
class AttachmentTarget:
    origin: MessageTarget = struct(MessageTarget)
    attachment: AttachmentReference = struct(AttachmentReference)


@_record
class TextContent:
    format: str = ""
    body: str = ""


@_record
class ContentReference:
    """A mention, a link that a person wrote, or unsupported provider content.

    ``self`` marks a user mention of the agent that receives the event. It is
    omitted when false, and only received content carries it.
    """

    kind: str = ""
    mention_kind: str = omit_empty()
    id: str = omit_empty()
    url: str = omit_empty()
    label: str = omit_empty()
    self: bool = omit_empty(False)


@_record
class ActionElement:
    """A button or a select."""

    kind: str = ""
    action_id: str = ""
    label: str = ""
    value: str = omit_empty()
    style: str = omit_empty()


@_record
class ActionsContent:
    elements: tuple[ActionElement, ...] = ()


@_record
class ContentPart:
    """One part of a message. ``kind`` names the member that is set."""

    kind: str = ""
    text: TextContent | None = omit_empty(None)
    reference: ContentReference | None = omit_empty(None)
    actions: ActionsContent | None = omit_empty(None)


@_record
class Reaction:
    action: str = ""
    name: str = ""


# ---------------------------------------------------------------------- #
#  Events                                                                 #
# ---------------------------------------------------------------------- #


@_record
class InteractionReference:
    """Input from an interactive element, without a callback URL."""

    id: str = ""
    kind: str = ""
    action_id: str = ""
    selections: tuple[str, ...] = omit_empty(())


@_record
class InvokeAdmission:
    resolved_principal_id: uuid.UUID = NIL_UUID


@_record
class EventAdmission:
    """Why the gateway admitted an event: ``invoke`` or ``observe``."""

    purpose: str = ""
    invoke: InvokeAdmission | None = omit_empty(None)


@_record
class EventDelivery:
    """The inbox row that carries an event.

    ``undelivered_thread_messages`` is on a message that invokes the agent in
    a thread. It counts the messages of that thread that the gateway got and
    did not deliver as an invocation since the last such message: messages
    of bots and apps, and of people whose messages do not invoke the agent.
    The agent's own messages are not counted. It is for the agent's
    attention and not an exact number. A gateway that does not count leaves
    it out.
    """

    inbox_id: str = ""
    undelivered_thread_messages: int = omit_empty(0)


@_record
class MetadataEntry:
    """One metadata member of a source record: a string, or a list of strings."""

    key: str = ""
    value: str = omit_empty()
    values: tuple[str, ...] = omit_empty(())


@_record
class SourceRecordPayload:
    """One record of a hosted source, normalized the way the local source builds it.

    ``id`` is the source's own key for the record. A changed record keeps its
    ID, and Nerve stores it in place of the earlier copy.

    A record of a provider in :data:`CLOSED_PROVIDERS` carries ``metadata``
    from the closed vocabulary of its record type, and no ``schema`` or
    ``data``. A record of a generic source carries ``schema`` and ``data``
    and no metadata: ``data`` is a JSON object that the provider defines and
    that the schema describes. Nerve keeps every member of it, also the ones
    that it does not know.
    """

    id: str = ""
    record_type: str = ""
    schema: str = omit_empty()
    summary: str = ""
    content: str = omit_empty()
    timestamp: datetime = ZERO_TIME
    metadata: tuple[MetadataEntry, ...] = omit_empty(())
    data: dict[str, Any] | None = source_json()

    def validate(self, provider: str) -> None:
        """Check the record of a source of *provider*, as the gateway does.

        A provider of :data:`RECORDLESS_PROVIDERS` has no record at all. A
        generic record is checked in the gateway's order (see
        :meth:`_validate_generic`).
        """
        if generic_provider(provider):
            self._validate_generic(provider)
            return
        if provider in RECORDLESS_PROVIDERS or no_wake_of(provider) is not None:
            reject(RejectionReason.KIND_UNSUPPORTED, f"provider {provider!r} produces no source record")
        if not self.id or not self.record_type or not self.summary:
            malformed("source record has no ID, record type, or summary")
        if max(byte_length(self.id), byte_length(self.record_type)) > MAX_IDENTIFIER_BYTES:
            reject(RejectionReason.LIMIT_EXCEEDED, "source record ID or type exceeds the identifier limit")
        if max(byte_length(self.summary), byte_length(self.content)) > MAX_TEXT_BYTES:
            reject(RejectionReason.LIMIT_EXCEEDED, "source record text exceeds the text limit")
        if self.schema or self.data is not None:
            malformed(f"a {provider} source record carries a schema or data")

    def _validate_generic(self, provider: str) -> None:
        """Check a generic record: its ID, its record type, the schema that
        names it, its summary and content, no metadata, and its data."""
        if not valid_identifier(self.id):
            malformed("source record ID is missing, too long, or has a control character")
        if not valid_record_type(provider, self.record_type):
            reject(RejectionReason.KIND_UNSUPPORTED, f"record type is not valid for provider {provider!r}")
        if schema_record_type(provider, self.schema) != self.record_type:
            malformed("source record schema names another record type")
        if not valid_identifier(self.summary, MAX_RECORD_SUMMARY_BYTES):
            malformed("source record summary is missing, too long, or has a control character")
        if byte_length(self.content) > MAX_RECORD_CONTENT_BYTES:
            reject(RejectionReason.LIMIT_EXCEEDED, "source record content exceeds its byte limit")
        if self.metadata:
            malformed("a generic source record carries metadata")
        if self.data is None:
            malformed("a generic source record has no data")
        _validate_source_json("source record data", self.data, MAX_SOURCE_DATA_BYTES)


def validate_thread_item(record: SourceRecordPayload) -> None:
    """Check the metadata of a :data:`THREAD_ITEM_RECORD_TYPE` record.

    Every key of :data:`THREAD_ITEM_KEYS` holds one non-blank value, each
    key of :data:`THREAD_ITEM_VALUES` that is present holds one of its
    values, and ``number`` is a positive number. ``review_state`` is present
    on a review and only there; ``title`` may be absent. No value holds a
    control character or a line or paragraph separator: the message puts
    the values on fixed lines, and a line break in a title, which anyone who
    can open an issue writes, would add a false line. Other keys are not
    checked otherwise.
    """
    metadata: dict[str, str] = {}
    for entry in record.metadata:
        if entry.key in metadata or entry.values:
            malformed(f"thread item metadata {entry.key!r} is repeated or a list")
        if any(unicodedata.category(c) in ("Cc", "Zl", "Zp") for c in entry.value):
            malformed(f"thread item metadata {entry.key!r} holds a control character or a line break")
        metadata[entry.key] = entry.value
    missing = [key for key in THREAD_ITEM_KEYS if not metadata.get(key, "").strip()]
    if missing:
        malformed(f"thread item has no {', '.join(missing)}")
    for key, allowed in THREAD_ITEM_VALUES.items():
        if key in metadata:
            _one_of(f"thread item {key}", metadata[key], allowed)
    if re.fullmatch(r"[1-9][0-9]*", metadata["number"]) is None:
        malformed("thread item number is not a positive number")
    if ("review_state" in metadata) != (metadata["item_kind"] == "review"):
        malformed("thread item has a review state without being a review, or a review without one")


@_record
class Event:
    """One normalized provider event.

    ``event_id`` is the logical event and the duplicate key. ``reply_to`` is
    the message that this message replies to. It can be a message of another
    conversation: a reply under a copy of a notification names the message
    that the ``notify`` result named. An older gateway leaves it out.
    """

    event_id: str = ""
    connection_id: uuid.UUID = NIL_UUID
    provider: str = ""
    kind: str = ""
    conversation: ConversationReference = struct(ConversationReference)
    thread: ThreadReference | None = omit_empty(None)
    topic: TopicReference | None = omit_empty(None)
    message: MessageReference | None = omit_empty(None)
    reply_to: MessageReference | None = omit_empty(None)
    author: AuthorReference | None = omit_empty(None)
    admission: EventAdmission | None = omit_empty(None)
    delivery: EventDelivery | None = omit_empty(None)
    occurred_at: datetime = ZERO_TIME
    content: tuple[ContentPart, ...] = omit_empty(())
    attachments: tuple[AttachmentReference, ...] = omit_empty(())
    reaction: Reaction | None = omit_empty(None)
    interaction: InteractionReference | None = omit_empty(None)
    record: SourceRecordPayload | None = omit_empty(None)

    def validate(self) -> None:
        """Check the members that intake, the hosted channel, and the hosted sources read."""
        self._validate_scope()
        if self.delivery is None or not self.delivery.inbox_id:
            malformed("inbox event has no inbox ID")
        if self.admission is None:
            malformed("inbox event has no admission")
        _one_of("admission purpose", self.admission.purpose, ("invoke", "observe"))
        if self.admission.purpose == "invoke" and self.admission.invoke is None:
            malformed("invoke admission has no invoke member")
        self._validate_kind_members()

    def validate_history(self, read: HistoryReadOperation, connection_id: uuid.UUID) -> None:
        """Check an event of the page that answers *read* on *connection_id*.

        It is a message with the members of an inbox message, except its
        admission and its delivery: the gateway did not admit it for a turn
        or an observation, and no inbox row carries it. It belongs to the
        connection, the conversation, and the thread of the read. In a
        thread read, a message without a thread is the root of the thread.
        """
        self._validate_scope()
        if self.kind != "message":
            reject(RejectionReason.KIND_UNSUPPORTED, f"history event is a {self.kind!r} event, not a message")
        self._validate_kind_members()
        if self.admission is not None or self.delivery is not None:
            malformed("history event carries an admission or a delivery")
        _one_of("author kind", self.author.kind, AUTHOR_KINDS)
        if self.author.self and self.author.kind != "bot":
            malformed("only a bot author can be self")
        if self.connection_id != connection_id or self.conversation.id != read.conversation.id:
            reject(RejectionReason.SCOPE_MISMATCH, "history event is of another connection or conversation")
        if read.thread is not None and read.thread.id != (
            self.thread.id if self.thread is not None else self.message.id
        ):
            reject(RejectionReason.SCOPE_MISMATCH, "history event is of another thread")

    def _validate_scope(self) -> None:
        """The members that name every event: its ID, connection, and conversation."""
        if not self.event_id or self.connection_id == NIL_UUID or not self.conversation.id:
            malformed("event has no event ID, connection, or conversation")

    def _validate_kind_members(self) -> None:
        """The members that the event's kind needs, in the inbox and in a history page."""
        if self.kind in ("message", "reaction_added") and (self.message is None or self.author is None):
            malformed(f"{self.kind} event has no message or author")
        if self.kind == "reaction_added" and self.reaction is None:
            malformed("reaction event has no reaction")
        if self.kind == "interaction" and (self.message is None or self.interaction is None):
            malformed("interaction event has no message or interaction")
        if self.kind == EVENT_KIND_SOURCE_RECORD:
            if self.record is None:
                malformed("source record event has no record")
            self.record.validate(self.provider)


# ---------------------------------------------------------------------- #
#  Inbox                                                                  #
# ---------------------------------------------------------------------- #


@_record
class Nudge:
    """The inbox may have new rows. It carries no content and can be lost."""

    purpose: str = omit_empty()


@_record
class InboxRead:
    maximum_events: int = 0
    maximum_bytes: int = 0


@_record
class InboxReadResult:
    """One page of inbox rows in inbox order. An empty page has no events."""

    outcome: str = ""
    events: tuple[Event, ...] = omit_empty(())
    reason_code: str = omit_empty()

    def validate(self) -> None:
        _one_of("inbox outcome", self.outcome, ("succeeded", "unavailable"))
        for event in self.events:
            event.validate()


def validate_inbox_read_result(read: InboxRead, result: InboxReadResult, frame_bytes: int) -> None:
    """Check that a page fits the read it answers.

    ``frame_bytes`` is the wire length of the frame. A page of one event may
    exceed the read's byte limit, because the gateway cannot split an event.
    """
    if len(result.events) > read.maximum_events:
        reject(RejectionReason.LIMIT_EXCEEDED, "inbox page exceeds the read event limit")
    if len(result.events) > 1 and frame_bytes > read.maximum_bytes:
        reject(RejectionReason.LIMIT_EXCEEDED, "inbox page of several events exceeds the read byte limit")


@_record
class InboxAckItem:
    inbox_id: str = ""
    outcome: str = ""
    reason_code: str = omit_empty()


@_record
class InboxAck:
    items: tuple[InboxAckItem, ...] = ()


@_record
class InboxAckResult:
    outcome: str = ""
    reason_code: str = omit_empty()

    def validate(self) -> None:
        _one_of("inbox outcome", self.outcome, ("succeeded", "unavailable"))


# ---------------------------------------------------------------------- #
#  Stream management                                                      #
# ---------------------------------------------------------------------- #


@_record
class StreamLimits:
    """What one peer accepts from the other for the whole stream epoch."""

    frame_bytes: int = 0
    transfer_bytes: int = 0
    memory_bytes: int = 0
    in_flight_requests: int = 0


@_record
class ConnectionStatus:
    state: str = ""
    reason_code: str = omit_empty()


@_record
class ConnectionLimits:
    """The gateway's bounds for one provider connection."""

    in_flight_operations: int = 0
    operation_deadline_millis: int = 0
    text_characters: int = 0
    edit_interval_millis: int = 0
    file_bytes: int = 0


@_record
class ConnectionBehaviour:
    """How Nerve answers the turns of a connection's events, and keeps their sessions.

    ``answer`` is ``post``: Nerve posts the turn's answer in the
    conversation. Or it is ``tool``: Nerve posts nothing for the turn, the
    answer stays in the session, and the agent answers only with a tool.
    ``reply_tool`` is the name of that tool, which Nerve shows to the agent.
    Only ``tool`` can have it, and it is optional. ``session`` is
    ``rotate``: a conversation gets a new session after the sticky period.
    Or it is ``keep``: a conversation keeps its last session, however long
    it was idle. An empty member, as from an older gateway, has its default:
    ``post``, no tool, and ``rotate``.
    """

    answer: str = omit_empty()
    reply_tool: str = omit_empty()
    session: str = omit_empty()

    @property
    def posts_answer(self) -> bool:
        """Whether Nerve posts the turn's answer in the conversation."""
        return self.answer != ANSWER_TOOL

    @property
    def keeps_session(self) -> bool:
        """Whether a conversation keeps its last session past the sticky period."""
        return self.session == SESSION_KEEP

    def validate(self) -> None:
        """Check the modes and the reply tool, as the gateway does."""
        if self.answer:
            _one_of("answer mode", self.answer, ANSWER_MODES)
        if self.session:
            _one_of("session mode", self.session, SESSION_MODES)
        if self.reply_tool:
            if self.answer != ANSWER_TOOL:
                malformed("a reply tool is permitted only with the tool answer mode")
            if _REPLY_TOOL.fullmatch(self.reply_tool) is None:
                malformed(f"reply tool is not 1 to {MAX_REPLY_TOOL_BYTES} characters of a-z, 0-9 and _")


@_record
class Capabilities:
    """A connection's operations, limits, provider, and behaviour.

    ``provider`` is the provider of the connection, such as ``slack``. An
    older gateway leaves it out, and the connection then serves every hosted
    chat channel. ``behaviour`` has its defaults when it is absent. A
    connection without operations, such as one that only delivers events,
    still sends usable limits.

    ``operation_options`` are the optional members of operations that the
    connection accepts, such as :data:`SEND_ALSO_IN_CONVERSATION`. The
    gateway closes the stream on a member that it does not know, so Nerve
    sends such a member only on a connection that lists its option. An older
    gateway lists none.
    """

    operations: tuple[str, ...] = omit_empty(())
    operation_options: tuple[str, ...] = omit_empty(())
    limits: ConnectionLimits = struct(ConnectionLimits)
    provider: str = omit_empty()
    behaviour: ConnectionBehaviour = struct(ConnectionBehaviour)

    def validate(self) -> None:
        # Nerve paces, splits, and times out operations by these limits.
        limits = self.limits
        if min(limits.in_flight_operations, limits.operation_deadline_millis, limits.text_characters) < 1:
            reject(RejectionReason.LIMIT_EXCEEDED, "capabilities have no usable operation or text limit")
        # Nerve chooses the connections of a channel by this name.
        if self.provider and not valid_provider(self.provider):
            malformed("capabilities provider is not a lowercase token")
        self.behaviour.validate()

    def serves(self, provider: str) -> bool:
        """Whether the connection serves the hosted chat channel of *provider*.

        A connection that names no provider serves every hosted chat channel.
        """
        return self.provider in ("", provider)


@_record
class Heartbeat:
    """Stream liveness only. It has no activity or parking meaning."""

    sequence: int = 0
    sent_at: datetime = ZERO_TIME


@_record
class Drain:
    reason: str = ""
    initiated_at: datetime = ZERO_TIME
    deadline: datetime = ZERO_TIME


@_record
class Negotiation:
    """Versions, delivery modes, and receive limits of one peer."""

    preferred_version: str = ""
    supported_versions: tuple[str, ...] = ()
    delivery_modes: tuple[str, ...] = ()
    receive_limits: StreamLimits = struct(StreamLimits)

    def validate(self) -> None:
        if PROTOCOL_VERSION not in self.supported_versions:
            reject(RejectionReason.VERSION_UNSUPPORTED, "negotiation does not offer version 1")
        if DELIVERY_MODE_PULL not in self.delivery_modes:
            reject(RejectionReason.VERSION_UNSUPPORTED, "negotiation does not offer pull delivery")
        # Nerve sizes its frames and requests by these limits.
        limits = self.receive_limits
        if limits.frame_bytes < MIN_FRAME_BYTES or limits.in_flight_requests < 1:
            reject(RejectionReason.LIMIT_EXCEEDED, "negotiation has no usable frame or request limit")


@_record
class TransferChunk:
    """One segment of the transfer of a read or of a file upload."""

    transfer_id: str = ""
    offset: int = 0
    total_bytes: int = 0
    data: bytes = b""
    final: bool = False

    def validate(self) -> None:
        end = self.offset + len(self.data)
        if self.offset < 0 or end > self.total_bytes:
            reject(RejectionReason.LIMIT_EXCEEDED, "transfer chunk is outside its transfer")
        if self.final != (end == self.total_bytes):
            malformed("transfer final marker does not match its byte range")


# ---------------------------------------------------------------------- #
#  Operations                                                             #
# ---------------------------------------------------------------------- #


@_record
class SendOperation:
    """Content for a conversation, or for a thread in it.

    With ``also_in_conversation``, a message for a thread is shown in the
    conversation as well, outside the thread. It needs a thread in the
    destination and a connection whose capabilities list
    :data:`SEND_ALSO_IN_CONVERSATION`.
    """

    destination: MessageContainer = struct(MessageContainer)
    content: tuple[ContentPart, ...] = ()
    also_in_conversation: bool = omit_empty(False)


@_record
class NotifyOperation:
    """Content for the agent's notification conversation.

    The control plane sets that conversation, and the gateway chooses it.
    Nerve names no conversation.
    """

    content: tuple[ContentPart, ...] = ()


@_record
class EditOperation:
    target: MessageTarget = struct(MessageTarget)
    content: tuple[ContentPart, ...] = ()


@_record
class DeleteOperation:
    target: MessageTarget = struct(MessageTarget)


@_record
class ReactionOperation:
    target: MessageTarget = struct(MessageTarget)
    reaction: Reaction = struct(Reaction)


@_record
class InteractionTarget:
    origin: MessageTarget = struct(MessageTarget)
    interaction_id: str = ""


@_record
class InteractionOperation:
    target: InteractionTarget = struct(InteractionTarget)
    response: str = ""
    visibility: str = omit_empty()
    content: tuple[ContentPart, ...] = omit_empty(())


@_record
class FileReadOperation:
    target: AttachmentTarget = struct(AttachmentTarget)
    offset_bytes: int = 0
    length_bytes: int = 0


@_record
class FileUpload:
    transfer_id: str = ""
    name: str = ""
    media_type: str = ""
    total_bytes: int = 0


@_record
class FileSendOperation:
    destination: MessageContainer = struct(MessageContainer)
    file: FileUpload = struct(FileUpload)
    content: tuple[ContentPart, ...] = omit_empty(())


@_record
class TypingOperation:
    target: MessageContainer = struct(MessageContainer)
    status: str = omit_empty()


@_record
class PlatformNotifyOperation:
    """One notification that the platform delivers to the members' browsers.

    The gateway finds the browsers of the members that want the
    notification, builds the push that a browser shows, and sends it. It
    applies the display limits itself. ``type`` and ``priority`` are open
    tokens: the gateway accepts a value that it does not know, and counts it
    as not important. ``title`` can be empty and is always sent; the gateway
    then shows the agent name alone. ``None`` is a missing or null title,
    which the gateway refuses. ``silent`` is left out when false.
    """

    notification_id: str = ""
    type: str = ""
    title: str | None = None
    body: str = omit_empty()
    priority: str = ""
    silent: bool = omit_empty(False)
    agent_name: str = omit_empty()

    def validate(self) -> None:
        """Check the bounds of each member, as the gateway does."""
        if _PLATFORM_NOTIFICATION_ID.fullmatch(self.notification_id) is None:
            malformed("platform notification ID is not 1 to 64 characters of A-Z a-z 0-9 . _ : -")
        for name, token in (("type", self.type), ("priority", self.priority)):
            if not valid_platform_token(token):
                malformed(f"platform notification {name} is not a lowercase token")
        if self.title is None:
            malformed("platform notification has no title")
        for name, value, maximum in (
            ("title", self.title, MAX_PLATFORM_TITLE_BYTES),
            ("body", self.body, MAX_PLATFORM_BODY_BYTES),
            ("agent name", self.agent_name, MAX_PLATFORM_AGENT_NAME_BYTES),
        ):
            if byte_length(value) > maximum:
                reject(RejectionReason.LIMIT_EXCEEDED, f"platform notification {name} is too long")


@_record
class PlatformAttentionItem:
    """One chat that waits for a person, for one reason.

    ``title`` is ``None`` for a chat without a title that may be sent.
    ``since`` is the time of the oldest of the ``count``. ``expires_at`` is
    when the last of them stops waiting without an answer, and ``None`` when
    one never does. Both members are left out when they are ``None``.
    """

    chat_id: str = ""
    title: str | None = omit_empty(None)
    kind: str = ""
    count: int = 0
    since: datetime = ZERO_TIME
    expires_at: datetime | None = omit_empty(None)


@_record
class PlatformAttentionOperation:
    """Everything that waits for a person on the agent, never a change of it.

    The platform keeps the list with the highest ``generation``. ``more``
    says that more waits than ``items`` holds. Both are always sent, and
    ``items`` is empty when nothing waits.
    """

    generation: int = 0
    reported_at: datetime = ZERO_TIME
    more: bool = False
    items: tuple[PlatformAttentionItem, ...] = ()

    def validate(self) -> None:
        """Check each member, as the gateway does. No error text has a value."""
        if not 1 <= self.generation <= MAX_ATTENTION_GENERATION:
            reject(RejectionReason.LIMIT_EXCEEDED, "platform attention generation is out of range")
        if len(self.items) > MAX_ATTENTION_ITEMS:
            reject(RejectionReason.LIMIT_EXCEEDED, "platform attention has too many items")
        if len({(item.chat_id, item.kind) for item in self.items}) != len(self.items):
            malformed("platform attention repeats a chat and kind")
        times = [self.reported_at]
        for item in self.items:
            if not valid_identifier(item.chat_id, MAX_ATTENTION_CHAT_ID_BYTES):
                malformed("platform attention chat ID is missing, too long, or not valid")
            if item.title is not None and not valid_identifier(item.title, MAX_ATTENTION_TITLE_BYTES):
                malformed("platform attention title is empty, too long, or not valid")
            if item.kind not in ATTENTION_KINDS:
                reject(RejectionReason.KIND_UNSUPPORTED, "platform attention kind is unknown")
            if not 1 <= item.count <= MAX_ATTENTION_COUNT:
                reject(RejectionReason.LIMIT_EXCEEDED, "platform attention count is out of range")
            times += [item.since] if item.expires_at is None else [item.since, item.expires_at]
        if any(time.tzinfo is None or time.year < MIN_ATTENTION_YEAR for time in times):
            malformed("platform attention has a time that is not valid")


@_record
class ConversationListOperation:
    """A list of the channels that the agent can name.

    It has no members. The gateway lists the channels where the bot is a
    member and the agent's channel policy has an entry, without archived
    channels and without channels shared with another organization.
    """


@_record
class ConversationLookupOperation:
    """The listed channels whose display name is ``name``, ignoring case.

    Nerve sends the name without ``#``. Lookups by ID or by direct author
    are members that Nerve does not send.
    """

    name: str = ""


@_record
class HistoryReadOperation:
    """A read of one page of the messages of a conversation.

    With ``thread``, the page holds the messages of that thread; without
    it, the messages of the conversation. ``cursor`` is the ``next_cursor``
    of the page before, and it is opaque. The page holds at most
    ``maximum_events`` messages (1 to :data:`MAX_HISTORY_EVENTS`) in at most
    ``maximum_bytes`` (1 to :data:`MAX_TRANSFER_BYTES`). The gateway decides
    what the agent may read.
    """

    conversation: ConversationReference = struct(ConversationReference)
    thread: ThreadReference | None = omit_empty(None)
    cursor: str = omit_empty()
    maximum_events: int = 0
    maximum_bytes: int = 0


@_record
class Operation:
    """A bounded provider action; ``kind`` names the payload member."""

    kind: str = ""
    deadline_millis: int = 0
    send: SendOperation | None = omit_empty(None)
    notify: NotifyOperation | None = omit_empty(None)
    edit: EditOperation | None = omit_empty(None)
    delete: DeleteOperation | None = omit_empty(None)
    reaction: ReactionOperation | None = omit_empty(None)
    interaction: InteractionOperation | None = omit_empty(None)
    file_read: FileReadOperation | None = omit_empty(None)
    file_send: FileSendOperation | None = omit_empty(None)
    typing: TypingOperation | None = omit_empty(None)
    platform_notify: PlatformNotifyOperation | None = omit_empty(None)
    platform_attention: PlatformAttentionOperation | None = omit_empty(None)
    conversation_list: ConversationListOperation | None = omit_empty(None)
    conversation_lookup: ConversationLookupOperation | None = omit_empty(None)
    history_read: HistoryReadOperation | None = omit_empty(None)


@_record
class TransferResult:
    """The transfer that the result of a successful read declares.

    ``kind`` and ``serialization`` say what the bytes are. Nerve reads them
    for a history read, whose transfer is one page (:class:`HistoryPage`).
    """

    transfer_id: str = ""
    kind: str = omit_empty()
    serialization: str = omit_empty()
    total_bytes: int = 0


@_record
class AttentionResult:
    """What the platform did with a list, and the generation that it keeps.

    ``stored`` and ``current`` mean that it keeps this list. ``stale`` means
    that it keeps another one, of the same or of a higher generation.
    """

    outcome: str = ""
    generation: int = 0

    def answers(self, generation: int) -> bool:
        """Whether this can be the answer to the list with *generation*."""
        if self.outcome == "stale":
            return generation <= self.generation <= MAX_ATTENTION_GENERATION
        return self.outcome in ("stored", "current") and self.generation == generation


@_record
class OperationResult:
    """The outcome of an operation and its output.

    ``conversations`` are the channels of a successful list or lookup, in
    the order of their display names, then their IDs. An empty answer
    leaves the member out. Nerve reads ``author`` only to refuse it on a
    list or a lookup, as the gateway's checks do.
    """

    kind: str = ""
    outcome: str = ""
    target: MessageTarget | None = omit_empty(None)
    transfer: TransferResult | None = omit_empty(None)
    conversations: tuple[ConversationReference, ...] = omit_empty(())
    author: AuthorReference | None = omit_empty(None)
    attention: AttentionResult | None = omit_empty(None)
    retry_after_millis: int = omit_empty(0)
    reason_code: str = omit_empty()

    def validate(self) -> None:
        _one_of("operation outcome", self.outcome, OPERATION_OUTCOMES)


def validate_operation_result(operation: Operation, result: OperationResult) -> None:
    """Check that a result answers its operation with the output that Nerve reads."""
    if result.kind != operation.kind:
        reject(RejectionReason.SCOPE_MISMATCH, "result kind does not match its operation")
    if result.transfer is not None and (result.outcome != "succeeded" or operation.kind not in READ_OPERATIONS):
        malformed("only a successful read carries a transfer")
    if result.conversations and result.outcome != "succeeded":
        malformed("only a successful operation carries conversations")
    if (result.attention is not None) != (
        operation.kind == PLATFORM_ATTENTION and result.outcome == "succeeded"
    ):
        malformed("only a platform attention that succeeded carries an attention result, and it always does")
    if result.outcome != "succeeded":
        return
    if operation.kind == "send" and result.target is None:
        malformed("successful send has no message target")
    if operation.kind == "notify":
        _validate_notify_target(result.target)
    if operation.kind in (PLATFORM_NOTIFY, PLATFORM_ATTENTION) and result.target is not None:
        malformed("successful platform operation carries a message target")
    if operation.kind in READ_OPERATIONS and result.transfer is None:
        malformed("successful read has no transfer")
    if operation.kind == HISTORY_READ and (
        result.transfer.kind != HISTORY_PAGE_KIND or result.transfer.serialization != HISTORY_PAGE_SERIALIZATION
    ):
        reject(RejectionReason.KIND_UNSUPPORTED, "the transfer of a history read is not a history page that Nerve reads")
    if operation.kind in (CONVERSATION_LIST, CONVERSATION_LOOKUP):
        if result.target is not None or result.author is not None:
            malformed("a successful list or lookup carries a message target or an author")
        _validate_channels(
            result.conversations,
            MAX_LIST_RESULTS if operation.kind == CONVERSATION_LIST else MAX_LOOKUP_RESULTS,
        )


def _validate_channels(conversations: tuple[ConversationReference, ...], maximum: int) -> None:
    """Check the channels of a successful list or lookup, as the gateway sends them.

    There are at most *maximum*. Each is a channel with an ID and a display
    name that the gateway's checks take. Nerve shows them to the agent, and
    a later operation names the ID.
    """
    if len(conversations) > maximum:
        reject(RejectionReason.LIMIT_EXCEEDED, "listed conversations exceed the bound of the operation")
    for conversation in conversations:
        if conversation.kind != CONVERSATION_KIND_CHANNEL:
            malformed("a listed conversation is not a channel")
        if not (
            valid_identifier(conversation.id)
            and valid_identifier(conversation.display_name, MAX_DISPLAY_NAME_BYTES)
        ):
            malformed("a listed channel has an ID or a display name that is missing, too long, or not valid")


def _validate_notify_target(target: MessageTarget | None) -> None:
    """Check the new message that a successful notify names, as the gateway does.

    The gateway chooses the conversation, so Nerve stores the conversation
    and the message from this target. The conversation carries only its ID,
    and every ID is valid. The message is outside threads and topics; a
    thread is permitted only when the message roots it.
    """
    if target is None:
        malformed("successful notify has no message target")
    conversation = target.conversation
    if conversation.kind or conversation.display_name:
        malformed("notify target conversation carries descriptive members")
    references = (conversation, target.message, target.thread, target.topic)
    if not all(valid_identifier(reference.id) for reference in references if reference is not None):
        malformed("notify target has an ID that is missing, too long, or not valid")
    if target.topic is not None or (target.thread is not None and target.thread.id != target.message.id):
        reject(RejectionReason.SCOPE_MISMATCH, "notify target is in a thread or topic")


@_record
class HistoryPage:
    """One page of a history read: the bytes of its transfer, decoded.

    The events are in the provider's order. A thread comes oldest first,
    with its root first. A conversation comes as the provider lists it, which
    for Slack is newest first. ``next_cursor`` asks for the next page of the
    same read, and a page has it exactly while it is not ``complete``.
    """

    version: str = ""
    events: tuple[Event, ...] = ()
    next_cursor: str = omit_empty()
    complete: bool = False


def decode_history_page(data: bytes, read: HistoryReadOperation, connection_id: uuid.UUID) -> HistoryPage:
    """Decode and check the page that *read* transferred on *connection_id*.

    *data* is one UTF-8 JSON value of at most the read's ``maximum_bytes``.
    The page has version :data:`HISTORY_PAGE_VERSION`, an ``events`` member,
    which can be empty, with at most the read's ``maximum_events``, and a
    ``complete`` member. It has a next cursor exactly while it is not
    complete, and Nerve can send that cursor in the next read. Every event
    passes :meth:`Event.validate_history`, so one event outside the read
    refuses the whole page. A page that fails a check raises
    :class:`Rejected`; its stream stays open, because the frames of the
    transfer passed their own checks.
    """
    if len(data) > read.maximum_bytes:
        reject(RejectionReason.LIMIT_EXCEEDED, "history page exceeds the read byte limit")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        malformed("history page is not UTF-8 text")
    raw = parse_json(text)
    if not isinstance(raw, dict):
        malformed("history page is not a JSON object")
    # Checked before the events: a page of another version can hold other events.
    if raw.get("version") != HISTORY_PAGE_VERSION:
        reject(RejectionReason.VERSION_UNSUPPORTED, f"unknown history page version {raw.get('version')!r}")
    if not (isinstance(raw.get("events"), list) and isinstance(raw.get("complete"), bool)):
        malformed("history page has no events or no complete member")
    page: HistoryPage = decode_record(HistoryPage, raw, "page")
    if len(page.events) > read.maximum_events:
        reject(RejectionReason.LIMIT_EXCEEDED, "history page exceeds the read event limit")
    if page.complete == bool(page.next_cursor):
        malformed("history page has a next cursor when it is complete, or none when it is not")
    if page.next_cursor and not valid_identifier(page.next_cursor):
        malformed("history page has a next cursor that a read cannot send")
    for event in page.events:
        event.validate_history(read, connection_id)
    return page


# ---------------------------------------------------------------------- #
#  Source subscriptions                                                   #
# ---------------------------------------------------------------------- #


@_record
class SourceFilters:
    """The guardrail patterns of one source.

    They match the way Nerve's inbox filter matches: deny wins, a non-empty
    allow list must match, globs ignore case, and a list-valued field matches
    when any of its elements does. A pull request activity record is matched
    against the repository lists only.
    """

    allow_repos: tuple[str, ...] = omit_empty(())
    deny_repos: tuple[str, ...] = omit_empty(())
    allow_actors: tuple[str, ...] = omit_empty(())
    deny_actors: tuple[str, ...] = omit_empty(())
    allow_reasons: tuple[str, ...] = omit_empty(())
    deny_reasons: tuple[str, ...] = omit_empty(())
    deny_ci_branches: tuple[str, ...] = omit_empty(())

    def pattern_lists(self) -> dict[str, tuple[str, ...]]:
        """Every pattern list, by member name."""
        return {field.name: getattr(self, field.name) for field in dataclasses.fields(self)}


@_record
class RepoWatch:
    """One repository that the ``github_repos`` source follows.

    ``types`` names what is reported (:data:`REPO_WATCH_TYPES`). A pull
    request or an issue that a GitHub App or a ``[bot]`` account opened is
    reported only with ``include_bots``; a release is reported whoever
    published it. An item whose author's login matches a ``deny_authors``
    glob never is. Without ``include_drafts`` a draft pull
    request is reported when it becomes ready for review, and with
    ``updates`` a reported pull request is reported again when its head
    commit, its draft state or its state changes. Every one of these members
    is sent.

    ``branches`` are the branches whose new commits a repository with the
    ``commit`` type reports; without them it reports its default branch.
    Each is the name of a branch, without its ref prefix. It is sent only
    when it names a branch, so the frame of a repository without one is the
    same as before the member existed.
    """

    name: str = ""
    types: tuple[str, ...] = ()
    include_bots: bool = False
    include_drafts: bool = False
    updates: bool = False
    deny_authors: tuple[str, ...] = ()
    branches: tuple[str, ...] = omit_empty(())


@_record
class SourceRule:
    """Keeps or drops the records of a generic source by a value of their data.

    ``path`` is a JSON Pointer into the data, such as ``/actor/kind``. A rule
    has exactly one non-empty list of glob patterns, ``allow`` or ``deny``,
    which match as the filter patterns do. A deny rule drops a record when
    one of the values at its path matches; an allow rule drops a record when
    none does, also when the record has no value there. The gateway applies
    the rules before it stores a record, and Nerve's inbox guardrail applies
    them again (:class:`nerve.sources.filters.DataRule`, which also defines
    the values at a path).
    """

    path: str = ""
    allow: tuple[str, ...] = omit_empty(())
    deny: tuple[str, ...] = omit_empty(())

    def validate(self) -> None:
        """Check the rule as the gateway does.

        The path is a bounded JSON Pointer (see
        :func:`nerve.sources.source_json.pointer_tokens`), and the rule has
        one list of 1 to :data:`MAX_SOURCE_RULE_PATTERNS` patterns, each
        empty or one that a filter list takes.
        """
        if pointer_tokens(self.path) is None:
            malformed("subscription rule path is not a bounded JSON Pointer")
        if bool(self.allow) == bool(self.deny):
            malformed("a subscription rule needs exactly one of allow and deny")
        patterns = self.deny or self.allow
        if len(patterns) > MAX_SOURCE_RULE_PATTERNS:
            reject(RejectionReason.LIMIT_EXCEEDED, "a subscription rule has too many patterns")
        # An empty pattern is valid: it matches only an empty value.
        if not all(not pattern or valid_pattern(pattern) for pattern in patterns):
            malformed("a subscription rule pattern is too long, or has a control character")


@_record
class SourceSubscription:
    """What the agent takes from one provider's hosted source.

    ``pr_watch`` asks for a record whenever one of the agent's own open pull
    requests changes. ``inbox`` says which notification threads the gateway
    lists: ``all`` for the account's whole inbox, ``participating`` or empty
    for the threads it takes part in. Nerve sends it only as ``all``, so the
    frame of an agent that keeps the default is unchanged.

    ``repos`` are the repositories that the ``github_repos`` provider
    watches. Only that provider carries them, and it carries no filters,
    ``pr_watch`` or ``inbox``. Nerve sends it only while the repository watch
    is switched on, so every other frame is unchanged.

    The ``email``, ``github_thread_items``, ``subscriptions_result`` and
    ``non_member_messages`` subscriptions carry only their provider and empty
    filters.

    A subscription of a generic source names its record ``schemas``: the
    versions of the data that Nerve reads, at least one. For each record
    type, the gateway sends the highest major version that ``schemas`` names
    and that it produces. It then carries ``settings``, a JSON object that
    the provider defines (absent settings are the provider's defaults), and
    ``rules`` on the data of its records (see :class:`SourceRule`), and none
    of the members above other than empty filters. A subscription of a
    provider outside :data:`CLOSED_PROVIDERS` without schemas is not generic,
    and carries no settings or rules either.
    """

    provider: str = ""
    filters: SourceFilters = struct(SourceFilters)
    pr_watch: bool = omit_empty(False)
    inbox: str = omit_empty("")
    repos: tuple[RepoWatch, ...] = omit_empty(())
    settings: dict[str, Any] | None = source_json()
    schemas: tuple[str, ...] = omit_empty(())
    rules: tuple[SourceRule, ...] = omit_empty(())


@_record
class Subscriptions:
    """The agent's hosted source subscriptions, sent one way to the gateway.

    The gateway keeps the newest one it received for the agent, also while
    no stream is open. No sources means that the agent subscribes to nothing.
    """

    version: str = ""
    sources: tuple[SourceSubscription, ...] = omit_empty(())

    def validate(self) -> None:
        """Check what the gateway checks, before Nerve sends it.

        The version, the number of sources, each provider name and that no
        provider appears twice, each inbox, the bounds of every filter list,
        the watched repositories (see :func:`_validate_repo_entries`), which
        ``github``, ``email``, ``github_thread_items``,
        ``subscriptions_result``, ``non_member_messages`` and a no-wake entry
        do not name and ``github_repos`` must name, that an ``email``, a
        ``github_thread_items``, a ``subscriptions_result`` or a
        ``non_member_messages`` subscription and a no-wake entry (:func:`no_wake_of`) carry nothing but their
        provider, and the members of a generic source (see
        :func:`_validate_generic_members`).
        """
        if self.version != SUBSCRIPTIONS_VERSION:
            reject(RejectionReason.VERSION_UNSUPPORTED, f"unknown subscriptions version {self.version!r}")
        if len(self.sources) > MAX_SUBSCRIPTION_SOURCES:
            reject(RejectionReason.LIMIT_EXCEEDED, "subscriptions name too many sources")
        providers: set[str] = set()
        for source in self.sources:
            if not source.provider:
                malformed("source subscription has no provider")
            if byte_length(source.provider) > MAX_PROVIDER_BYTES:
                reject(RejectionReason.LIMIT_EXCEEDED, "source subscription provider exceeds its byte limit")
            if not valid_provider(source.provider):
                malformed("source subscription provider is not a lowercase token")
            if source.inbox not in SUBSCRIPTION_INBOXES:
                malformed("source subscription inbox is not 'participating' or 'all'")
            for patterns in source.filters.pattern_lists().values():
                _validate_patterns(patterns, "source filter")
            _validate_repo_entries(source.repos)
            if not _validate_generic_members(source):
                bare = source.provider in _BARE_PROVIDERS or no_wake_of(source.provider) is not None
                if source.provider == REPO_WATCH_PROVIDER:
                    _validate_repo_watch(source)
                elif source.repos and (bare or source.provider == GITHUB_PROVIDER):
                    malformed(f"a {source.provider} subscription names repositories")
                if bare and (
                    any(source.filters.pattern_lists().values()) or source.pr_watch or source.inbox
                ):
                    malformed(f"the {source.provider} subscription carries filters, pr_watch or an inbox")
            if source.provider in providers:
                malformed("subscriptions repeat a provider")
            providers.add(source.provider)

    def without_filters(self) -> Subscriptions:
        """The same sources with no filter patterns.

        The gateway then keeps every record of those sources, and Nerve's own
        inbox filter is the only one that drops records. A watched
        repository's ``deny_authors`` are filter patterns too. The rules of a
        generic source stay: it is never sent wider (see
        :meth:`without_providers`).
        """
        return dataclasses.replace(self, sources=tuple(
            dataclasses.replace(
                source,
                filters=SourceFilters(),
                repos=tuple(dataclasses.replace(repo, deny_authors=()) for repo in source.repos),
            )
            for source in self.sources
        ))

    def asking_for_result(self) -> Subscriptions:
        """The same subscriptions, followed by the ``subscriptions_result`` entry.

        The entry asks the gateway for its answer
        (:class:`SubscriptionsResult`), which holds an entry for each generic
        subscription. The subscriptions come back as they are when they hold
        no generic subscription, when they hold the entry already, and when
        they have no place for one more source.
        """
        generic = any(generic_provider(source.provider) and source.schemas for source in self.sources)
        if (
            not generic
            or len(self.sources) >= MAX_SUBSCRIPTION_SOURCES
            or any(source.provider == SUBSCRIPTIONS_RESULT_PROVIDER for source in self.sources)
        ):
            return self
        return dataclasses.replace(
            self, sources=self.sources + (SourceSubscription(provider=SUBSCRIPTIONS_RESULT_PROVIDER),),
        )

    def without_wake(self, provider: str) -> Subscriptions:
        """The same subscriptions, followed by the no-wake entry of *provider*.

        The entry tells the gateway that the records of the source
        *provider* need not wake the agent. The subscriptions come back as
        they are when they do not subscribe to *provider*, when they hold the
        entry already, when they have no place for one more source, and when
        the entry's name would be longer than a provider's.
        """
        entry = no_wake_entry(provider)
        providers = {source.provider for source in self.sources}
        if (
            provider not in providers
            or no_wake_of(provider) is not None
            or entry in providers
            or len(self.sources) >= MAX_SUBSCRIPTION_SOURCES
            or byte_length(entry) > MAX_PROVIDER_BYTES
        ):
            return self
        return dataclasses.replace(self, sources=self.sources + (SourceSubscription(provider=entry),))

    def ruled_providers(self) -> tuple[str, ...]:
        """The providers whose subscriptions carry rules, in frame order.

        Such a subscription is never sent without its rules: the gateway
        would then store the records that the rules drop.
        """
        return tuple(source.provider for source in self.sources if source.rules)

    def without_providers(self, providers: Iterable[str]) -> Subscriptions:
        """The same subscriptions without the sources of *providers*.

        The gateway stores nothing for a provider that the frame leaves out.
        """
        left_out = set(providers)
        return dataclasses.replace(
            self, sources=tuple(source for source in self.sources if source.provider not in left_out),
        )


def _validate_generic_members(source: SourceSubscription) -> bool:
    """Check ``settings``, ``schemas`` and ``rules`` as the gateway does,
    and say whether the subscription is generic.

    Their counts are bounded (:data:`MAX_SUBSCRIPTION_SCHEMAS`,
    :data:`MAX_SOURCE_RULES`). A subscription is generic when its provider
    is outside :data:`CLOSED_PROVIDERS` and it names at least one schema.
    Then it has no filter pattern, ``pr_watch``, ``inbox`` or ``repos``; its
    settings are a source JSON object within
    :data:`MAX_SOURCE_SETTINGS_BYTES`; its schemas are distinct schemas of its
    provider (see :func:`schema_record_type`); and its rules are valid. Any
    other subscription names none of the three. A member with its zero value
    counts as absent, except the settings, which count whenever they are
    present.
    """
    if len(source.schemas) > MAX_SUBSCRIPTION_SCHEMAS:
        reject(RejectionReason.LIMIT_EXCEEDED, "a subscription names too many record schemas")
    if len(source.rules) > MAX_SOURCE_RULES:
        reject(RejectionReason.LIMIT_EXCEEDED, "a subscription has too many rules")
    if not (generic_provider(source.provider) and source.schemas):
        if source.settings is not None or source.schemas or source.rules:
            malformed(
                "a subscription of a closed provider, or without record schemas, names "
                "settings, record schemas, or rules"
            )
        return False
    if any(source.filters.pattern_lists().values()) or source.pr_watch or source.inbox or source.repos:
        malformed("a generic subscription names filters, a pull request watch, an inbox, or repositories")
    if source.settings is not None:
        _validate_source_json("subscription settings", source.settings, MAX_SOURCE_SETTINGS_BYTES)
    seen: set[str] = set()
    for schema in source.schemas:
        schema_record_type(source.provider, schema)
        if schema in seen:
            malformed("subscription schemas repeat a schema")
        seen.add(schema)
    for rule in source.rules:
        rule.validate()
    return True


def _validate_patterns(patterns: tuple[str, ...], what: str) -> None:
    """The bounds of one pattern list: its length and each pattern."""
    if len(patterns) > MAX_SUBSCRIPTION_PATTERNS:
        reject(RejectionReason.LIMIT_EXCEEDED, f"{what} has too many patterns")
    if not all(valid_pattern(pattern) for pattern in patterns):
        reject(
            RejectionReason.LIMIT_EXCEEDED,
            f"{what} pattern is empty, too long, or has a control character",
        )


def _validate_repo_entries(repos: tuple[RepoWatch, ...]) -> None:
    """Check the watched repositories of any subscription, as the gateway does.

    At most :data:`MAX_REPO_WATCHES`, each an ``owner/repo`` name
    (:func:`valid_repo_name`) and each once, ignoring case; every one
    reports one or more of :data:`REPO_WATCH_TYPES`, each once, and has at
    most :data:`MAX_SUBSCRIPTION_PATTERNS` ``deny_authors`` that a filter
    list would take, and at most :data:`MAX_REPO_WATCH_BRANCHES` branches,
    each once and each one that :func:`valid_repo_branch` takes. Which
    providers may name repositories at all is checked by the caller.
    """
    if len(repos) > MAX_REPO_WATCHES:
        reject(RejectionReason.LIMIT_EXCEEDED, "a subscription names too many repositories")
    names: set[str] = set()
    for repo in repos:
        if not valid_repo_name(repo.name):
            malformed("a watched repository is not an owner/repo name")
        if repo.name.lower() in names:
            malformed("a subscription repeats a repository")
        names.add(repo.name.lower())
        for kind in repo.types:
            if kind not in REPO_WATCH_TYPES:
                reject(RejectionReason.KIND_UNSUPPORTED, f"a watched repository reports {kind!r}")
        if not repo.types or len(set(repo.types)) < len(repo.types):
            malformed("a watched repository reports no type, or one twice")
        if len(repo.deny_authors) > MAX_SUBSCRIPTION_PATTERNS:
            reject(RejectionReason.LIMIT_EXCEEDED, "a watched repository has too many deny_authors")
        if not all(valid_pattern(pattern) for pattern in repo.deny_authors):
            malformed(
                "a watched repository's deny_authors pattern is empty, too long, or has a "
                "control character"
            )
        if len(repo.branches) > MAX_REPO_WATCH_BRANCHES:
            reject(RejectionReason.LIMIT_EXCEEDED, "a watched repository names too many branches")
        if len(set(repo.branches)) < len(repo.branches) or not all(
            valid_repo_branch(repo.name, branch) for branch in repo.branches
        ):
            malformed("a watched repository names a branch twice, or one the gateway does not take")


def _validate_repo_watch(source: SourceSubscription) -> None:
    """Check what only a ``github_repos`` subscription must hold.

    It names at least one repository, and no filters, ``pr_watch`` or
    ``inbox``.
    """
    if any(source.filters.pattern_lists().values()) or source.pr_watch or source.inbox:
        malformed(f"a {REPO_WATCH_PROVIDER} subscription carries filters, pr_watch or an inbox")
    if not source.repos:
        malformed(f"a {REPO_WATCH_PROVIDER} subscription names no repository")


@_record
class SubscriptionStatus:
    """What the gateway decided for one generic subscription of a frame.

    ``status`` is ``subscribed`` (the gateway serves the provider and took
    the subscription), ``refused`` (it serves the provider and the
    subscription subscribes to nothing; ``reason`` is ``settings`` or
    ``schemas``) or ``unserved`` (it serves no generic source of that name).
    ``status`` and ``reason`` are open tokens: Nerve shows a value that it
    does not know as it is, and counts the source as not subscribed.
    ``detail`` is a sentence for the agent that names a member and the rule
    that it breaks.
    """

    provider: str = ""
    status: str = ""
    reason: str = omit_empty()
    detail: str = omit_empty()


@_record
class SubscriptionsResult:
    """The gateway's answer to a ``subscriptions`` frame that asked for it.

    It holds one entry for each generic subscription of the answered frame,
    in the frame's order.
    """

    version: str = ""
    sources: tuple[SubscriptionStatus, ...] = omit_empty(())

    def validate(self) -> None:
        """Check the version, the number of entries, each provider once, the
        status and reason tokens, and the detail's bounds."""
        if self.version != SUBSCRIPTIONS_VERSION:
            reject(RejectionReason.VERSION_UNSUPPORTED, f"unknown subscriptions result version {self.version!r}")
        if len(self.sources) > MAX_SUBSCRIPTION_SOURCES:
            reject(RejectionReason.LIMIT_EXCEEDED, "subscriptions result names too many sources")
        providers: set[str] = set()
        for source in self.sources:
            if not valid_provider(source.provider):
                malformed("subscriptions result provider is not a lowercase token")
            if source.provider in providers:
                malformed("subscriptions result repeats a provider")
            providers.add(source.provider)
            if _RESULT_TOKEN.fullmatch(source.status) is None:
                malformed("subscriptions result status is not a lowercase token")
            if source.reason and _RESULT_TOKEN.fullmatch(source.reason) is None:
                malformed("subscriptions result reason is not a lowercase token")
            if byte_length(source.detail) > MAX_SUBSCRIPTION_DETAIL_BYTES:
                reject(RejectionReason.LIMIT_EXCEEDED, "subscriptions result detail exceeds its byte limit")
            if any(unicodedata.category(character) == "Cc" for character in source.detail):
                malformed("subscriptions result detail has a control character")


# ---------------------------------------------------------------------- #
#  Envelope                                                               #
# ---------------------------------------------------------------------- #


@_record
class Payload:
    """The frame body: the member named like the frame kind."""

    nudge: Nudge | None = omit_empty(None)
    inbox_read: InboxRead | None = omit_empty(None)
    inbox_read_result: InboxReadResult | None = omit_empty(None)
    inbox_ack: InboxAck | None = omit_empty(None)
    inbox_ack_result: InboxAckResult | None = omit_empty(None)
    operation: Operation | None = omit_empty(None)
    operation_result: OperationResult | None = omit_empty(None)
    connection_status: ConnectionStatus | None = omit_empty(None)
    capabilities: Capabilities | None = omit_empty(None)
    heartbeat: Heartbeat | None = omit_empty(None)
    drain: Drain | None = omit_empty(None)
    negotiation: Negotiation | None = omit_empty(None)
    transfer: TransferChunk | None = omit_empty(None)
    subscriptions: Subscriptions | None = omit_empty(None)
    subscriptions_result: SubscriptionsResult | None = omit_empty(None)


@_record
class Envelope:
    """One versioned stream frame.

    ``request_id`` names a new request frame, one-way frames included.
    ``correlation_id`` names the request that a response answers, or the
    operation that owns a transfer chunk.
    """

    version: str = ""
    kind: str = ""
    request_id: str = omit_empty()
    correlation_id: str = omit_empty()
    connection_id: uuid.UUID | None = omit_empty(None)
    payload: Payload = struct(Payload)

    @property
    def body(self) -> Any:
        """The payload member that ``kind`` selects."""
        return getattr(self.payload, self.kind, None)

    def validate(self) -> None:
        """Check a frame from the gateway before Nerve handles it."""
        if self.version != PROTOCOL_VERSION:
            reject(RejectionReason.VERSION_UNSUPPORTED, f"unsupported channel protocol version {self.version!r}")
        if self.kind not in GATEWAY_FRAME_KINDS:
            reject(RejectionReason.KIND_UNSUPPORTED, f"frame kind {self.kind!r} is not handled from the gateway")
        body = self.body
        if body is None:
            malformed(f"{self.kind} frame has no {self.kind} payload")
        if self.kind in CONNECTION_SCOPED_KINDS and self.connection_id in (None, NIL_UUID):
            reject(RejectionReason.SCOPE_MISMATCH, f"{self.kind} frame names no logical connection")
        check = getattr(body, "validate", None)
        if check is not None:
            check()


def decode_envelope(text: str, maximum_bytes: int = MAX_FRAME_BYTES) -> Envelope:
    """Decode and check one frame from the gateway.

    ``maximum_bytes`` is the ``frame_bytes`` value that Nerve advertised. It
    applies to the wire bytes and is checked before parsing.
    """
    if byte_length(text) > maximum_bytes:
        reject(RejectionReason.FRAME_TOO_LARGE, "encoded frame exceeds its byte limit")
    envelope = decode_record(Envelope, parse_json(text))
    envelope.validate()
    return envelope


def encode_envelope(envelope: Envelope, maximum_bytes: int = MAX_FRAME_BYTES) -> str:
    """The text to send for a frame.

    ``maximum_bytes`` is the ``frame_bytes`` value that the gateway
    advertised. The check counts the exact bytes that this returns.
    """
    text = dumps(envelope)
    if byte_length(text) > maximum_bytes:
        reject(RejectionReason.FRAME_TOO_LARGE, "encoded frame exceeds its byte limit")
    return text

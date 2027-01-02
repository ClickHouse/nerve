"""The hosted channel: contract events into the router and the source inbox.

A :class:`HostedChannel` is registered under its provider's name, such as
``slack``, so the router, notifications, and tools see the same channel name
as with the self-hosted transport. It consumes normalized contract events; it
does not rebuild provider payloads.

Invoke events start agent turns with the session key
``<provider>:<conversation>:<thread>``, where a top-level message roots its
own thread, and the answer goes into that thread. A direct conversation has
these keys only when its provider's entry in
:data:`~nerve.channels.hosted.providers.HOSTED_CHAT_PROVIDERS` says that its
direct conversations have threads (``direct_threads``), as Slack's does. A
direct conversation of another provider is one target with the session key
``<provider>:<conversation>``, as a direct message is with the self-hosted
Slack transport. The gateway decides admission: an invoke event is a direct
message, a mention of the agent, a reply in a thread that the agent takes
part in, a reaction, an interaction, or a command. A mention of the agent
carries the ``self`` flag, so intake needs no capabilities.

A message is written to the agent when it is a direct message, mentions
the agent (:func:`written_to_agent`), or is a reply to one of the agent's
notifications that goes to the session that raised it. Any other reply in a
thread is not, and neither is a reaction: their turn often needs no answer.
The channel says so in the message (``InboundMessage.written_to_agent``),
and the router then posts no placeholder for the turn and tells the agent
about the ``no_reply`` tool.

A thread keeps its session. A turn whose target has a thread, for a message
or a reaction, continues the last session of its session key however long
that session was idle, while the session exists and is not archived. Without
such a session, a new one starts.

The capabilities of the event's connection can give a behaviour (see
:class:`~nerve.channels.hosted.contract.model.ConnectionBehaviour`). With the
``tool`` answer mode, the router sends nothing to the conversation for the
turn, and the answer stays in the session. The turn's text then starts with
a note that says so and names the reply tool, when the connection gives one
(:func:`nerve.notes.unsent`). The session mode decides for a conversation that is
one target. With ``keep``, it continues its last session however long it
was idle, while that session is not archived or deleted, as a thread always
does. A connection without a behaviour, or whose capabilities Nerve does not
have, has the ``post`` answer mode and the ``rotate`` session mode: the
session of such a conversation changes after the sticky period.

An invoke event names the person that the gateway resolved from its author.
In external mode, a message or reaction turn runs as that person, and an
interaction answers its notification as that person. In local mode, the
person is not a local actor, so the turn and the answer have no actor. When
the author's linked person is the resolved person, its display name fills a
missing name of that actor. A platform can let people who are not members of
the agent write to it: their messages have the nil principal
(:func:`_from_member`). Such a message starts a turn without an actor, and a
reaction or an interaction with the nil principal is rejected.
When the provider's entry says that its messages do not name their author
(``names_authors``), as Slack's does, a line before the files and the text
of the message, or before the reaction, names the author,
``From <@ID|name>:`` (:func:`author_note`), with the name of that person
where Nerve or the event has one, else the author's own: display text, not
an identity. While the agent may post to a conversation that it names
(``allow_outbound`` of the settings), the line also names the target of the
message's thread, ``From <@ID|name> in slack target "<target>":``
(:func:`target_words`), so that the agent can give the thread to another
session, which then posts there. After the name of a person who is not a
member of the agent, the line says so, and a turn that holds only messages
of such people starts with the note ``written by no member of this agent``
(:func:`nerve.notes.written_by_no_member`), which the router adds.

Observe events go to the source inbox through ``router.observe`` under the
provider's local source grant (for Slack, ``slack.source``). With
``gateway_grant`` on, the gateway's grant takes the place of an empty local
allow list. The display names in events are untrusted, so they can match
only a deny rule. The stored observation names the person that the gateway
linked to the author, for attribution only: the sender rules do not see it,
and it adds no actor.

The channel serves the connections of its provider. A connection whose
capabilities name no provider, as from an older gateway, serves every hosted
chat channel. An event on a connection whose capabilities name another
provider is rejected, and no operation goes to such a connection. The provider's entry in
:data:`~nerve.channels.hosted.providers.HOSTED_CHAT_PROVIDERS` gives the
channel's switch and settings.

Outbound messages are contract operations on the connection that the
conversation's latest accepted event came on, or on the only connection of
the provider that supports the operation. :meth:`send` posts CommonMark text
in parts of at most the connection's advisory ``text_characters``. Streaming
uses a placeholder message, edits paced by ``edit_interval_millis``, and a
delete. The typing indicator is an ``eyes`` reaction on the message that
started the turn, and a turn that completes adds a ``white_check_mark``
reaction to that message. The gateway decides where the agent may post: a
``forbidden`` result of a send is a refusal, not a transport failure.

The one connection of the provider that advertises ``conversation_list``,
the agent's own app, lists the channels that the agent can name, and finds
them by name with ``conversation_lookup``. A target ``#<name>[:<thread>]``
resolves to the one channel of that name
(:meth:`HostedChannel.resolve_target`). A target that is the link of a
message resolves to the thread of that message, where the provider has
message links. A channel without a connection from
an event uses that connection when several connections can send. No such
connection, or more than one, gives a refusal that asks for the
conversation ID.

The agent reads earlier messages through ``history_read``
(:meth:`HostedChannel.read_messages`): one page of the messages of a
conversation, or of one of its threads, on the conversation's connection
when it advertises the operation, else on the only connection of the
provider that does. The gateway decides what the agent may read: a
``forbidden`` result is a refusal with the gateway's reason code. A message
that replies in a thread and is the first message of its session does not
bring the earlier messages of the thread. When its connection advertises
``history_read``, the turn's text starts with a note that says so and gives
the target that reads them (:func:`nerve.notes.thread`); an ``unsent`` note
follows it. A reaction that starts a session gets the note too, with the
thread of the message that it is on. A reply to a notification gets no such
note.

Files go out through ``file_send``. The attachments of a message that starts
a turn are read through ``file_read`` before the turn and after the reader
has the acknowledgement of the event's row, in ranges of at most one
transfer, and use the self-hosted extraction rules. Each complete file is
also saved in the upload directory of the turn's session, and the prompt
names its path. The files and the turn have one session. A notification is a message with one button
for each answer. It goes through ``notify``, and the gateway posts it in the
notification channel that the control plane set for the agent. The config
does not choose this conversation. A button press
arrives as an invoke ``interaction`` event: it answers the notification when
the card was delivered in that conversation, and the ``interaction``
operation then replaces the card without its buttons.

A message that replies to a notification goes to the session that raised the
notification, while that session exists and is not archived. The
notification is the one that the event's ``reply_to`` names, or else the one
delivered as the root of the message's thread. The message has the session
key and the target of its own thread, also in a direct conversation that is
one target otherwise: the answer goes to that thread, and the conversation
keeps its own session. A message of a person who is not a member of the
agent never goes to that session: it is a message of its thread or
conversation.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import functools
import logging
import mimetypes
import os
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Coroutine, Mapping

from nerve import notes
from nerve.agent.engine import NotAcceptingTurnsError, SessionClosedError
from nerve.channels.access import Decision, Identity, PatternGate, needs_name_resolution
from nerve.channels.archives import IMAGE_EXT_TO_MIME
from nerve.channels.base import (
    ALSO_TO_CHANNEL_NEEDS_THREAD,
    BaseChannel,
    ChannelCapability,
    ChannelConstraints,
    InboundMessage,
    OBSERVED_TEXT_COMPOSED,
    ObservedMessage,
    OutboundMessage,
    OutboundRefused,
)
from nerve.channels.hosted.attachments import MAX_FILE_BYTES, extract_attachments, identify_file
from nerve.channels.hosted.contract import (
    ConnectionBehaviour,
    ContentPart,
    Event,
    Rejected,
    decode_history_page,
)
from nerve.channels.hosted.contract.model import (
    CONVERSATION_LIST,
    CONVERSATION_LOOKUP,
    HISTORY_READ,
    MAX_DISPLAY_NAME_BYTES,
    MAX_HISTORY_EVENTS,
    MAX_TRANSFER_BYTES,
    NIL_UUID,
    SEND_ALSO_IN_CONVERSATION,
    AttachmentReference,
    AttachmentTarget,
    AuthorReference,
    ConnectionLimits,
    ContentReference,
    ConversationListOperation,
    ConversationLookupOperation,
    ConversationReference,
    DeleteOperation,
    EditOperation,
    FileReadOperation,
    FileSendOperation,
    FileUpload,
    HistoryReadOperation,
    InteractionOperation,
    InteractionTarget,
    LinkedPrincipal,
    MessageTarget,
    NotifyOperation,
    Reaction,
    ReactionOperation,
    SendOperation,
    TextContent,
    ThreadReference,
)
from nerve.channels.hosted.intake import Disposition
from nerve.channels.hosted.operations import OperationFailed, OperationRunner
from nerve.channels.hosted.outbound import (
    container_for,
    file_name,
    message_target,
    notification_actions,
    notification_answer,
    parse_target,
    reaction_name,
    split_text,
    truncate_text,
    valid_identifier,
)
from nerve.channels.hosted.providers import (
    STREAM_MODE_PARTIAL,
    HostedChannelSettings,
    HostedChatProvider,
)
from nerve.channels.observation import ObservationPolicy
from nerve.channels.uploads import label_text, safe_file_name, write_saved_file
from nerve.notifications.handlers import answered_line

if TYPE_CHECKING:
    from nerve.channels.router import ChannelRouter
    from nerve.config import ChannelSourceConfig, NerveConfig

logger = logging.getLogger(__name__)

# Dispatch tasks that may run at once. The inbox reader stops reading at this
# limit instead of reading rows it cannot take.
MAX_INFLIGHT = 100
_MESSAGE_CACHE_MAX = 200
_HANDLED_CACHE_MAX = 500
_CONNECTION_CACHE_MAX = 1000
_TARGET_CACHE_MAX = 1000
_HISTORY_FILES_MAX = 3200  # One full page of 100 messages with 32 files each.
_SNIPPET_CHARS = 200
# Used until a connection advertises its own limits.
DEFAULT_TEXT_CHARACTERS = 3900
DEFAULT_EDIT_INTERVAL_MILLIS = 1200
PLACEHOLDER_TEXT = "⏳"
# What the agent learns when the gateway refuses a message. The gateway's
# reason is telemetry, so it is not passed on.
REFUSAL_REASON = "the channel gateway does not allow a message to this destination"
# A target that starts with it names a channel: ``#<name>[:<thread>]``.
CHANNEL_NAME_PREFIX = "#"
# A target that starts with one of them is a link, which can name a message.
LINK_PREFIXES = ("http://", "https://")
# What the agent learns when no connection lists channels and finds them by
# name now, and when more than one does.
NAMES_UNAVAILABLE = "cannot list or resolve {provider} channel names now; use the conversation ID"
SEVERAL_WORKSPACES = "several {provider} workspaces serve this agent; use the conversation ID"
# The largest page that a read of messages asks for.
HISTORY_PAGE_BYTES = 1024 * 1024
# What the agent learns when no connection reads messages now, when more
# than one does, and when the gateway forbids a read.
HISTORY_UNAVAILABLE = "the channel gateway offers no {provider} connection that reads messages now"
SEVERAL_READERS = (
    "several {provider} connections read messages, and none of them has delivered a message "
    "from this conversation"
)
READ_FORBIDDEN = "the channel policy does not allow the agent to read there ({reason})"
FILE_FORBIDDEN = (
    "the channel gateway refused the file. Only files of messages that read_channel_messages "
    "showed in the last 7 days can be read."
)
FILE_TOO_LARGE = f"the file exceeds the {MAX_FILE_BYTES // 1_000_000} MB limit"
# Room kept in a settled card for the answer line.
_STATUS_ROOM = 256
# The name of a saved attachment whose own name gives no file name.
_SAVED_FILE_NAME = "attachment"
# The extension that the disk name of a saved attachment keeps, so that tools
# know its type. The rest of the sender's name stays out of the path, because
# tools and their logs name the path.
_SAVED_EXTENSION = re.compile(r"\.[0-9A-Za-z]{1,10}")


def _remember(cache: collections.OrderedDict, key: Any, value: Any, maximum: int) -> None:
    cache[key] = value
    cache.move_to_end(key)
    while len(cache) > maximum:
        cache.popitem(last=False)


def _markdown(text: str) -> tuple[ContentPart, ...]:
    return (ContentPart(kind="text", text=TextContent(format="markdown", body=text)),)


# The sign of each mention kind that keeps its ID in the prompt.
_MENTION_SIGNS = {"user": "@", "conversation": "#", "group": "!subteam^"}


def _mention_text(reference: ContentReference) -> str:
    """One mention as prompt text.

    A user, conversation or user group mention keeps its ID in Slack's form,
    ``<@ID|name>``, ``<#ID|name>`` or ``<!subteam^ID|name>``, and ``<@ID>``
    without a name. The agent can write that form in an answer, and the
    gateway posts it as a mention. Angle brackets leave the name, so that it
    cannot end the form. A broadcast mention becomes ``@here`` and similar.
    The name is somebody's text (a person chooses a display name), so it is
    defused: the line of an author is written with this function too.
    """
    sign = _MENTION_SIGNS.get(reference.mention_kind)
    if sign is None:
        return "@" + notes.defuse((reference.label or reference.id).lstrip("@#"))
    name = notes.defuse(_name_text(reference.label))
    return f"<{sign}{reference.id}|{name}>" if name else f"<{sign}{reference.id}>"


def _name_text(label: str) -> str:
    """The name of a mention as it stands in ``<@ID|name>``, empty when
    nothing of it is left: without the sign of a mention before it and
    without angle brackets, which would end the form."""
    return label.lstrip("@#").replace("<", "").replace(">", "").strip()


def render_content(parts: tuple[ContentPart, ...]) -> str:
    """Turn contract content into prompt text.

    A mention is written as :func:`_mention_text` says. One that is flagged
    as the agent itself has ``(you)`` after it, as the agent's own messages
    have in :func:`describe_author`: the agent does not know its ID in the
    conversation, and in a message that names several people the mention
    shows which part is for the agent. A link with a label becomes
    ``label (url)``. Action elements are not text.
    """
    out: list[str] = []
    for part in parts:
        if part.text is not None:
            out.append(part.text.body)
        elif part.reference is not None:
            reference = part.reference
            if reference.kind == "mention":
                out.append(_mention_text(reference) + (" (you)" if reference.self else ""))
            elif reference.kind == "link":
                if reference.label and reference.label != reference.url:
                    out.append(f"{reference.label} ({reference.url})")
                else:
                    out.append(reference.url)
            else:
                out.append(reference.label)
    return "".join(out).strip()


def _mentions_agent(part: ContentPart) -> bool:
    """Whether the part is a mention of the agent itself."""
    return part.reference is not None and part.reference.kind == "mention" and part.reference.self


def _without_own_mention(parts: tuple[ContentPart, ...]) -> tuple[ContentPart, ...]:
    """The content without the mentions of the agent itself."""
    return tuple(part for part in parts if not _mentions_agent(part))


def written_to_agent(event: Event) -> bool:
    """Whether the event is a message that is written to the agent: a direct
    message, or a message that mentions the agent. A reply to one of the
    agent's notifications is written to it as well, while the session that
    raised the notification takes the reply. The event does not show that
    (see :meth:`HostedChannel._invoke_message`).

    A reply in a thread that the agent takes part in starts a turn without
    a mention, and a reaction starts one too.
    """
    if event.kind != "message":
        return False
    if event.conversation.kind == "direct":
        return True
    return any(_mentions_agent(part) for part in event.content)


def describe_attachments(event: Event) -> str:
    """Name an event's attachments without reading them. A name is the
    sender's text, so it is defused."""
    return " ".join(
        f"[File: {notes.defuse(label_text(attachment.name)) or 'unnamed'}]"
        for attachment in event.attachments
    )


def describe_author(author: AuthorReference) -> str:
    """The author of a message as prompt text.

    The author is written as a mention of a user is (:func:`_mention_text`),
    so the ID stays with the name. The display name is the provider's text
    and untrusted, so it is made fit for one line. An author that is not a
    person has its kind after it, such as ``(bot)``. A history page marks
    the connection's own bot user with ``(you)``.
    """
    who = _mention_text(ContentReference(
        kind="mention", mention_kind="user", id=label_text(author.id), label=label_text(author.display_name),
    ))
    if author.self and author.kind == "bot":
        return f"{who} (you)"
    return who if author.kind == "human" else f"{who} ({label_text(author.kind) or 'unknown'})"


def author_note(
    author: AuthorReference | None, name: str | None = None, where: str = "", *, member: bool = True,
) -> str:
    """The line before the text of a turn, which says who wrote the message.

    The text of a message does not name its author, so without this line
    the agent cannot tell the people of a conversation apart. The author is
    written as :func:`describe_author` writes one, as a mention with the ID,
    which is also the form in which the agent addresses a person. *name* is
    the display name of the person that the channel gateway resolved the
    author to; without it the provider's name of the author stands, and
    without both the ID alone. *where* is the place of the message as
    :func:`target_words` writes it: the line then also says where the
    message is. Without *member*, the line says after the name that the
    author is not a member of the agent. An event without an author gives no
    line.
    """
    if author is None or not author.id:
        return ""
    # The first name that still is one after it is made fit for the line.
    shown = next((label for label in (name, author.display_name) if label and _name_text(label_text(label))), "")
    named = AuthorReference(id=author.id, kind=author.kind, display_name=shown)
    mark = "" if member else " (not a member of this agent)"
    return f"From {describe_author(named)}{mark}{f' in {where}' if where else ''}:"


def target_words(provider: str, target: str) -> str:
    """The place of a message in the line of its author: the provider and the target.

    *target* is the target of the message's thread, the address that the
    ``send_channel_message`` and ``read_channel_messages`` tools take. The
    answer of a turn goes to its thread without it. With it, the agent can
    give the thread to another session, such as a cron run, which then
    posts there. The IDs of the target come from the gateway, and they are
    made fit for one line as an author's ID is.
    """
    return f'{provider} target "{label_text(target)}"'


@dataclass(frozen=True)
class MessagesRead:
    """One page of the messages of a conversation, or of one of its threads.

    ``target`` is the target that was read, ``<conversation>[:<thread>]``.
    The events are in time order, oldest first. ``next_cursor`` reads the
    next page of the same target, and it is empty after the last page.
    """

    target: str
    events: tuple[Event, ...]
    next_cursor: str = ""


def _why(error: Exception) -> str:
    """The log text of an error, with a failed operation's reason and detail."""
    return getattr(error, "detailed", None) or str(error)


def _expected_card_failure(error: OperationFailed) -> bool:
    """Whether a card that was not posted is logged at INFO, not as a warning.

    The gateway refuses ``notify`` with ``invalid_target`` while the agent
    has no notification channel, which is the default. For an ambiguous
    outcome that Nerve decided, the operation runner already logged a
    warning.
    """
    no_channel = (
        error.kind == "notify" and error.outcome == "forbidden"
        and error.reason_code == "invalid_target" and not error.local
    )
    return no_channel or (error.outcome == "ambiguous" and error.local)


def _origin(event: Event) -> MessageTarget:
    """The full target of an event's message."""
    return MessageTarget(
        conversation=ConversationReference(id=event.conversation.id),
        thread=event.thread,
        topic=event.topic,
        message=event.message,
    )


def _linked_person(event: Event) -> LinkedPrincipal | None:
    """The person that the gateway linked to the event's author, or ``None``.

    The person is attribution only. A linked person that is not valid is
    logged and gives ``None``.
    """
    author = event.author
    if author is None or author.linked_principal is None:
        return None
    person = author.linked_person
    if person is None:
        logger.warning(
            "Hosted event %s links its author to a person that is not valid, so it has no linked person",
            event.event_id,
        )
    return person


def _invoke_person_name(event: Event) -> str | None:
    """The display name that an invoke event gives its resolved person, or ``None``.

    Only a linked person with the resolved principal's ID gives a name. The
    name is presentation text, never an identity key.
    """
    person = _linked_person(event)
    if person is None or person.id != event.admission.invoke.resolved_principal_id:
        return None
    return person.display_name or None


def _from_member(event: Event) -> bool:
    """Whether the gateway resolved the author of an invoke event to a person.

    The nil principal is a person who is not a member of the agent, whom the
    platform lets write to it. A missing actor does not say that: a member
    has none in local mode and after a failed write.
    """
    return event.admission.invoke.resolved_principal_id != NIL_UUID


def _snoozed_until(notification: dict[str, Any]) -> str | None:
    """The next delivery time of a snoozed notification, as local time text."""
    try:
        if notification.get("status") != "pending" or not notification.get("redeliver_at"):
            return None
        when = datetime.fromisoformat(notification["redeliver_at"])
        return when.astimezone().strftime("%Y-%m-%d %H:%M %Z")
    except Exception:  # noqa: BLE001 - only presentation depends on it
        return None


class HostedChannel(BaseChannel):
    """One provider's traffic through the gateway, under the provider's name.

    The router holds one channel for each name, so one channel takes the
    events of every connection of its provider. It records the connection
    that each conversation arrived on, which is where a reply must go.
    """

    # The channel builds the text of a turn from notes and from the body of
    # the message, which the gateway built. On a platform that gave the key
    # (:data:`nerve.notes.KEY_ENV`) the body can hold notes of the platform;
    # :func:`nerve.notes.from_platform` says what stays of it. So the engine
    # takes the text as it is.
    composes_notes = True

    def __init__(
        self,
        provider: HostedChatProvider,
        router: ChannelRouter,
        config: Callable[[], NerveConfig],
        *,
        max_inflight: int = MAX_INFLIGHT,
        is_id: Callable[[str], bool] | None = None,
        is_channel_id: Callable[[str], bool] | None = None,
        operations: OperationRunner | None = None,
        reaction_names: Mapping[str, str] | None = None,
        notifications: Any | None = None,
        button_style: Callable[[str], str] | None = None,
        message_link: Callable[[str], str | None] | None = None,
    ) -> None:
        self._spec = provider
        self._provider = provider.name
        self.router = router
        self._config = config
        self._max_inflight = max_inflight
        self._is_id = is_id
        # The IDs of channels, which a list or a lookup gives.
        self._is_channel_id = is_channel_id
        # The target of the thread that a message link of the provider names.
        self._message_link = message_link
        self._operations = operations
        self._reaction_names = dict(reaction_names or {})
        # The notification service and the style of an answer button.
        self._notifications = notifications
        self._button_style = button_style or (lambda value: "")
        self._running = False
        # conversation -> the connection it last arrived on.
        self._connections: collections.OrderedDict[str, uuid.UUID] = collections.OrderedDict()
        self._inflight: set[asyncio.Task] = set()
        # (conversation, message) -> (target, text snippet, whether the text
        # is longer than the snippet), for reactions.
        self._message_cache: collections.OrderedDict[tuple[str, str], tuple[str, str, bool]] = (
            collections.OrderedDict()
        )
        # Message identities accepted for a turn, so the observe copy of the
        # same message can be left out of the source inbox.
        self._handled: collections.OrderedDict[tuple[uuid.UUID, str, str], None] = (
            collections.OrderedDict()
        )
        # (conversation, message) -> its connection and full target, for the
        # messages that started turns and the agent's own posts.
        self._targets: collections.OrderedDict[tuple[str, str], tuple[uuid.UUID, MessageTarget]] = (
            collections.OrderedDict()
        )
        # reply target -> (conversation, message) of its latest turn message.
        self._last_inbound: collections.OrderedDict[str, tuple[str, str]] = collections.OrderedDict()
        # Turn messages that already carry the typing reaction, with the task
        # that sends it, and those that carry the done reaction.
        self._typing_marked: collections.OrderedDict[tuple[str, str], asyncio.Task] = collections.OrderedDict()
        self._done_marked: collections.OrderedDict[tuple[str, str], None] = collections.OrderedDict()
        # (conversation, message) -> start time of its latest edit.
        self._last_edit: collections.OrderedDict[tuple[str, str], float] = collections.OrderedDict()
        self._editing: set[tuple[str, str]] = set()
        self._background: set[asyncio.Task] = set()
        # (conversation, message) -> the text of a notification card.
        self._notification_texts: collections.OrderedDict[tuple[str, str], str] = (
            collections.OrderedDict()
        )
        # Sessions that a reply in a thread already checked for earlier messages.
        self._thread_checked: collections.OrderedDict[str, None] = collections.OrderedDict()
        # Metadata only. Each range still requires a gateway decision.
        self._history_files: collections.OrderedDict[
            tuple[uuid.UUID, str, str, str], AttachmentReference
        ] = collections.OrderedDict()

    # ------------------------------------------------------------------ #
    #  BaseChannel                                                         #
    # ------------------------------------------------------------------ #

    @property
    def name(self) -> str:
        return self._provider

    @property
    def capabilities(self) -> ChannelCapability:
        capabilities = (
            ChannelCapability.SEND_TEXT
            | ChannelCapability.MARKDOWN
            | ChannelCapability.REACTIONS
            | ChannelCapability.TYPING_INDICATOR
            | ChannelCapability.SEND_FILES
            | ChannelCapability.ALSO_TO_CHANNEL
        )
        if self._settings().stream_mode == STREAM_MODE_PARTIAL:
            capabilities |= ChannelCapability.STREAMING
        return capabilities

    @property
    def constraints(self) -> ChannelConstraints:
        """The strictest limits of the connections that can send now.

        Messages count as editable unless a connection that can send lacks
        ``edit`` or ``delete``, so a streamed reply never leaves a
        placeholder that it cannot replace.
        """
        limits = self._send_limits()
        editable = True
        if self._operations is not None:
            streams = self._operations.streams
            senders = streams.connections("send", self._provider)
            editable = senders <= (
                streams.connections("edit", self._provider) & streams.connections("delete", self._provider)
            )
        return ChannelConstraints(
            max_message_length=min(
                (item.text_characters for item in limits), default=DEFAULT_TEXT_CHARACTERS,
            ),
            min_edit_interval=max(
                (item.edit_interval_millis for item in limits), default=DEFAULT_EDIT_INTERVAL_MILLIS,
            ) / 1000,
            supports_message_edit=editable,
        )

    @property
    def is_available(self) -> bool:
        """Whether the provider is switched on and a stream advertises ``send`` for it now."""
        return (
            self._switched_on()
            and self._operations is not None
            and bool(self._operations.streams.connections("send", self._provider))
        )

    def _switched_on(self) -> bool:
        """Whether the provider is switched on, read per call."""
        return bool(self._spec.switched_on(self._config()))

    def _settings(self) -> HostedChannelSettings:
        """The provider's channel settings, read per call."""
        return self._spec.settings(self._config())

    async def start(self) -> None:
        self._running = True

    async def stop(self, *, drain: bool = False) -> None:
        """Stop dispatching, cancelling turns that are still starting."""
        self._running = False
        inflight = list(self._inflight)
        if drain and inflight:
            await asyncio.wait(inflight, timeout=30.0)
        for task in inflight:
            task.cancel()
        if inflight:
            await asyncio.gather(*inflight, return_exceptions=True)
        background = list(self._background)
        for task in background:
            task.cancel()
        if background:
            await asyncio.gather(*background, return_exceptions=True)

    async def send(self, message: OutboundMessage) -> str | None:
        """Post *message* in parts that fit the connection's text limit.

        Raises :class:`OutboundRefused` when the gateway forbids the first
        part, and :class:`OperationFailed` for other failures. A failed part
        stops the message; parts before it stay posted. A part whose frame
        is too large for the stream is split again, as nothing was sent.
        Records each post in ``message.sent_ids`` and returns the thread
        target of the first part, which ``message.thread_target`` holds from
        the first post on.

        With ``message.also_to_channel``, the first part is a reply that the
        conversation shows as well. Raises :class:`OutboundRefused`, before
        anything is sent, for a target without a thread and for a connection
        that does not accept such a send.
        """
        message.sent_ids.clear()
        message.thread_target = None
        conversation, thread = parse_target(message.target)
        connection = await self._connection(conversation, "send")
        if message.also_to_channel:
            self._check_also_to_channel(connection, thread)
        parts = split_text(message.text, self._limits(connection).text_characters)
        while parts:
            part = parts.pop(0)
            try:
                sent = await self._post(
                    connection, conversation, thread, message.target, part, refusal=not message.sent_ids,
                    also_in_conversation=message.also_to_channel and not message.sent_ids,
                )
            except OperationFailed as error:
                if error.local and error.reason_code == "content_too_large" and len(part) > 1:
                    parts[:0] = split_text(part, len(part) // 2)
                    continue
                raise
            message.sent_ids.append(sent.message.id)
            message.thread_target = f"{conversation}:{thread or message.sent_ids[0]}"
        if not thread and message.sent_ids:
            thread = message.sent_ids[0]
        return f"{conversation}:{thread}" if thread else None

    def _check_also_to_channel(self, connection_id: uuid.UUID, thread_id: str | None) -> None:
        """Raise :class:`OutboundRefused` when a reply cannot be shown in the conversation too.

        The reply needs a thread, and a stream that lists the option of the
        send member for the connection: a gateway that does not know the
        member closes its stream on it. The send then goes only over such a
        stream (:meth:`StreamManager.operation_stream`).
        """
        if not thread_id:
            raise OutboundRefused(ALSO_TO_CHANNEL_NEEDS_THREAD)
        if self._operations is None or not self._operations.streams.accepts(
            connection_id, (SEND_ALSO_IN_CONVERSATION,),
        ):
            raise OutboundRefused(
                f"this {self._provider} connection cannot show a reply in the channel as well; "
                "send it without also_to_channel"
            )

    # ------------------------------------------------------------------ #
    #  Outbound                                                            #
    # ------------------------------------------------------------------ #

    async def _connection(self, conversation_id: str, operation: str) -> uuid.UUID:
        """The connection for outbound work in *conversation_id*.

        That is the connection of the conversation's latest accepted event,
        else the only connection of the provider that advertises
        *operation*, which may take a short wait for a stream. When several
        advertise it, a channel without any entry in the route map uses the
        connection that lists channels (:meth:`_channel_route`). Raises
        :class:`OperationFailed` when none of these exists.
        """
        if not conversation_id:
            raise OperationFailed(operation, "unavailable", "invalid_target", local=True,
                                  detail="the target names no conversation")
        connection = self._connections.get(conversation_id)
        if connection is not None and not self._foreign(connection):
            return connection
        candidates = (
            await self._operations.connections(operation, self._provider) if self._operations else set()
        )
        if operation == "delete" and not candidates and self._operations is not None:
            # A shared app can send but never advertises deletion, even before
            # the first event of the conversation has supplied its route.
            if self._operations.streams.connections("send", self._provider):
                raise OperationFailed(operation, "unsupported", local=True)
        if len(candidates) == 1:
            return next(iter(candidates))
        channel_route = self._channel_route(conversation_id, candidates) if connection is None else None
        if channel_route is not None:
            return channel_route
        raise OperationFailed(
            operation, "unavailable", "invalid_target" if candidates else "provider_unavailable",
            local=True,
            detail=f"no single {self._provider} connection serves conversation {conversation_id}",
        )

    def _foreign(self, connection_id: uuid.UUID) -> bool:
        """Whether the capabilities of *connection_id* name another provider.

        A connection without capabilities now, or whose capabilities name no
        provider, is not foreign.
        """
        capabilities = (
            self._operations.streams.capabilities_for(connection_id) if self._operations else None
        )
        return capabilities is not None and not capabilities.serves(self._provider)

    def _limits(self, connection_id: uuid.UUID) -> ConnectionLimits:
        capabilities = (
            self._operations.streams.capabilities_for(connection_id) if self._operations else None
        )
        if capabilities is not None:
            return capabilities.limits
        return ConnectionLimits(
            text_characters=DEFAULT_TEXT_CHARACTERS,
            edit_interval_millis=DEFAULT_EDIT_INTERVAL_MILLIS,
        )

    def _send_limits(self) -> list[ConnectionLimits]:
        if self._operations is None:
            return []
        streams = self._operations.streams
        found = (
            streams.capabilities_for(connection)
            for connection in streams.connections("send", self._provider)
        )
        return [capabilities.limits for capabilities in found if capabilities is not None]

    async def _perform(self, connection_id: uuid.UUID, kind: str, payload: Any, **options: Any):
        if self._operations is None:
            raise OperationFailed(kind, "unavailable", "provider_unavailable", local=True,
                                  detail="no gateway streams")
        if self._foreign(connection_id):
            raise OperationFailed(kind, "unavailable", "invalid_target", local=True,
                                  detail=f"connection {connection_id} serves another provider")
        return await self._operations.perform(connection_id, kind, payload, **options)

    async def _fitting(
        self, kind: str, body: str, attempt: Callable[[str], Awaitable[Any]],
    ) -> tuple[Any, str]:
        """Run *attempt* with *body*, and halve the text while its frame is too large.

        A frame that is too large is refused before it is sent, so a shorter
        attempt cannot repeat a side effect. The gateway refuses empty text,
        so an empty *body* fails before the send. Returns the result and the
        text that was sent.
        """
        if not body:
            raise OperationFailed(kind, "unavailable", "content_too_large", local=True, detail="the text is empty")
        while True:
            try:
                return await attempt(body), body
            except OperationFailed as error:
                if not (error.local and error.reason_code == "content_too_large" and len(body) > 1):
                    raise
                body = truncate_text(body, len(body) // 2)

    async def _post(
        self,
        connection_id: uuid.UUID,
        conversation_id: str,
        thread_id: str | None,
        reply_target: str,
        text: str,
        *,
        refusal: bool = True,
        also_in_conversation: bool = False,
        **options: Any,
    ) -> MessageTarget:
        """Send one message and remember it.

        With *refusal*, a ``forbidden`` result raises :class:`OutboundRefused`.
        With *also_in_conversation*, the message, a reply in a thread, is
        shown in the conversation as well; the caller has checked that the
        connection accepts it (:meth:`_check_also_to_channel`).
        """
        try:
            result = await self._perform(connection_id, "send", SendOperation(
                destination=container_for(conversation_id, thread_id), content=_markdown(text),
                also_in_conversation=also_in_conversation,
            ), **options)
        except OperationFailed as error:
            if error.outcome == "forbidden" and refusal:
                logger.info(
                    "The gateway refused a %s message to %s (%s)",
                    self._provider, reply_target, error.reason_code or "no reason",
                )
                raise OutboundRefused(REFUSAL_REASON) from error
            raise
        target = result.target
        _remember(
            self._targets, (conversation_id, target.message.id), (connection_id, target),
            _TARGET_CACHE_MAX,
        )
        self.remember_message(conversation_id, target.message.id, reply_target, text)
        return target

    async def _locate(
        self, target: str, message_id: str, operation: str,
    ) -> tuple[uuid.UUID, MessageTarget]:
        """The connection and full target of a message in *target*."""
        conversation, thread = parse_target(target)
        known = self._targets.get((conversation, message_id))
        if known is not None:
            return known
        if not valid_identifier(message_id):
            raise OperationFailed(operation, "unavailable", "invalid_target", local=True,
                                  detail="the message ID is not valid")
        connection = await self._connection(conversation, operation)
        return connection, message_target(conversation, thread, message_id)

    async def send_placeholder(self, target: str, session_id: str) -> str | None:
        """Post the streaming placeholder and return its message ID, or ``None``."""
        try:
            conversation, thread = parse_target(target)
            connection = await self._connection(conversation, "send")
            posted = await self._post(
                connection, conversation, thread, target, PLACEHOLDER_TEXT,
                rate_limit_retries=0, stream_wait=0,
            )
        except (OperationFailed, OutboundRefused) as error:
            logger.warning("Hosted %s placeholder in %s failed: %s", self._provider, target, _why(error))
            return None
        return posted.message.id

    async def edit_message(
        self, target: str, message_id: str, text: str, *, throttle: bool = False,
    ) -> None:
        """Replace a message's text, paced by the connection's edit interval.

        A throttled edit is dropped while an edit of the message is in flight
        or its interval has not passed, when no stream has room for it now,
        and after ``rate_limited``. Any other edit waits for the interval.
        """
        try:
            connection, located = await self._locate(target, message_id, "edit")
        except OperationFailed as error:
            logger.warning("Hosted %s edit in %s skipped: %s", self._provider, target, _why(error))
            return
        limits = self._limits(connection)
        key = (located.conversation.id, message_id)
        interval = limits.edit_interval_millis / 1000
        loop = asyncio.get_running_loop()
        last = self._last_edit.get(key)
        if throttle and (key in self._editing or (last is not None and loop.time() - last < interval)):
            return
        if last is not None and loop.time() - last < interval:
            await asyncio.sleep(interval - (loop.time() - last))
        body = truncate_text(text, limits.text_characters)
        if not body.strip():
            return
        _remember(self._last_edit, key, loop.time(), _TARGET_CACHE_MAX)
        self._editing.add(key)
        options = {"rate_limit_retries": 0, "stream_wait": 0} if throttle else {}
        try:
            _, body = await self._fitting("edit", body, lambda text: self._perform(
                connection, "edit", EditOperation(target=located, content=_markdown(text)), **options,
            ))
        except OperationFailed as error:
            log = logger.debug if throttle else logger.warning
            log("Hosted %s edit in %s failed: %s", self._provider, target, _why(error))
            return
        finally:
            self._editing.discard(key)
        self.remember_message(located.conversation.id, message_id, target, body)

    async def remove_message(self, target: str, message_id: str, *, placeholder: bool = False) -> None:
        """Remove one post. Slack checks ownership with the connection's bot token.

        A turn in progress finishes its reply and cleans up its placeholder
        even if the provider is switched off during the turn.
        """
        if not placeholder:
            if not self._switched_on():
                raise OutboundRefused(self._switched_off_reason())
            target = await self._message_target(target)
        try:
            connection, located = await self._locate(target, message_id, "delete")
            await self._perform(connection, "delete", DeleteOperation(target=located))
        except OperationFailed as error:
            if error.outcome == "forbidden" and error.reason_code == "provider_rejected":
                raise OutboundRefused("Slack refused: you can delete only messages that you posted") from error
            if error.outcome == "unavailable" and error.reason_code == "not_found":
                raise OutboundRefused("no such message; it may be deleted already") from error
            if error.outcome == "unsupported":
                raise OutboundRefused("messages in this conversation cannot be deleted") from error
            raise
        self._targets.pop((located.conversation.id, message_id), None)

    async def delete_message(self, target: str, message_id: str) -> None:
        """Remove the streaming placeholder on a best-effort basis."""
        try:
            await self.remove_message(target, message_id, placeholder=True)
        except (OperationFailed, OutboundRefused) as error:
            logger.warning("Hosted %s delete in %s failed: %s", self._provider, target, _why(error))

    async def set_reaction(self, target: str, message_id: Any, emoji: str) -> None:
        """Add a reaction. A short name, such as ``eyes``, is mapped to its emoji."""
        name = reaction_name(emoji, self._reaction_names)
        if name is None:
            logger.info("Reaction %r is not an emoji or a short name; skipped", emoji)
            return
        await self._react(target, str(message_id), name)

    def _status_reaction(self, configured: str) -> str | None:
        """The reaction name of a configured status reaction, or ``None`` when it is off."""
        if not configured.strip():
            return None
        name = reaction_name(configured, self._reaction_names)
        if name is None:
            logger.info("Status reaction %r is not an emoji or a short name; skipped", configured)
        return name

    async def send_typing(self, target: str) -> None:
        """Mark the message that started the turn with the typing reaction, once.

        The reaction (``typing_reaction`` of the settings, ``eyes`` by
        default) is sent in the background, so the turn does not wait for the
        gateway. With the reaction off, the message is still remembered, so
        that :meth:`send_done` marks it.
        """
        latest = self._last_inbound.get(target)
        if latest is None or latest in self._typing_marked:
            return
        name = self._status_reaction(self._settings().typing_reaction)
        if name is None:
            typing = asyncio.get_running_loop().create_future()
            typing.set_result(None)
        else:
            typing = self._react_in_background(self._react(
                target, latest[1], name, rate_limit_retries=0, stream_wait=0,
            ))
        _remember(self._typing_marked, latest, typing, _TARGET_CACHE_MAX)

    async def send_done(self, target: str, message_id: str) -> None:
        """Mark a message that started a turn with the done reaction, once.

        The reaction is ``done_reaction`` of the settings, ``white_check_mark``
        by default, and nothing when it is off. It is sent in the background
        after the typing reaction, so it comes second.
        """
        conversation, _ = parse_target(target)
        key = (conversation, message_id)
        typing = self._typing_marked.get(key)
        if typing is None or key in self._done_marked:
            return
        _remember(self._done_marked, key, None, _TARGET_CACHE_MAX)
        name = self._status_reaction(self._settings().done_reaction)
        if name is None:
            return

        async def react() -> None:
            await asyncio.wait([typing])
            await self._react(target, message_id, name, rate_limit_retries=0, stream_wait=0)

        self._react_in_background(react())

    def _react_in_background(self, reaction: Coroutine[Any, Any, None]) -> asyncio.Task:
        task = asyncio.create_task(reaction)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return task

    async def _react(self, target: str, message_id: str, name: str, **options: Any) -> None:
        try:
            connection, located = await self._locate(target, message_id, "reaction")
            await self._perform(connection, "reaction", ReactionOperation(
                target=located, reaction=Reaction(action="add", name=name),
            ), **options)
        except OperationFailed as error:
            logger.warning("Hosted %s reaction in %s failed: %s", self._provider, target, _why(error))

    async def send_file(
        self, target: str, file_path: str, *, session_id: str | None = None,
    ) -> bool:
        """Upload a file into *target* through ``file_send``.

        Returns ``False`` without a send when the file is missing, empty, or
        larger than the connection's ``file_bytes``, and ``False`` when the
        operation fails. A failed upload is not sent again. While no stream
        serves the connection, the stream that takes the upload checks its
        limit.
        """
        path = Path(file_path)
        conversation, thread = parse_target(target)
        try:
            connection = await self._connection(conversation, "file_send")
            capabilities = (
                self._operations.streams.capabilities_for(connection) if self._operations else None
            )
            limit = MAX_TRANSFER_BYTES
            if capabilities is not None:
                limit = min(capabilities.limits.file_bytes, limit)
            size = path.stat().st_size if path.is_file() else 0
            if not 0 < size <= limit:
                logger.info(
                    "Hosted %s file %s not sent: %d bytes, limit %d",
                    self._provider, path.name, size, limit,
                )
                return False
            data = await asyncio.to_thread(path.read_bytes)
            if not 0 < len(data) <= limit:
                return False
            await self._perform(connection, "file_send", FileSendOperation(
                destination=container_for(conversation, thread),
                file=FileUpload(
                    # The runner gives each request its own transfer ID.
                    transfer_id="upload",
                    name=file_name(path.name),
                    media_type=mimetypes.guess_type(path.name)[0] or "application/octet-stream",
                    total_bytes=len(data),
                ),
            ), upload=data)
        except (OperationFailed, OSError) as error:
            logger.warning("Hosted %s file upload to %s failed: %s", self._provider, target, _why(error))
            return False
        return True

    async def post_notification(
        self, notification_id: str, text: str, options: list[tuple[str, str]] | None = None,
        *, stream_wait: float | None = None,
    ) -> tuple[str, str] | None:
        """Post a notification card: its text and one button for each option.

        The card goes with ``notify``, and the gateway posts it in the
        agent's notification channel, which an admin sets in the control
        plane. The config does not choose the conversation. Nerve sends the
        card only when exactly one connection of the provider advertises
        ``notify``. *stream_wait* replaces the configured wait for a stream
        that has room for the card. Returns ``(target, message_id)``, where
        the target is the card's conversation, or ``None`` when there is no
        conversation or the post fails.
        """
        if not self.is_available:
            return None
        actions = notification_actions(notification_id, options, self._button_style)
        try:
            connection = self._notify_connection()
            if connection is None:
                logger.debug(
                    "Hosted %s notification %s has no conversation: no connection advertises notify",
                    self._provider, notification_id,
                )
                return None
            result, body = await self._fitting(
                "notify", truncate_text(text, self._limits(connection).text_characters),
                lambda body: self._perform(
                    connection, "notify", NotifyOperation(content=_markdown(body) + actions),
                    stream_wait=stream_wait,
                ),
            )
        except OperationFailed as error:
            log = logger.info if _expected_card_failure(error) else logger.warning
            log("Hosted %s notification %s was not posted: %s", self._provider, notification_id, _why(error))
            return None
        located = result.target
        conversation = located.conversation.id
        message_id = located.message.id
        _remember(self._targets, (conversation, message_id), (connection, located), _TARGET_CACHE_MAX)
        _remember(self._notification_texts, (conversation, message_id), body, _TARGET_CACHE_MAX)
        self.remember_message(conversation, message_id, conversation, body)
        return conversation, message_id

    def _notify_connection(self) -> uuid.UUID | None:
        """The only connection of the provider that advertises ``notify`` now, else ``None``.

        It does not wait for a stream. The caller first makes sure that a
        stream can send, and a gateway without ``notify`` never advertises
        it. Raises :class:`OperationFailed` when several connections
        advertise it, because Nerve cannot tell which connection the card
        is for.
        """
        candidates = (
            self._operations.streams.connections("notify", self._provider) if self._operations else set()
        )
        if len(candidates) > 1:
            raise OperationFailed(
                "notify", "unavailable", "invalid_target", local=True,
                detail=f"several {self._provider} connections advertise notify",
            )
        return next(iter(candidates), None)

    async def expire_notification(self, target: str, message_id: str, text: str) -> None:
        """Replace a notification card with *text* and no buttons."""
        try:
            connection, located = await self._locate(target, message_id, "edit")
            await self._fitting(
                "edit", truncate_text(text, self._limits(connection).text_characters),
                lambda body: self._perform(
                    connection, "edit", EditOperation(target=located, content=_markdown(body)),
                ),
            )
        except OperationFailed as error:
            logger.warning(
                "Hosted %s notification card %s was not expired: %s", self._provider, message_id, _why(error),
            )
        self._notification_texts.pop((parse_target(target)[0], message_id), None)

    async def authorize_outbound(self, target: str) -> Decision:
        """Check the local settings and the target's form; the gateway decides the rest.

        When ``allow_channels`` or ``deny_channels`` is set, the conversation
        ID must also pass them. Hosted events carry no trusted conversation
        names, so a name rule cannot grant here. The gateway enforces where
        the agent may post when it gets the message, so a destination that
        passes here can still be refused by :meth:`send`.
        """
        if not self._switched_on():
            return Decision(False, self._switched_off_reason())
        settings = self._settings()
        if not settings.allow_outbound:
            setting = self._spec.outbound_setting
            if not setting:
                return Decision(
                    False, f"the {self._provider} channel does not post to a conversation that the agent names",
                )
            return Decision(
                False,
                f"{setting} is not enabled, so the agent may not post to a conversation it names",
            )
        conversation, _ = parse_target(target)
        if not conversation:
            return Decision(False, f"no {self._provider} conversation ID in the target")
        if self._is_id is not None and not (self._is_id(conversation) or self._is_channel(conversation)):
            return Decision(False, f"target must be a {self._provider} conversation ID, not a name")
        allow = list(settings.allow_channels)
        deny = list(settings.deny_channels)
        if allow or deny:
            gate = PatternGate("conversation", allow=allow, deny=deny)
            verdict = gate.check(self._identity(conversation, "", gate))
            if not verdict.allowed:
                # The detail names the matching pattern, so it goes to the log only.
                logger.info("Hosted %s refused addressed delivery: %s", self._provider, verdict.reason)
                return Decision(
                    False, f"the destination is not approved by the {self._provider} channel policy",
                )
        known = self._connections.get(conversation)
        if (known is None or self._foreign(known)) and self._operations is not None:
            candidates = self._operations.streams.connections("send", self._provider)
            if len(candidates) > 1 and (known is not None or self._channel_route(conversation, candidates) is None):
                return Decision(
                    False,
                    f"several {self._provider} connections serve this agent, and none has "
                    "delivered a message from this conversation",
                )
        return Decision(True, "the channel gateway decides at delivery")

    def _switched_off_reason(self) -> str:
        return f"{self._provider} is switched off ({self._provider}.enabled is false)"

    # ------------------------------------------------------------------ #
    #  Channel names                                                       #
    # ------------------------------------------------------------------ #

    async def list_conversations(self) -> list[ConversationReference]:
        """The channels that the agent can name, as the channel connection lists them.

        Those are the channels where the bot is a member and the agent's
        channel policy has an entry, without archived channels and without
        channels shared with another organization, in the order of their
        display names, then their IDs (:meth:`_channel_connection`). An
        entry whose ID is not a channel ID is left out. Raises
        :class:`OutboundRefused` while the provider is switched off and when
        no single connection can list, and :class:`OperationFailed` for
        other failures.
        """
        if not self._switched_on():
            raise OutboundRefused(self._switched_off_reason())
        connection = await self._channel_connection()
        result = await self._name_operation(connection, CONVERSATION_LIST, ConversationListOperation())
        entries = [conversation for conversation in result.conversations if self._addressable(conversation.id)]
        if len(entries) < len(result.conversations):
            # The IDs and names come from the gateway, so the log gives the count only.
            logger.warning(
                "Hosted %s channel list left out %d channels whose IDs are not channel IDs",
                self._provider, len(result.conversations) - len(entries),
            )
        return entries

    async def resolve_target(self, target: str) -> str:
        """The conversation that a ``#<name>[:<thread>]`` target or the link of a message names.

        The link of a message names the thread of that message
        (:meth:`_linked_target`), and :meth:`_named_target` looks up a name.
        Another target is returned as it is. So is every target while the
        provider is switched off or does not allow outbound messages:
        :meth:`authorize_outbound` then refuses it with its reason, and no
        lookup goes to the gateway.
        """
        if not (self._switched_on() and self._settings().allow_outbound):
            return target
        return await self._resolve_target(target)

    async def _resolve_target(self, target: str) -> str:
        """Resolve a link or channel name independently of permission to post."""
        if target.startswith(LINK_PREFIXES):
            return self._linked_target(target)
        if target.startswith(CHANNEL_NAME_PREFIX):
            return await self._named_target(target)
        return target

    async def _message_target(self, target: str) -> str:
        """Resolve and check the conversation of a read or deletion."""
        target = await self._resolve_target(target)
        conversation, _ = parse_target(target)
        if not conversation:
            raise OutboundRefused(f"no {self._provider} conversation ID in the target")
        if self._is_id is not None and not (self._is_id(conversation) or self._is_channel(conversation)):
            raise OutboundRefused(f"target must be a {self._provider} conversation ID, not a name")
        return target

    def _linked_target(self, link: str) -> str:
        """The target ``<conversation>:<thread>`` that the link of a message names.

        Where the provider has message links (``message_link`` of its
        options), the link of a message names the thread of that message:
        the thread that the link gives, else the one that the message roots.
        Any other link, and every link of a provider without message links,
        raises :class:`OutboundRefused`.
        """
        linked = self._message_link(link) if self._message_link is not None else None
        if linked is None:
            raise OutboundRefused(f"the target is not the link of a {self._provider} message")
        return linked

    async def _named_target(self, target: str) -> str:
        """The target ``<id>[:<thread>]`` that a ``#<name>[:<thread>]`` target names.

        The channel connection (:meth:`_channel_connection`) looks up the
        name without the ``#``, and without one more ``#`` that the gateway
        would also remove. Each match must have the name, ignoring case, and
        a channel ID; another answer raises :class:`OperationFailed`. One
        match gives ``<id>[:<thread>]``. No match, more than one, and no
        single connection that can find names raise :class:`OutboundRefused`.
        Other failures raise :class:`OperationFailed`.
        """
        name, _, thread = target[len(CHANNEL_NAME_PREFIX):].partition(":")
        # As the gateway compares, one more leading "#" is not part of the name.
        name = name.removeprefix(CHANNEL_NAME_PREFIX)
        if not valid_identifier(name, MAX_DISPLAY_NAME_BYTES):
            raise OutboundRefused(f"the target has no {self._provider} channel name after {CHANNEL_NAME_PREFIX}")
        query = name.casefold()
        connection = await self._channel_connection()
        result = await self._name_operation(
            connection, CONVERSATION_LOOKUP, ConversationLookupOperation(name=name),
        )
        found = [conversation.id for conversation in result.conversations]
        if not all(
            self._addressable(conversation.id) and conversation.display_name.casefold() == query
            for conversation in result.conversations
        ):
            raise OperationFailed(
                CONVERSATION_LOOKUP, "unavailable", "invalid_target", local=True,
                detail="the gateway answered a channel of another name, or an ID that is not valid",
            )
        if not found:
            raise OutboundRefused(
                f"no {self._provider} channel named #{name} that this agent is in and may use; the bot must "
                "be a member and the channel must be in the agent's channel settings",
            )
        if len(found) > 1:
            raise OutboundRefused(
                f"#{name} names more than one {self._provider} channel of this agent "
                f"({', '.join(sorted(found))}); use the conversation ID",
            )
        return f"{found[0]}:{thread}" if thread else found[0]

    def _is_channel(self, conversation_id: str) -> bool:
        """Whether *conversation_id* is a channel ID of the provider."""
        return self._is_channel_id is not None and self._is_channel_id(conversation_id)

    def _addressable(self, conversation_id: str) -> bool:
        """Whether *conversation_id* is a target by itself: a channel ID without ``:``."""
        is_channel = self._is_channel_id or self._is_id
        return (
            ":" not in conversation_id
            and valid_identifier(conversation_id)
            and (is_channel is None or is_channel(conversation_id))
        )

    async def _channel_connection(self) -> uuid.UUID:
        """The one connection of the provider that advertises ``conversation_list``.

        That is the agent's own app: the agent has one, and a shared app
        does not list. This waits for it as an operation waits for a stream.
        Raises :class:`OutboundRefused` when none advertises it, also on a
        gateway that does not list or that is not connected, and when more
        than one does.
        """
        found = (
            await self._operations.connections(CONVERSATION_LIST, self._provider) if self._operations else set()
        )
        if not found:
            raise OutboundRefused(NAMES_UNAVAILABLE.format(provider=self._provider))
        if len(found) > 1:
            raise OutboundRefused(SEVERAL_WORKSPACES.format(provider=self._provider))
        return next(iter(found))

    def _channel_route(self, conversation_id: str, candidates: set[uuid.UUID]) -> uuid.UUID | None:
        """The channel connection for a channel without a route, among several *candidates*.

        It is the one connection that advertises ``conversation_list``, when
        it is one of the *candidates*. A conversation that is not a channel,
        such as a direct message, gets ``None``.
        """
        if self._operations is None or not self._is_channel(conversation_id):
            return None
        listing = self._operations.streams.connections(CONVERSATION_LIST, self._provider)
        return next(iter(listing)) if len(listing) == 1 and listing <= candidates else None

    async def _name_operation(self, connection_id: uuid.UUID, kind: str, payload: Any):
        """Run a list or a lookup; ``unsupported`` raises :class:`OutboundRefused`.

        In a rollout of the gateway, a lookup by name can go to a stream of
        an older replica, which advertises ``conversation_lookup`` but
        cannot find names.
        """
        try:
            return await self._perform(connection_id, kind, payload)
        except OperationFailed as error:
            if error.outcome == "unsupported":
                raise OutboundRefused(NAMES_UNAVAILABLE.format(provider=self._provider)) from error
            raise

    # ------------------------------------------------------------------ #
    #  Reading messages                                                    #
    # ------------------------------------------------------------------ #

    async def read_messages(
        self, target: str, *, limit: int = MAX_HISTORY_EVENTS, cursor: str = "",
    ) -> MessagesRead:
        """Read one page of the messages of *target* through ``history_read``.

        *target* is ``<conversation>[:<thread>]`` or ``#<name>[:<thread>]``,
        as for a send. A channel name is looked up also while the channel
        does not post to a conversation that the agent names
        (:meth:`_named_target`). Where the provider has message links,
        *target* can be the link of a message, which names the thread of
        that message. With a thread, the page holds the messages of the
        thread, else those of the conversation. The page holds at most
        *limit* messages, cut to 1 to :data:`MAX_HISTORY_EVENTS`, and
        *cursor* is the next cursor of the page before.

        The read goes on :meth:`_history_connection`. As a file read, it is
        sent again when its result is lost, and not after a failure. The
        gateway decides what the agent may read. Of the local channel lists,
        ``deny_channels`` applies: a conversation that it names is not read.
        ``allow_channels`` says where the agent posts and does not limit a
        read. Raises
        :class:`OutboundRefused` while the provider is switched off, for a
        target or a cursor that names nothing to read, for a conversation
        that the local deny list names, when no single
        connection reads messages, and when the gateway forbids the read,
        with the gateway's reason code. Other failures raise
        :class:`OperationFailed`, also a page that fails its checks
        (:func:`decode_history_page`). The events come back in time order,
        oldest first, whatever the order of the page.
        """
        conversation, thread = await self._history_target(target)
        if cursor and not valid_identifier(cursor):
            raise OutboundRefused("the cursor is not the cursor of an earlier page")
        connection = await self._history_connection(conversation)
        read = HistoryReadOperation(
            conversation=ConversationReference(id=conversation),
            thread=ThreadReference(id=thread) if thread else None,
            cursor=cursor,
            maximum_events=max(1, min(limit, MAX_HISTORY_EVENTS)),
            maximum_bytes=HISTORY_PAGE_BYTES,
        )
        target = f"{conversation}:{thread}" if thread else conversation
        try:
            data = await self._operations.read(connection, HISTORY_READ, read)
            page = decode_history_page(data, read, connection)
        except OperationFailed as error:
            if error.outcome != "forbidden":
                raise
            logger.info(
                "The gateway refused a %s read of %s (%s)",
                self._provider, target, error.reason_code or "no reason",
            )
            raise OutboundRefused(
                READ_FORBIDDEN.format(reason=error.reason_code or "no reason code"),
            ) from error
        except Rejected as error:
            logger.warning("Hosted %s history page of %s was refused: %s", self._provider, target, error)
            raise OperationFailed(HISTORY_READ, "unavailable", local=True, detail=error.detail) from None
        for event in page.events:
            for attachment in event.attachments:
                key = (connection, conversation, event.message.id, attachment.id)
                _remember(self._history_files, key, attachment, _HISTORY_FILES_MAX)
        # A conversation page comes newest first, so it is turned before the
        # sort, which keeps the messages of one instant in their order.
        events = page.events if thread else page.events[::-1]
        return MessagesRead(
            target=target,
            events=tuple(sorted(events, key=lambda event: event.occurred_at)),
            next_cursor=page.next_cursor,
        )

    async def read_file(
        self, target: str, message_id: str, file_id: str, session_id: str,
    ) -> tuple[Path, AttachmentReference]:
        """Save one file of a history message in the calling session's uploads."""
        if not valid_identifier(message_id) or not valid_identifier(file_id):
            raise OutboundRefused("use the message ID and file ID from read_channel_messages")
        conversation, thread = await self._history_target(target)
        connection = await self._history_connection(conversation)
        key = (connection, conversation, message_id, file_id)
        attachment = self._history_files.get(key) or AttachmentReference(id=file_id)
        size = attachment.size_bytes
        if size > MAX_FILE_BYTES:
            raise OutboundRefused(FILE_TOO_LARGE)
        origin = message_target(conversation, thread, message_id)
        try:
            data = await self._read_attachment(connection, origin, attachment, size or MAX_FILE_BYTES + 1)
        except OperationFailed as error:
            if error.outcome == "forbidden" and error.reason_code == "policy_denied":
                raise OutboundRefused(FILE_FORBIDDEN) from error
            if error.outcome == "forbidden":
                raise OutboundRefused("the channel gateway refused the file") from error
            if error.outcome == "unavailable" and error.reason_code == "not_found":
                raise OutboundRefused("the file or its message is gone") from error
            raise
        if len(data) > MAX_FILE_BYTES:
            raise OutboundRefused(FILE_TOO_LARGE)
        if size and len(data) != size:
            raise OperationFailed("file_read", "unavailable", local=True, detail="incomplete file")

        name, media_type = attachment.name, label_text(attachment.media_type)
        if not name or not media_type:
            fallback_name, fallback_type = identify_file(data)
            name = name or fallback_name
            media_type = media_type or fallback_type
        saved = AttachmentReference(
            id=file_id, name=safe_file_name(name, _SAVED_FILE_NAME), media_type=media_type, size_bytes=len(data),
        )
        path = await self._save_attachment(session_id, saved, data)
        if path is None:
            raise OSError("could not save the file in the session's uploads")
        return path, saved

    async def _history_target(self, target: str) -> tuple[str, str | None]:
        """Resolve the target of a message or file read and apply the local deny list."""
        if not self._switched_on():
            raise OutboundRefused(self._switched_off_reason())
        target = await self._message_target(target)
        conversation, thread = parse_target(target)
        deny = list(self._settings().deny_channels)
        if deny:
            # The allow list applies only to posts.
            gate = PatternGate("conversation", deny=deny)
            verdict = gate.check(self._identity(conversation, "", gate))
            if not verdict.allowed:
                logger.info("Hosted %s refused a read: %s", self._provider, verdict.reason)
                raise OutboundRefused(f"the conversation is denied by the {self._provider} channel policy")
        return conversation, thread

    async def _history_connection(self, conversation_id: str) -> uuid.UUID:
        """The connection that reads the messages of *conversation_id*.

        That is the connection of the conversation's latest accepted event
        when it advertises ``history_read``, else the only connection of the
        provider that advertises it, which may take a short wait for a
        stream. Raises :class:`OutboundRefused` when no connection
        advertises it, also on a gateway that does not read messages or that
        is not connected, and when more than one does.
        """
        if self._operations is None:
            raise OutboundRefused(HISTORY_UNAVAILABLE.format(provider=self._provider))
        known = self._connections.get(conversation_id)
        if known in self._operations.streams.connections(HISTORY_READ, self._provider):
            return known
        found = await self._operations.connections(HISTORY_READ, self._provider)
        if not found:
            raise OutboundRefused(HISTORY_UNAVAILABLE.format(provider=self._provider))
        if len(found) > 1:
            raise OutboundRefused(SEVERAL_READERS.format(provider=self._provider))
        return next(iter(found))

    async def _starts_session(
        self, message: InboundMessage, event: Event, behaviour: ConnectionBehaviour,
    ) -> bool:
        """Whether *message*, a reply or a reaction in a thread, is the first message of its session.

        The message gets its session first (:meth:`_landing_session`). The
        engine stores the message of a turn when the turn starts, so a
        session without messages has had no turn. A session is checked
        once: a reply that arrives before the turn of the first one starts
        is not the first message either.
        """
        if message.session_id is None:
            message.session_id = await self._landing_session(message, event, behaviour)
        if message.session_id in self._thread_checked:
            return False
        _remember(self._thread_checked, message.session_id, None, _TARGET_CACHE_MAX)
        return not await self.router.count_session_messages(message.session_id)

    def how_to_read(self, target: str) -> str:
        """The call of ``read_channel_messages`` that reads *target*, as words for a turn.

        Empty when the tool does not read the provider's messages, or when
        no connection of the provider advertises ``history_read`` now.
        """
        if (
            self._operations is None
            or not self._operations.streams.connections(HISTORY_READ, self._provider)
            or self._provider not in self._config().listing_channels
        ):
            return ""
        return f'call read_channel_messages with channel "{self._provider}" and target "{label_text(target)}"'

    def _thread_to_read(self, event: Event) -> str | None:
        """The target of the thread that the message of *event* replies in, or ``None``.

        A message with a thread whose ID is not its own ID is a reply. It
        gives the target only when a tool can read the thread
        (:meth:`_reads_threads`).
        """
        thread = event.thread
        if thread is None or thread.id in ("", event.message.id) or not self._reads_threads(event):
            return None
        return f"{event.conversation.id}:{thread.id}"

    def _reads_threads(self, event: Event) -> bool:
        """Whether a tool can read the threads of the conversation of *event*.

        The connection of the event advertises ``history_read``, and the
        provider is one whose messages the ``read_channel_messages`` tool
        reads: without that, no tool reads a thread.
        """
        return (
            self._operations is not None
            and event.connection_id in self._operations.streams.connections(HISTORY_READ, self._provider)
            and self._provider in self._config().listing_channels
        )

    # ------------------------------------------------------------------ #
    #  Connection knowledge                                                #
    # ------------------------------------------------------------------ #

    def connection_for(self, conversation_id: str) -> uuid.UUID | None:
        """The connection that the conversation's latest accepted event came on."""
        return self._connections.get(conversation_id)

    def remember_message(self, conversation_id: str, message_id: str, target: str, text: str) -> None:
        """Keep a message's target and a text snippet, for reactions to it."""
        snippet = (text or "")[:_SNIPPET_CHARS]
        if not snippet:
            return
        key = (conversation_id, message_id)
        self._message_cache[key] = (target, snippet, len(text) > _SNIPPET_CHARS)
        self._message_cache.move_to_end(key)
        while len(self._message_cache) > _MESSAGE_CACHE_MAX:
            self._message_cache.popitem(last=False)

    # ------------------------------------------------------------------ #
    #  Intake                                                              #
    # ------------------------------------------------------------------ #

    def can_accept(self) -> bool:
        """Whether the channel runs and has room for a turn.

        The provider's switch never stops intake: while it is off,
        :meth:`deliver` rejects the provider's events, and the reader
        continues with the events of the other providers. Intake stops
        while the engine drains: the gateway keeps the events, and the next
        start reads them.
        """
        return (
            self._running
            and len(self._inflight) < self._max_inflight
            and self.router.accepting_turns
        )

    async def deliver(self, event: Event) -> Disposition:
        """Dispatch one admitted event and say what happened to it.

        While the provider is switched off, each event is rejected, and the
        gateway removes it: a reload that switches the provider on does not
        bring it back. So is an event on a connection whose capabilities
        name another provider: it is not remembered, and its connection's
        behaviour does not apply. A reaction or an interaction of a person
        who is not a member of the agent is rejected too: such a person can
        only write messages.
        """
        if not self._switched_on():
            return Disposition.rejected("configuration_invalid", f"{self._provider} is switched off")
        if self._foreign(event.connection_id):
            return Disposition.rejected(
                "configuration_invalid", f"connection {event.connection_id} serves another provider",
            )
        purpose = event.admission.purpose
        if purpose == "invoke" and event.kind == "message":
            disposition = await self._invoke_message(event)
        elif purpose == "invoke" and event.kind in ("reaction_added", "interaction") and not _from_member(event):
            return Disposition.rejected("admission_rejected", f"the {event.kind} names no member of the agent")
        elif purpose == "invoke" and event.kind == "reaction_added":
            disposition = await self._invoke_reaction(event)
        elif purpose == "invoke" and event.kind == "interaction":
            disposition = await self._invoke_interaction(event)
        elif purpose == "invoke":
            return Disposition.rejected("admission_rejected", f"{event.kind} does not start a turn")
        elif event.kind == "message":
            disposition = await self._observe_message(event)
        else:
            return Disposition.rejected("admission_rejected", f"{event.kind} is not collected")
        if disposition.outcome == "accepted":
            self._note_connection(event)
        return disposition

    def _note_connection(self, event: Event) -> None:
        key = event.conversation.id
        self._connections[key] = event.connection_id
        self._connections.move_to_end(key)
        while len(self._connections) > _CONNECTION_CACHE_MAX:
            self._connections.popitem(last=False)

    def _target(self, event: Event, *, in_thread: bool = False) -> str:
        """The target of an event's message.

        The target is the message's thread, which a top-level message
        roots. A direct conversation of a provider whose direct
        conversations have no threads is one target, unless *in_thread*.
        """
        conversation = event.conversation
        if conversation.kind == "direct" and not (in_thread or self._spec.direct_threads):
            return conversation.id
        thread_id = event.thread.id if event.thread is not None else event.message.id
        return f"{conversation.id}:{thread_id}"

    async def _notification_session(self, event: Event) -> str | None:
        """The session that takes a message as a reply to a notification, or ``None``.

        The notification is the one that the event's ``reply_to`` names, in
        whichever conversation this provider delivered it. Without
        ``reply_to``, it is the one delivered as the root of the event's
        thread. The session that raised it must exist and must not be
        archived. A lookup that fails raises, and the reader takes the event
        again later.
        """
        if self._notifications is None:
            return None
        reply_to = event.reply_to.id if event.reply_to is not None else ""
        if reply_to:
            return await self._notifications.reply_session(channel=self._provider, message_id=reply_to)
        if event.thread is None:
            return None
        return await self._notifications.reply_session(
            channel=self._provider, message_id=event.thread.id, target=event.conversation.id,
        )

    async def _session_beside(self, event: Event, raised: str) -> str | None:
        """The session of a message under a notification card whose author is not a member.

        A member's reply under the card gives the thread's session key to
        *raised*, the session that raised the notification. The message goes
        on with the last session of its thread when that is another one, else
        with a new one. ``None`` leaves the choice to the turn: a
        conversation that is one target has no session of a card.
        """
        target = self._target(event)
        if ":" not in target:
            return None
        key = f"{self._provider}:{target}"
        last = await self.router.get_last_session(key)
        if last is not None and last != raised:
            return last
        return await self.router.create_session(
            key, source=self._provider,
            conversation_title=event.conversation.display_name if event.conversation.kind != "direct" else "",
        )

    async def _invoke_message(self, event: Event) -> Disposition:
        """Start a turn for a message that addresses the agent.

        A thread reply needs no local session: the agent also takes part in
        threads that it started with its own posts. A reply to a
        notification goes to the session that raised it (see
        :meth:`_notification_session`). Its target is its own thread, in a
        direct conversation too, so the answer goes to that thread, and the
        session gets the session key of the thread, not of the conversation.
        The reply of a person who is not a member of the agent does not go to
        that session (:meth:`_session_beside`).
        Any other reply in a thread goes on with the target of its thread,
        when a tool can read it (:meth:`_thread_to_read`): its turn names
        that target when the message is the first one of its session.
        """
        # The gateway built the body: its notes stay on a platform that gave
        # the key, and without one the body is defused (notes.from_platform).
        body = notes.from_platform(render_content(event.content))
        attachments = describe_attachments(event)
        text = f"{attachments}\n\n{body}" if attachments and body else attachments or body
        # A mention of the agent alone is a text: the person calls the agent,
        # in a thread to what stands there.
        if not text:
            return Disposition.rejected("admission_rejected", "the message carries no text")

        session_id = await self._notification_session(event)
        beside: str | None = None
        if session_id is not None and not _from_member(event):
            beside, session_id = await self._session_beside(event, session_id), None
        target = self._target(event, in_thread=session_id is not None)
        self.remember_message(event.conversation.id, event.message.id, target, text)
        self._note_turn_message(event, target)
        self._note_handled(event)
        metadata: dict[str, Any] = {
            "message_id": event.message.id,
            "author_id": event.author.id,
            "connection_id": str(event.connection_id),
        }
        # The text and the file names are the sender's words: the log gives
        # their sizes only.
        logger.info(
            "Hosted %s message in %s: %d characters, %d attachments",
            self._provider, target, len(body), len(event.attachments),
        )
        if session_id is not None:
            logger.info(
                "Hosted %s message in %s goes to session %s, which raised its notification",
                self._provider, target, session_id,
            )
        # The turn reads the attachments before it starts and puts them
        # before the text.
        return self._dispatch(InboundMessage(
            channel_name=self._provider,
            channel_key=f"{self._provider}:{target}",
            sender_id=target,
            text=body if event.attachments else text,
            session_id=session_id or beside,
            metadata=metadata,
            # Untrusted presentation text, for the origin of a new session.
            conversation_title=(
                event.conversation.display_name
                if event.conversation.kind != "direct" else ""
            ),
            # A reply that goes to the session of the agent's own
            # notification is written to the agent too.
            written_to_agent=written_to_agent(event) or session_id is not None,
            from_member=_from_member(event),
        ), event, attachments=bool(event.attachments), thread=(
            self._thread_to_read(event) if session_id is None else None
        ))

    async def _add_attachments(self, message: InboundMessage, event: Event, session_id: str) -> None:
        """Read the event's attachments into the message text and images.

        Each complete file is saved for *session_id*, the session of the
        turn (see :meth:`_save_attachment`).
        """
        async def read(attachment: AttachmentReference, length: int) -> bytes | None:
            try:
                return await self._read_attachment(event.connection_id, _origin(event), attachment, length)
            except OperationFailed as error:
                logger.warning(
                    "Hosted %s attachment %s was not read: %s", self._provider, attachment.id, _why(error),
                )
                return None

        context, blocks = await extract_attachments(
            event.attachments,
            read,
            functools.partial(self._save_attachment, session_id),
        )
        if context:
            message.text = f"{context}\n\n{message.text}" if message.text else context
        if blocks:
            message.metadata["images"] = blocks

    async def _landing_session(
        self, message: InboundMessage, event: Event, behaviour: ConnectionBehaviour,
    ) -> str:
        """The one session of the files and the turn of a message with attachments.

        A reply or a reaction in a thread that a tool can read gets its
        session here too, before its turn says whether it is the first
        message of the session.
        It is the session of the notification that the message replies to,
        while that session is open. When it closed while the message waited
        for its acknowledgement, the message goes on without it
        (:meth:`_retarget`). Else it is the session that the message
        continues however long it was idle (:meth:`_kept_session`). Else it
        is the session that the router gives the message now.
        """
        if message.session_id is not None:
            session = await self.router.get_session(message.session_id)
            if session is not None and session.get("status") != "archived":
                return message.session_id
            self._retarget(message, event)
        last = await self._kept_session(message, behaviour)
        if last is not None:
            return last
        return await self.router.session_for_message(message)

    async def _kept_session(self, message: InboundMessage, behaviour: ConnectionBehaviour) -> str | None:
        """The session that *message* continues however long it was idle, or ``None``.

        It is the last session of the message's session key, while that
        session exists and is not archived. A message or a reaction whose
        target has a thread always continues it: a thread keeps its session,
        whatever the session mode of its connection. A message of a
        conversation that is one target continues it when the connection
        keeps sessions. With ``None``, the router gives the message its
        session, which is a new one after the sticky period.
        """
        if not (behaviour.keeps_session or ":" in message.sender_id):
            return None
        return await self.router.get_last_session(message.channel_key)

    async def _read_attachment(
        self, connection: uuid.UUID, origin: MessageTarget, attachment: AttachmentReference, length: int,
    ) -> bytes:
        """Read up to *length* bytes of an attachment, raising OperationFailed on failure.

        One read brings at most one transfer, so the file is read in ranges
        of at most :data:`MAX_TRANSFER_BYTES` from its start. A range that
        brings fewer bytes than it asks for ends the file. When the event
        gives the size, *length* is not larger, so no range goes past it.
        A read names the attachment by its ID only: its name, type, and size
        stay here.
        """
        if self._operations is None or self._foreign(connection):
            raise OperationFailed("file_read", "unavailable", local=True)
        target = AttachmentTarget(origin=origin, attachment=AttachmentReference(id=attachment.id))
        ranges: list[bytes] = []
        offset = 0
        while offset < length:
            # The gateway refuses a range starting at EOF. For an unknown
            # size, overlap one byte so an exact transfer also has a valid tail.
            overlap = 1 if offset and not attachment.size_bytes else 0
            asked = min(MAX_TRANSFER_BYTES, length - offset + overlap)
            data = await self._operations.read(connection, "file_read", FileReadOperation(
                target=target, offset_bytes=offset - overlap, length_bytes=asked,
            ))
            if overlap and data[:1] != ranges[-1][-1:]:
                raise OperationFailed("file_read", "unavailable", local=True, detail="file changed during read")
            ranges.append(data[overlap:])
            offset += len(data) - overlap
            if len(data) < asked:
                break
        return b"".join(ranges)

    async def _save_attachment(
        self, session_id: str, attachment: AttachmentReference, data: bytes,
    ) -> Path | None:
        """Save an attachment that was read in the upload directory of *session_id*.

        As Telegram saves a file, it goes to
        ``<workspace>/.uploads/<session id>/`` and into ``uploaded_files``, so
        deleting the session deletes it. Archiving the session does not.
        The disk name is a random ID and the extension of the file's name:
        tools and their logs name the path, and the name is the sender's
        text. The record keeps the safe name. Returns the path, or ``None``
        when the save fails. A cancelled turn waits until the write and its
        record finish, so that no file stays on disk without the record that
        deletes it, and the channel's stop waits for them too.
        """
        from nerve.gateway.routes.files import session_upload_dir

        directory = session_upload_dir(session_id, self._config().workspace)
        if directory is None:
            logger.warning("Session id %r names no upload directory; not saving", session_id)
            return None
        file_id = uuid.uuid4().hex[:16]
        name = safe_file_name(attachment.name, _SAVED_FILE_NAME)
        extension = os.path.splitext(name)[1]
        path = directory / (file_id + (extension if _SAVED_EXTENSION.fullmatch(extension) else ""))
        media_type = (
            label_text(attachment.media_type) or mimetypes.guess_type(name)[0] or "application/octet-stream"
        )

        async def store() -> None:
            await asyncio.to_thread(write_saved_file, path, data)
            try:
                await self.router.engine.db.save_uploaded_file(
                    file_id=file_id,
                    session_id=session_id,
                    filename=name,
                    media_type=media_type,
                    file_type=(
                        "image" if media_type in IMAGE_EXT_TO_MIME.values()
                        else "pdf" if media_type == "application/pdf"
                        else "file"
                    ),
                    file_size=len(data),
                    disk_path=str(path),
                )
            except BaseException:
                # Unrecorded, nothing would ever delete it.
                path.unlink(missing_ok=True)
                raise

        saving = asyncio.ensure_future(store())
        try:
            await asyncio.shield(saving)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await asyncio.shield(saving)
            raise
        except Exception as error:  # noqa: BLE001 - the file keeps its metadata line
            # An OSError text can name the path.
            logger.warning(
                "Hosted %s attachment %s was not saved: %s",
                self._provider, attachment.id, getattr(error, "strerror", None) or type(error).__name__,
            )
            return None
        return path

    async def _invoke_interaction(self, event: Event) -> Disposition:
        """Answer a notification from a button press, then settle its card.

        The answer counts only in the conversation where the card was
        delivered. An answered card is replaced in the background, without
        buttons. A press that answers nothing gets a short notice, and the
        card stays as it is.
        """
        if not self.can_accept():
            return Disposition.deferred(f"{self._provider} takes no events now")
        interaction = event.interaction
        parsed = notification_answer(interaction.action_id, interaction.selections)
        if parsed is None:
            return Disposition.rejected("admission_rejected", "the interaction answers no notification")
        notification_id, answer = parsed
        actor = event.author.id if event.author is not None else ""
        key = (event.conversation.id, event.message.id)
        result: dict[str, Any] | None = None
        if self._notifications is not None:
            answerer = await self.router.actor_for_principal(
                event.admission.invoke.resolved_principal_id,
                display_name=_invoke_person_name(event),
            )
            try:
                result = await self._notifications.answer_delivered_notification(
                    notification_id, answer,
                    channel=self._provider, target=event.conversation.id, actor=actor,
                    answerer=answerer,
                )
            except Exception as error:  # noqa: BLE001 - the row is read again later
                logger.warning(
                    "Hosted %s answer to notification %s was not recorded: %s",
                    self._provider, notification_id, error,
                )
                return Disposition.deferred("the answer could not be recorded")
        if result:
            content = self._answered_card(event, key, answer, actor, result)
            self._notification_texts.pop(key, None)
            settle = self._settle_card(event, content)
        else:
            notice = "Already answered or expired." if self._notifications else "Service unavailable."
            settle = self._settle_card(event, _markdown(notice), response="acknowledge")
        task = asyncio.create_task(settle)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return Disposition.accepted()

    def _answered_card(
        self, event: Event, key: tuple[str, str], answer: str, actor: str, result: dict[str, Any],
    ) -> tuple[ContentPart, ...]:
        """The card text with its answer line, and who answered."""
        # The card is the agent's own post, and people read it: no ``(you)``.
        original = self._notification_texts.get(key) or render_content(_without_own_mention(event.content))
        snoozed = _snoozed_until(result)
        status = f"💤 Snoozed until {snoozed}, will resurface" if snoozed else answered_line(result, answer)
        limit = self._limits(event.connection_id).text_characters
        if original:
            original = truncate_text(original, max(1, limit - _STATUS_ROOM))
            status = f"{original}\n\n{status}"
        status = truncate_text(status, max(1, limit - _STATUS_ROOM // 2))
        if not actor:
            return _markdown(status)
        return _markdown(f"{status} (by ") + (
            ContentPart(kind="reference", reference=ContentReference(
                kind="mention", mention_kind="user", id=actor,
            )),
            ContentPart(kind="text", text=TextContent(format="markdown", body=")")),
        )

    async def _settle_card(
        self, event: Event, content: tuple[ContentPart, ...], response: str = "update",
    ) -> None:
        """Answer the press through the ``interaction`` operation.

        ``update`` replaces the card; ``acknowledge`` shows *content* as a
        short notice. When the provider no longer takes an update, the card
        is edited instead. An ambiguous update is not followed by an edit.
        """
        origin = _origin(event)
        try:
            await self._perform(event.connection_id, "interaction", InteractionOperation(
                target=InteractionTarget(origin=origin, interaction_id=event.interaction.id),
                response=response,
                content=content,
            ))
            return
        except OperationFailed as error:
            if error.outcome == "ambiguous" or response != "update":
                logger.warning("Hosted %s card %s failed: %s", self._provider, response, _why(error))
                return
            logger.info("Hosted %s card update failed (%s); editing the card", self._provider, _why(error))
        try:
            await self._perform(event.connection_id, "edit", EditOperation(target=origin, content=content))
        except OperationFailed as error:
            logger.warning("Hosted %s card edit failed: %s", self._provider, _why(error))

    async def _invoke_reaction(self, event: Event) -> Disposition:
        """Start a turn for a reaction on a message that the channel remembers.

        The turn has the target and the session key of that message. A
        message without a thread takes a reaction only in a direct
        conversation, where it roots its own thread when the direct
        conversations of the provider have threads, as a top-level message
        does (:meth:`_target`). The turn goes on with the target of the
        thread when a tool can read it (:meth:`_reads_threads`): it names
        that target when the reaction is the first message of its session.
        """
        cached = self._message_cache.get((event.conversation.id, event.message.id))
        if cached is None:
            return Disposition.rejected("not_found", "the reaction is on a message without context")
        target, snippet, cut = cached
        if ":" not in target:
            if event.conversation.kind != "direct":
                return Disposition.rejected("admission_rejected", "the reacted message has no thread")
            if self._spec.direct_threads:
                target = f"{target}:{event.message.id}"
        name = event.reaction.name
        label = f":{name.removeprefix('custom:')}:" if name.startswith("custom:") else name
        return self._dispatch(InboundMessage(
            channel_name=self._provider,
            channel_key=f"{self._provider}:{target}",
            sender_id=target,
            text=notes.reaction(label, snippet, cut=cut),
            metadata={},
            written_to_agent=False,
        ), event, thread=target if ":" in target and self._reads_threads(event) else None)

    def _dispatch(
        self, message: InboundMessage, event: Event, *, attachments: bool = False, thread: str | None = None,
    ) -> Disposition:
        """Start the turn as a task. Acceptance does not wait for the turn.

        The behaviour of the event's connection goes with the message. The
        task first resolves the event's person into the message's actor.
        With *attachments*, it also reads the event's attachments, after the
        reader has the acknowledgement of the event's row. *thread* is the
        target of the thread of a reply or a reaction, when a tool can read
        it.
        """
        if not self.can_accept():
            return Disposition.deferred(f"{self._provider} has {len(self._inflight)} turns starting")
        behaviour = self._behaviour(event)
        message.post_answer = behaviour.posts_answer
        acknowledged = asyncio.Event() if attachments else None
        task = asyncio.create_task(self._run_turn(message, event, behaviour, acknowledged, thread))
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)
        return Disposition.accepted(acknowledged)

    def _behaviour(self, event: Event) -> ConnectionBehaviour:
        """The behaviour that the event's connection announced, else the defaults."""
        capabilities = (
            self._operations.streams.capabilities_for(event.connection_id) if self._operations else None
        )
        return capabilities.behaviour if capabilities is not None else ConnectionBehaviour()

    async def _run_turn(
        self,
        message: InboundMessage,
        event: Event,
        behaviour: ConnectionBehaviour,
        acknowledged: asyncio.Event | None = None,
        thread: str | None = None,
    ) -> None:
        """Run the turn of one message.

        For a provider whose messages do not name their author
        (``names_authors``), :func:`author_note` comes first of what the
        person sent: the line that names the person who wrote the message or
        left the reaction, then the attachments that were read, then the
        text. So in a turn that joins the messages of several people, the
        files of each stand under its author. While the agent may post to a
        conversation that it names (``allow_outbound`` of the settings), the
        line also names the target of the message (:func:`target_words`).
        When the connection does not post answers, an ``unsent`` note
        (:func:`nerve.notes.unsent`) comes before the attachments that were
        read and the text. A reply to a notification goes to the session that raised it. A message with
        attachments (*acknowledged* is given) waits until the reader has the
        acknowledgement of the event's row, then gets its session once
        (:meth:`_landing_session`), and its files are saved for that session.
        A reply or a reaction in a thread that a tool can read (*thread* is
        its target) gets its session in the same way, and when it is the
        first message of that session, a ``thread`` note
        (:func:`nerve.notes.thread`) comes first of all, before the
        ``unsent`` note. Any other turn of a thread that got messages which
        its session was not given gets the note with their number in that
        place. The session gets the messages of the people who can address the
        agent: its members, and other people when the platform lets them write.
        It does not get what another session of the agent posts in the thread,
        nor the messages of bots and of everyone else. The number is for the
        agent's attention and not exact: the count of the gateway's delivery
        (``undelivered_thread_messages``) and the posts that other sessions
        made in the thread (:meth:`ChannelRouter.take_unseen_posts`). A message
        that has no session by then goes to the session that it continues
        however long it was idle (:meth:`_kept_session`), if it has one. When
        the session of the message closed after the check, the message goes
        once more, without it (:meth:`_retarget`): to the session that it then
        continues, else to the one that the router gives it.
        """
        try:
            person_name = _invoke_person_name(event)
            message.actor = await self.router.actor_for_principal(
                event.admission.invoke.resolved_principal_id,
                display_name=person_name,
            )
            if acknowledged is not None:
                await acknowledged.wait()
                message.session_id = await self._landing_session(message, event, behaviour)
                await self._add_attachments(message, event, message.session_id)
            if self._spec.names_authors:
                who = author_note(
                    event.author, (message.actor.display_name if message.actor else None) or person_name,
                    # The target is of use while the agent may post to a conversation that it names.
                    target_words(self._provider, message.sender_id) if self._settings().allow_outbound else "",
                    member=_from_member(event),
                )
                if who:
                    message.text = f"{who}\n{message.text}" if message.text else who
            if not behaviour.posts_answer:
                note = notes.unsent(behaviour.reply_tool)
                message.text = f"{note}\n\n{message.text}" if message.text else note
            # What the thread got since its last turn and its session was
            # not given: the messages that the gateway counted, and the
            # posts of other sessions, which the router counted.
            unseen = event.delivery.undelivered_thread_messages if event.delivery is not None else 0
            unseen += await self.router.take_unseen_posts(message.channel_key)
            if thread is not None and await self._starts_session(message, event, behaviour):
                # This note says that the turn lacks the earlier messages of
                # the thread, so it stands alone.
                note = notes.thread(self._provider, thread)
                message.text = f"{note}\n\n{message.text}" if message.text else note
            elif unseen > 0:
                # Without a tool that reads the thread, the note gives the
                # number alone.
                target = message.sender_id if self.how_to_read(message.sender_id) else ""
                note = notes.thread(self._provider, target, earlier=unseen)
                message.text = f"{note}\n\n{message.text}" if message.text else note
            if message.session_id is None:
                message.session_id = await self._kept_session(message, behaviour)
            if message.session_id is not None:
                try:
                    # A delete since the check leaves no row, and the router
                    # does not report that as a closed session.
                    if await self.router.get_session(message.session_id) is None:
                        raise SessionClosedError("deleted")
                    await self.router.handle_message(message)
                    return
                except SessionClosedError:
                    self._retarget(message, event)
                    message.session_id = await self._kept_session(message, behaviour)
            await self.router.handle_message(message)
        except asyncio.CancelledError:
            raise
        except NotAcceptingTurnsError:
            # When the turn posts its answer, the stream adapter already sent
            # the engine's error event.
            logger.info("Draining: refused a hosted %s turn for %s", self._provider, message.sender_id)
        except Exception as error:  # noqa: BLE001 - one turn must not stop intake
            logger.error(
                "Agent error for hosted %s target %s: %s",
                self._provider, message.sender_id, error, exc_info=True,
            )

    def _note_turn_message(self, event: Event, target: str) -> None:
        """Keep where a turn's message is, for its reactions and typing mark."""
        key = (event.conversation.id, event.message.id)
        _remember(self._targets, key, (event.connection_id, _origin(event)), _TARGET_CACHE_MAX)
        _remember(self._last_inbound, target, key, _TARGET_CACHE_MAX)

    def _retarget(self, message: InboundMessage, event: Event) -> None:
        """Move a message whose session closed to where a message without a notification goes.

        The message gets the session key and the target of its conversation
        or thread, and no session. A later reaction to it goes there too.
        It is written to the agent only as its event says
        (:func:`written_to_agent`): the session of a notification does not
        take it any more. A reaction has the session key and the target of
        the message that it is on, and keeps them: it only loses the session.
        """
        if event.kind != "message":
            message.session_id = None
            return
        message.written_to_agent = written_to_agent(event)
        target = self._target(event)
        logger.info(
            "Hosted %s: session %s closed before the turn of its message ran; "
            "the message goes to %s without it",
            self._provider, message.session_id, target,
        )
        key = (event.conversation.id, event.message.id)
        message.channel_key, message.sender_id, message.session_id = f"{self._provider}:{target}", target, None
        if key in self._message_cache:
            self._message_cache[key] = (target, *self._message_cache[key][1:])
        self._note_turn_message(event, target)

    def _note_handled(self, event: Event) -> None:
        key = (event.connection_id, event.conversation.id, event.message.id)
        self._handled[key] = None
        self._handled.move_to_end(key)
        while len(self._handled) > _HANDLED_CACHE_MAX:
            self._handled.popitem(last=False)

    # ------------------------------------------------------------------ #
    #  Observation                                                         #
    # ------------------------------------------------------------------ #

    def _source(self) -> ChannelSourceConfig | None:
        return self._settings().source

    def _identity(self, id_: str, display_name: str, gate: PatternGate) -> Identity:
        """An identity whose display name can deny but never grant.

        A name-based rule can only be checked against a display name, so an
        identity without one cannot clear a deny list that names people or
        rooms by name.
        """
        names_needed = needs_name_resolution(
            PatternGate(gate.label, deny=gate.deny), is_id=self._is_id,
        )
        return Identity(
            id=id_,
            self_set_names=(display_name,) if display_name else (),
            complete=bool(display_name) or not names_needed,
        )

    async def _observe_message(self, event: Event) -> Disposition:
        source = self._source()
        if source is None:
            return Disposition.rejected("policy_denied", "the channel has no source settings")
        if event.conversation.kind != "channel":
            return Disposition.rejected("policy_denied", "private conversations are never collected")
        handled = (event.connection_id, event.conversation.id, event.message.id) in self._handled
        if handled and not source.include_handled_messages:
            return Disposition.rejected("policy_denied", "the message started a turn")
        policy = ObservationPolicy(
            enabled=source.enabled,
            conversations=PatternGate(
                "conversation",
                allow=list(source.allow_conversations),
                deny=list(source.deny_conversations),
            ),
            senders=PatternGate(
                "sender",
                allow=list(source.allow_senders),
                deny=list(source.deny_senders),
            ),
            gateway_grant=source.gateway_grant,
        )
        author = event.author
        verdict = policy.check(
            self._identity(
                event.conversation.id, event.conversation.display_name, policy.conversations,
            ),
            self._identity(
                author.id if author else "", author.display_name if author else "", policy.senders,
            ),
        )
        if not verdict.allowed:
            return Disposition.rejected("policy_denied", verdict.reason)

        # The record's text is put together as the text of a turn is: the
        # body is the gateway's (notes.from_platform), and the names of the
        # files in front of it are defused. OBSERVED_TEXT_COMPOSED says so
        # to the tool that shows the record.
        text = notes.from_platform(render_content(event.content))
        attachments = describe_attachments(event)
        if attachments:
            text = f"{attachments}\n\n{text}" if text else attachments
        # A mention of the agent alone says nothing to a reader of the inbox.
        if not attachments and not render_content(_without_own_mention(event.content)):
            return Disposition.rejected("admission_rejected", "the message carries no text")

        thread_id = event.thread.id if event.thread is not None else ""
        person = _linked_person(event)
        observed = ObservedMessage(
            channel_name=self._provider,
            channel_key=f"{self._provider}:{self._target(event)}",
            conversation_id=event.conversation.id,
            sender_id=author.id if author else "",
            text=text,
            message_id=event.message.id,
            timestamp=event.occurred_at.astimezone(timezone.utc).isoformat(),
            conversation_title=event.conversation.display_name,
            sender_name=author.display_name if author else "",
            principal_id=str(person.id) if person else "",
            principal_name=person.display_name if person else "",
            metadata={
                "thread_ts": thread_id,
                "connection_id": str(event.connection_id),
                OBSERVED_TEXT_COMPOSED: "1",
            },
        )
        config = self._config()
        stored = await self.router.observe(
            observed,
            ttl_days=config.sync.message_ttl_days,
            max_stored_messages=source.max_stored_messages,
        )
        if not stored:
            return Disposition.deferred("the observation could not be stored")
        return Disposition.accepted()


__all__ = [
    "HostedChannel",
    "MessagesRead",
    "author_note",
    "describe_attachments",
    "describe_author",
    "render_content",
    "written_to_agent",
]

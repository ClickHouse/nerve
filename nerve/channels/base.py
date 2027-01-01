"""Base channel interface and data models.

Channels are the interfaces through which users interact with Nerve:
Telegram, Web UI, Discord, etc. Each channel implements the transport
layer and declares its capabilities; the ChannelRouter handles session
management and message dispatch.
"""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from enum import Flag, auto
from typing import Any

from nerve.channels.access import Decision
from nerve.identity import Actor


class ChannelCapability(Flag):
    """Capabilities a channel can declare.

    The router checks these before calling optional methods — a channel
    that does not declare STREAMING will never have send_placeholder()
    or edit_message() called.
    """

    SEND_TEXT = auto()          # Can send plain text messages
    STREAMING = auto()          # Supports incremental updates (edit-in-place or chunked)
    MARKDOWN = auto()           # Renders markdown natively
    INTERACTIVE = auto()        # Can route interactive tool responses back (AskUserQuestion, etc.)
    TYPING_INDICATOR = auto()   # Can show "typing…" status
    REACTIONS = auto()          # Can set emoji reactions on messages
    SEND_FILES = auto()         # Can deliver files / documents as attachments
    ALSO_TO_CHANNEL = auto()    # Can show a reply in a thread in the thread's channel as well
    SEND_IMAGES = auto()        # Can deliver images inline (not as document attachments)


@dataclass(frozen=True)
class ChannelConstraints:
    """Concrete constraints for a channel.

    Channels override these to declare platform-specific limits.
    """

    max_message_length: int = 0         # 0 = unlimited
    min_edit_interval: float = 0.0      # Minimum seconds between edits (rate limit)
    supports_message_edit: bool = False  # Can edit previously sent messages


@dataclass
class InboundMessage:
    """A message received from a channel, normalized for the router.

    ``actor`` is the person who wrote the message, and the router runs the
    turn as that person. A self-hosted channel has no mapping from a provider
    user to a person, so it leaves ``actor`` empty. A hosted channel sets the
    person that the channel gateway resolved.

    ``post_answer`` tells the router to show the turn in the channel. When it
    is ``False``, the router sends nothing to the channel for the turn: no
    typing indicator, no streamed or final answer, and no error message. The
    answer stays in the session, and the agent can answer with a tool.

    ``written_to_agent`` says that the message is written to the agent: a
    direct message, a message that mentions it, or a reply to one of its
    notifications that goes to the session that raised it. A channel can
    set it to ``False`` for a message that starts a turn without that. The
    Slack channels do, for a reply in a thread that does not mention the
    agent, and for a reaction. A turn in which no message is written to the
    agent often needs no answer. The router does not show the answer of such
    a turn while the agent writes it, where the channel streams answers: it
    posts no placeholder, and the answer is one message when the turn ends.
    It also adds an ``unaddressed`` note (:mod:`nerve.notes`) to the model's
    input of the turn.

    ``from_member`` is ``False`` for a message of a person who is not a
    member of the agent. Only a hosted channel knows that. The text of a turn
    in which every message is from such a person starts with the note
    ``written by no member of this agent``
    (:func:`nerve.notes.written_by_no_member`). The field has no effect for a
    channel that does not build its text from notes
    (:attr:`BaseChannel.composes_notes`): the engine would defuse the note
    with the text.
    """

    channel_name: str                               # "telegram", "web", "discord"
    channel_key: str                                # "telegram:12345", "web:default"
    sender_id: str                                  # User identifier within the channel
    text: str                                       # The message content
    session_id: str | None = None                   # Explicit session override (web sends this)
    metadata: dict[str, Any] = field(default_factory=dict)
    actor: Actor | None = None
    conversation_title: str = ""                    # "general"; "" when unknown or direct
    post_answer: bool = True
    written_to_agent: bool = True
    from_member: bool = True


@dataclass
class OutboundMessage:
    """A message to send to a channel target."""

    target: str                                     # Channel-specific target (chat_id, client_id)
    text: str
    session_id: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    sent_ids: list[str] = field(default_factory=list)  # IDs of the posts, in send order when available
    # The target that replies in the message's thread use. A channel with
    # threads sets it when the first part of the message is posted, so it is
    # known also when a later part fails.
    thread_target: str | None = None
    # Show the message, a reply in a thread, in the thread's channel as well.
    # Only a channel that declares ChannelCapability.ALSO_TO_CHANNEL gets a
    # message with it, and it refuses a target that names no thread. Of a
    # message that is posted in several parts, the first part is shown.
    also_to_channel: bool = False


#: A key of :attr:`ObservedMessage.metadata`. A channel sets it to ``"1"``
#: when it put ``text`` together as it puts the text of a turn together:
#: what somebody else wrote is defused, and what the gateway of a hosting
#: platform built is as :func:`nerve.notes.from_platform` leaves it. A tool
#: that shows the record then takes its text as it is and defuses its other
#: fields. Without the key the whole record is defused.
OBSERVED_TEXT_COMPOSED = "text_composed"


@dataclass
class ObservedMessage:
    """A message a channel collected for the source inbox.

    Not an :class:`InboundMessage`: nothing here starts an agent turn. It is
    a record headed for the source inbox, where the existing consumer tools
    and cron gates can act on it — so the fields are the ones a reader needs
    to make sense of a line of chat, not the ones the router needs to route.

    Names are left empty when unresolved. Collection runs on the dispatch
    path and a display name costs an API call, so the channel buffers raw IDs
    and a reader resolves them later — or does not, if nothing asked.

    ``principal_id`` and ``principal_name`` name the tenant person that a
    channel gateway linked to the sender. They are attribution only: nothing
    authorizes with them, and the sender rules match only ``sender_id`` and
    ``sender_name``. A self-hosted channel leaves them empty.
    """

    channel_name: str                               # "slack", "telegram"
    channel_key: str                                # "slack:C0123ABCD:1700000000.000100"
    conversation_id: str                            # "C0123ABCD"
    sender_id: str                                  # "U0456DEFG"
    text: str
    message_id: str                                 # transport-native id (Slack ts)
    timestamp: str                                  # ISO 8601
    conversation_title: str = ""                    # "" until resolved
    sender_name: str = ""                           # "" until resolved
    principal_id: str = ""                          # "" when no person is linked
    principal_name: str = ""                        # "" when no person or name
    metadata: dict[str, Any] = field(default_factory=dict)


# Why a message that is also for the channel is refused when its target
# names no thread. It is fit for the agent.
ALSO_TO_CHANNEL_NEEDS_THREAD = (
    "also_to_channel needs a target that names a thread: it shows a thread reply in the channel as well"
)


class OutboundRefused(Exception):
    """The transport refused a message by policy after the channel allowed it.

    A channel whose policy is decided outside Nerve, for example by a channel
    gateway, raises it from :meth:`BaseChannel.send`, and from
    :meth:`BaseChannel.resolve_target` for a target that names nothing that
    the channel can address. The router reports it as a refusal, not as a
    transport failure. ``reason`` is fit for the agent.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class DeliveryUnconfirmed(Exception):
    """The transport may have delivered a message but did not confirm it.

    A timeout or a dropped connection after the request went out: the
    message can be in the chat already. The caller must not send it again
    another way, which could deliver it twice. ``reason`` is fit for the
    agent.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class BaseChannel(abc.ABC):
    """Abstract base for all communication channels.

    Channels own their transport (Telegram bot, Discord gateway, WebSocket, etc.)
    and translate between transport-native messages and InboundMessage/OutboundMessage.

    Session management is NOT the channel's responsibility — that is handled by
    ChannelRouter. Channels should never call engine.run() or engine.sessions.*
    directly.
    """

    #: Whether the text of the channel's messages is built from notes
    #: (:mod:`nerve.notes`), with the words of people in it defused already.
    #: ``False``: the text is the words of a person with plain lines of the
    #: channel around them, and the engine defuses it whole.
    composes_notes: bool = False

    @property
    @abc.abstractmethod
    def name(self) -> str:
        """Channel identifier (e.g., 'telegram', 'web', 'discord')."""
        ...

    @property
    @abc.abstractmethod
    def capabilities(self) -> ChannelCapability:
        """Declare what this channel supports."""
        ...

    @property
    def constraints(self) -> ChannelConstraints:
        """Channel-specific constraints. Override for non-default values."""
        return ChannelConstraints()

    @abc.abstractmethod
    async def start(self) -> None:
        """Start the channel transport (connect, listen, poll, etc.)."""
        ...

    @abc.abstractmethod
    async def stop(self) -> None:
        """Stop the channel gracefully."""
        ...

    @abc.abstractmethod
    async def send(self, message: OutboundMessage) -> str | None:
        """Send a complete message to a target.

        Returns the target that replies in the message's thread use, when
        the channel knows it.
        """
        ...

    def how_to_read(self, target: str) -> str:
        """The tool call that reads the messages of *target*, as words for a turn.

        It completes a sentence such as "To read them, ...". Empty when no
        tool reads the messages of this channel, which is the default. The
        posts that other sessions make in a thread are counted for the
        thread's session only where a tool reads them.
        """
        return ""

    def format_response(self, text: str) -> str:
        """Format agent response for this channel. Override for channel-specific formatting."""
        return text

    # ------------------------------------------------------------------ #
    #  Optional: streaming support                                         #
    #  Only called if channel declares ChannelCapability.STREAMING.        #
    # ------------------------------------------------------------------ #

    async def send_placeholder(self, target: str, session_id: str) -> str | None:
        """Send a placeholder message for streaming updates.

        Returns a message_id that can be passed to edit_message(), or None.
        Only called if channel declares STREAMING capability.
        """
        return None

    async def edit_message(
        self, target: str, message_id: str, text: str,
        *, throttle: bool = False,
    ) -> None:
        """Edit a previously sent message (for streaming).

        ``throttle`` marks an edit the caller can afford to lose, so a
        channel may drop it to stay inside a per-conversation rate limit.
        A final or recovery edit leaves it False and always goes out.

        Only called if channel declares STREAMING capability and
        constraints.supports_message_edit is True.
        """

    async def remove_message(self, target: str, message_id: str) -> None:
        """Remove one of the agent's posts or raise a refusal or transport error."""
        raise OutboundRefused("this channel cannot delete messages")

    async def delete_message(self, target: str, message_id: str) -> None:
        """Delete a previously sent message.

        Used by StreamAdapter to remove the streaming placeholder after
        sending the final message as a new message (to trigger notifications).
        Only called if channel declares STREAMING capability and
        constraints.supports_message_edit is True.
        """

    # ------------------------------------------------------------------ #
    #  Optional: typing indicator                                          #
    #  Only called if channel declares ChannelCapability.TYPING_INDICATOR. #
    # ------------------------------------------------------------------ #

    async def send_typing(self, target: str) -> None:
        """Show typing indicator.

        Only called if channel declares TYPING_INDICATOR capability.
        """

    async def send_done(self, target: str, message_id: str) -> None:
        """Mark *message_id*, the message that a completed turn answered.

        A failed or stopped turn gets no mark. Only called if channel
        declares TYPING_INDICATOR capability.
        """

    # ------------------------------------------------------------------ #
    #  Optional: reactions support                                          #
    #  Only called if channel declares ChannelCapability.REACTIONS.         #
    # ------------------------------------------------------------------ #

    async def set_reaction(self, target: str, message_id: int, emoji: str) -> None:
        """Set an emoji reaction on a message.

        Only called if channel declares REACTIONS capability.
        """

    # ------------------------------------------------------------------ #
    #  Optional: interactive tool support                                   #
    #  Only called if channel declares ChannelCapability.INTERACTIVE.       #
    # ------------------------------------------------------------------ #

    async def send_interaction(
        self,
        target: str,
        session_id: str,
        interaction_id: str,
        interaction_type: str,
        tool_name: str,
        tool_input: dict[str, Any],
    ) -> None:
        """Send an interactive tool prompt to the user.

        Only called if channel declares INTERACTIVE capability.
        For Telegram, this could render as inline keyboard buttons.
        For Web, this is a JSON event over WebSocket.
        """

    # ------------------------------------------------------------------ #
    #  Optional: addressed delivery                                         #
    # ------------------------------------------------------------------ #

    async def resolve_target(self, target: str) -> str:
        """The target in the channel's own addressing, for a target that the caller names.

        The router calls it before :meth:`authorize_outbound`, which then
        checks the target that this returns. A channel that can find a
        conversation by its name overrides it, and raises
        :class:`OutboundRefused` when the name does not give exactly one
        conversation. The default returns *target* as it is.
        """
        return target

    async def authorize_outbound(self, target: str) -> Decision:
        """Whether an agent may send an unsolicited message to *target*.

        Addressed delivery is the one path where the destination comes from
        the agent rather than from a person who wrote in first, so the write
        policy belongs to the channel that knows what a target means. The
        router asks; the channel decides.

        Refusing by default matches :meth:`send_file`, which declines rather
        than infer a destination. A channel opts in by overriding this.
        """
        return Decision(False, f"{self.name} does not accept addressed delivery")

    # ------------------------------------------------------------------ #
    #  Optional: file delivery                                              #
    #  Only called if channel declares ChannelCapability.SEND_FILES.        #
    # ------------------------------------------------------------------ #

    async def send_file(
        self, target: str, file_path: str, *, session_id: str | None = None,
    ) -> bool:
        """Deliver a file to a target as a downloadable attachment.

        ``session_id`` is the session that sends the file, for channels
        that track which session produced a message.

        Returns True on successful delivery, False if the channel
        cannot deliver the file (size limits, missing transport, etc.).
        Only called if channel declares SEND_FILES capability.
        """
        return False

    # ------------------------------------------------------------------ #
    #  Optional: image delivery                                            #
    #  Only called if channel declares ChannelCapability.SEND_IMAGES.      #
    # ------------------------------------------------------------------ #

    async def send_image(
        self, target: str, *, file_path: str = "", url: str = "", caption: str = "",
        session_id: str | None = None,
    ) -> bool:
        """Deliver an image inline to a target.

        Exactly one of *file_path* or *url* must be provided.
        Returns True on successful delivery, False otherwise.
        Only called if channel declares SEND_IMAGES capability.
        """
        return False

"""Channel router — centralized session management and message dispatch.

Sits between channels and the agent engine. Channels send InboundMessages
to the router; the router resolves sessions, sets up streaming and runs
the agent. The engine gives the stream the events of the message's own run.

Replaces the duplicated session management logic that was previously
spread across TelegramChannel and the WebSocket handler in gateway/server.py.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import sqlite3
import uuid
from dataclasses import asdict, replace
from typing import Any, TYPE_CHECKING

from nerve.agent.engine import SessionClosedError, turn_options
from nerve.agent.interactive import get_handler
from nerve.agent.streaming import TurnListener
from nerve.channels.access import Decision
from nerve.channels.base import (
    NO_REPLY_NOTE,
    BaseChannel,
    ChannelCapability,
    InboundMessage,
    ObservedMessage,
    OutboundMessage,
    OutboundRefused,
)
from nerve.channels.session_events import TurnFinished, TurnStarted
from nerve.channels.stream_adapter import StreamAdapter
from nerve.db.accounts import ActorKindConflict
from nerve.db.observations import DEFAULT_MAX_ROWS
from nerve.gateway.auth import is_external_mode
from nerve.identity import ACTOR_KIND_HUMAN, UNATTRIBUTED, Actor, actor_id_of
from nerve.session_origin import channel_origin

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine

logger = logging.getLogger(__name__)


def turn_stop_note(result: dict[str, Any], session_id: str) -> str | None:
    """What a channel answers when ``/stop`` could not stop the turn, or
    ``None`` when it stopped one (``stopped`` / ``killed``) or nothing ran.

    ``/stop`` stops the turn only. A runtime that cannot spare background
    agents is never told to stop (``needs_confirmation``): the answer says
    so instead of "nothing running". A turn that did not end within the
    graceful wait while agents run is left running (``not_stopped``).
    """
    outcome = result.get("turn")
    if outcome == "needs_confirmation":
        n = len(result.get("would_end") or [])
        agents = "1 background agent" if n == 1 else f"{n} background agents"
        return (
            f"Couldn't stop `{session_id}` without stopping its {agents}. "
            f"Stop {'it' if n == 1 else 'them'} from the web UI."
        )
    if outcome == "not_stopped":
        return (
            f"`{session_id}` didn't stop within 5 s. Force stop it from the "
            "web UI; that also ends its background agents."
        )
    return None


def _turns_by_conversation(
    pending: list[tuple[InboundMessage, asyncio.Future[str]]],
) -> list[list[tuple[InboundMessage, asyncio.Future[str]]]]:
    """Split pending messages into consecutive runs from one actor in one
    conversation, in arrival order.

    A conversation is the channel of a message and its reply target
    (``sender_id``). Messages without an actor count as one actor.
    """
    runs = itertools.groupby(
        pending,
        key=lambda item: (
            actor_id_of(item[0].actor), item[0].channel_name, item[0].sender_id,
        ),
    )
    return [list(run) for _, run in runs]


def _message_id(msg: InboundMessage) -> str | None:
    """The provider message ID of *msg*, or ``None`` (a reaction event has none)."""
    message_id = msg.metadata.get("message_id") if msg.metadata else None
    return None if message_id is None else str(message_id)


def _turn_note(post_answer: bool, written_to_agent: bool) -> str | None:
    """The note for the model's input of a turn: how to keep the turn's
    answer out of the conversation. A turn has it when it posts its answer
    and none of its messages is written to the agent."""
    return NO_REPLY_NOTE if post_answer and not written_to_agent else None


class ChannelRouter:
    """Central message router between channels and the agent engine.

    Responsibilities:
    - Channel registry (replaces engine._channels)
    - Session resolution for inbound messages
    - StreamAdapter creation per channel capability, as the listener of
      the turn's run
    - Interactive tool answer routing
    - Cron output delivery
    """

    def __init__(self, engine: AgentEngine):
        self.engine = engine
        self._channels: dict[str, BaseChannel] = {}
        # Per-session inbound message context (for reaction support)
        # Maps session_id -> {channel_name, target, message_id}
        self._message_context: dict[str, dict[str, Any]] = {}
        # Per-session locks and pending queues for message batching.
        # Messages arriving while a session is busy are queued and
        # processed as a single combined turn once the current run ends.
        self._session_locks: dict[str, asyncio.Lock] = {}
        self._pending_batches: dict[
            str, list[tuple[InboundMessage, asyncio.Future[str]]]
        ] = {}
        # Per-channel-key locks: the messages of one conversation resolve
        # their session and join its queue one at a time.
        self._resolution_locks: dict[str, asyncio.Lock] = {}

    # ------------------------------------------------------------------ #
    #  Channel registry                                                    #
    # ------------------------------------------------------------------ #

    def register(self, channel: BaseChannel) -> None:
        """Register a channel."""
        self._channels[channel.name] = channel
        logger.info(
            "Registered channel: %s (capabilities: %s)",
            channel.name, channel.capabilities,
        )

    def unregister(self, channel: BaseChannel) -> bool:
        """Remove *channel* only if it is still the registered instance."""
        if self._channels.get(channel.name) is not channel:
            return False
        del self._channels[channel.name]
        logger.info("Unregistered channel: %s", channel.name)
        return True

    def get_channel(self, name: str) -> BaseChannel | None:
        """Get a registered channel by name."""
        return self._channels.get(name)

    @property
    def channels(self) -> dict[str, BaseChannel]:
        """All registered channels (read-only view)."""
        return dict(self._channels)

    # ------------------------------------------------------------------ #
    #  Inbound: channel → engine                                           #
    # ------------------------------------------------------------------ #

    @property
    def accepting_turns(self) -> bool:
        """False while the engine drains. handle_message then refuses the turn."""
        return self.engine.accepting_turns

    async def actor_for_principal(
        self, principal_id: uuid.UUID, display_name: str | None = None,
    ) -> Actor | None:
        """The person that a channel gateway resolved for an event, or ``None``.

        Only external mode has gateway principals: in local mode, the ID names
        no local person. Adds the ``actor_refs`` row when it is absent, before
        the turn writes anything that refers to it, and keeps the display name
        that a web request stored. *display_name*, the name that the event
        gives the person, is written only when the row has no name. The nil
        UUID, the system actor's ID, the ID of an actor that is not a person
        (another agent), and a failed write give ``None``: the event then has
        no actor.
        """
        if not is_external_mode():
            return None
        if principal_id.int == 0:
            logger.warning("A channel event names no person, so it has no actor")
            return None
        actor_id = str(principal_id)
        try:
            stored_name = await self.engine.db.ensure_external_actor(actor_id, display_name)
        except sqlite3.IntegrityError:
            # A schema trigger refuses the system actor's ID.
            logger.warning(
                "A channel event names the system actor as its person, so it has no actor",
            )
            return None
        except ActorKindConflict:
            # Another agent's ID never acts as a person.
            logger.warning(
                "A channel event names an actor that is not a person, so it has no actor",
            )
            return None
        except Exception as e:
            logger.warning(
                "The person of a channel event was not resolved, so it has no actor: %s", e,
            )
            return None
        return Actor(
            actor_id=actor_id,
            kind=ACTOR_KIND_HUMAN,
            account_id=None,
            display_name=stored_name,
        )

    # Debounce window (seconds) for collecting simultaneous messages
    # (e.g. forwarded messages, rapid-fire sends) into a single batch.
    BATCH_DEBOUNCE = 0.60

    async def handle_message(self, msg: InboundMessage) -> str:
        """Process an inbound user message.

        Messages for the same session are always queued first.  A short
        debounce window collects simultaneous messages (e.g. forwarded
        messages or rapid-fire sends) so they are processed as a single
        batched turn.  Messages that arrive while the engine is busy are
        queued for the next batch.

        A turn runs as one actor in one conversation (a channel and a reply
        target). When a batch holds messages from more than one actor or
        conversation, each consecutive run of messages from one actor in one
        conversation is a separate turn, in arrival order. Each turn runs
        with the channel of its own messages and answers in its own
        conversation. A turn whose channel was unregistered while its
        messages waited fails, and the other turns run.

        A turn whose messages do not ask to post their answer
        (``post_answer``) sends nothing to the channel: no typing
        indicator, no streamed or final answer, and no error message.
        A turn in which no message is written to the agent
        (``written_to_agent``) posts its answer as one message when the
        turn ends, and the model's input of the turn has
        :data:`~nerve.channels.base.NO_REPLY_NOTE` after the message.

        The messages of one channel key resolve their session one at a
        time, in arrival order. Simultaneous first messages of a
        conversation thus share the session that the first one creates.

        Called by channel implementations when they receive a user message.

        A message that the channel's session takes, but that run() refuses
        because the session was archived meanwhile, is sent again once: the
        channel then gets a new session, as after the sticky period.
        """
        try:
            return await self._handle_message(msg)
        except SessionClosedError as exc:
            if msg.session_id or exc.reason != "archived":
                raise
            logger.info(
                "Channel %s: session archived before the message ran; "
                "sending it to a new session", msg.channel_key,
            )
            return await self._handle_message(msg)

    async def _handle_message(self, msg: InboundMessage) -> str:
        """:meth:`handle_message` for one session resolution."""
        if not self._channels.get(msg.channel_name):
            raise ValueError(f"Unknown channel: {msg.channel_name}")

        future: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        async with self._resolution_locks.setdefault(msg.channel_key, asyncio.Lock()):
            # Resolve session
            if msg.session_id:
                session_id = msg.session_id
                await self.engine.sessions.set_active_session(
                    msg.channel_key, session_id,
                )
            else:
                session_id = await self._active_session(msg)

            # Queue the message; a Future carries the result back to the caller.
            self._pending_batches.setdefault(session_id, []).append(
                (msg, future),
            )

        # If the session is already busy, the message is queued —
        # the driver coroutine will include it in the next batch.
        lock = self._session_locks.setdefault(session_id, asyncio.Lock())
        if lock.locked():
            return await future

        # We're the driver — acquire the lock and process batches.
        async with lock:
            # Short debounce to collect simultaneous messages.
            await asyncio.sleep(self.BATCH_DEBOUNCE)

            while pending := self._pending_batches.pop(session_id, None):
                for turn in _turns_by_conversation(pending):
                    try:
                        # The channel of the turn's own messages, as
                        # registered when the turn starts.
                        channel_name = turn[0][0].channel_name
                        channel = self._channels.get(channel_name)
                        if not channel:
                            raise ValueError(f"Unknown channel: {channel_name}")
                        if len(turn) == 1:
                            response = await self._run_single(
                                channel, turn[0][0], session_id,
                            )
                        else:
                            response = await self._run_batch(
                                channel, turn, session_id,
                            )
                    except asyncio.CancelledError:
                        for _, fut in pending:
                            if not fut.done():
                                fut.cancel()
                        self._cancel_pending(session_id)
                        raise
                    except Exception as exc:
                        for _, fut in turn:
                            if not fut.done():
                                fut.set_exception(exc)
                    else:
                        for _, fut in turn:
                            if not fut.done():
                                fut.set_result(response)

        return await future

    async def session_for_message(self, msg: InboundMessage) -> str:
        """The session that :meth:`handle_message` gives *msg* now.

        It is the message's own session, else the channel's active session.
        When the channel has no session in its sticky period, this call
        creates one with the message's actor and conversation title, as
        :meth:`handle_message` does, under the same lock. A message of the
        channel then gets that session while it stays in its sticky period.
        A channel uses it to save files in the session's upload directory
        before the message is handled.
        """
        if msg.session_id:
            return msg.session_id
        async with self._resolution_locks.setdefault(msg.channel_key, asyncio.Lock()):
            return await self._active_session(msg)

    async def _active_session(self, msg: InboundMessage) -> str:
        """The channel's session for *msg*, created when none is in its sticky period."""
        return await self.engine.sessions.get_active_session(
            msg.channel_key, source=msg.channel_name, actor=msg.actor,
            conversation_title=msg.conversation_title,
        )

    # ------------------------------------------------------------------ #
    #  Internal run helpers                                                #
    # ------------------------------------------------------------------ #

    async def _run_single(
        self,
        channel: BaseChannel,
        msg: InboundMessage,
        session_id: str,
    ) -> str:
        """Run the engine for a single message with streaming."""
        self._note_message_context(session_id, msg)

        listener: TurnListener | None = None
        if msg.post_answer:
            await self._show_typing(channel, msg.sender_id, msg.channel_name)
            listener = await self._setup_streaming(
                channel, msg.sender_id, session_id, _message_id(msg),
                stream=msg.written_to_agent,
            )
        images = msg.metadata.get("images") if msg.metadata else None

        task = asyncio.create_task(
            self._run_engine(
                _turn_note(msg.post_answer, msg.written_to_agent),
                session_id=session_id,
                user_message=msg.text,
                source=msg.channel_name,
                channel=msg.channel_name,
                images=images,
                # A self-hosted channel has no mapping from a provider user
                # to a person, so its messages have no actor. A hosted
                # channel sets the person that the channel gateway resolved.
                actor=msg.actor,
                origin=msg.channel_name,
                listener=listener,
            )
        )
        self.engine.register_task(session_id, task)
        try:
            return await task
        except asyncio.CancelledError:
            if task.done() and not task.cancelled():
                return task.result()
            return ""

    async def _run_batch(
        self,
        channel: BaseChannel,
        pending: list[tuple[InboundMessage, asyncio.Future[str]]],
        session_id: str,
    ) -> str:
        """Combine pending messages into one turn and run.

        Every message in *pending* has the same actor, channel and reply
        target. The turn posts its answer only when every message asks for
        it. One message that is written to the agent makes the turn one
        that is: its answer streams, and the turn has no note about the
        ``no_reply`` tool.
        """
        last_msg = pending[-1][0]
        sender_id = last_msg.sender_id
        post_answer = all(m.post_answer for m, _ in pending)
        written_to_agent = any(m.written_to_agent for m, _ in pending)

        # Combine texts (each message on its own line)
        combined_text = "\n\n".join(m.text for m, _ in pending)

        # Combine images from all messages
        all_images: list[dict[str, Any]] = []
        for m, _ in pending:
            imgs = m.metadata.get("images") if m.metadata else None
            if imgs:
                all_images.extend(imgs)

        # The last message of the batch that has a message ID (a reaction
        # event has none) is the target of the turn's reactions and files.
        for m, _ in pending:
            self._note_message_context(session_id, m)

        listener: TurnListener | None = None
        if post_answer:
            await self._show_typing(channel, sender_id, last_msg.channel_name)
            message_id = next(
                (i for i in (_message_id(m) for m, _ in reversed(pending)) if i is not None),
                None,
            )
            listener = await self._setup_streaming(
                channel, sender_id, session_id, message_id,
                stream=written_to_agent,
            )

        task = asyncio.create_task(
            self._run_engine(
                _turn_note(post_answer, written_to_agent),
                session_id=session_id,
                user_message=combined_text,
                source=last_msg.channel_name,
                channel=last_msg.channel_name,
                images=all_images or None,
                actor=last_msg.actor,
                origin=last_msg.channel_name,
                listener=listener,
            )
        )
        self.engine.register_task(session_id, task)
        try:
            return await task
        except asyncio.CancelledError:
            if task.done() and not task.cancelled():
                return task.result()
            return ""

    async def _run_engine(self, note: str | None, **run: Any) -> str:
        """Run the engine for a turn, with *note* added to the model's input
        of the turn. The note is not stored (see
        :func:`~nerve.agent.engine.turn_options`). The options are those of
        the task that makes the run, so this is the body of the turn's task.
        """
        with turn_options(note=note):
            return await self.engine.run(**run)

    async def _show_typing(
        self, channel: BaseChannel, target: str, channel_name: str,
    ) -> None:
        """Show the typing indicator when the channel has one. A failure is only logged."""
        if ChannelCapability.TYPING_INDICATOR not in channel.capabilities:
            return
        try:
            await channel.send_typing(target)
        except Exception as e:
            logger.debug(
                "Typing indicator failed for %s: %s", channel_name, e,
            )

    def _note_message_context(self, session_id: str, msg: InboundMessage) -> None:
        """Make *msg* the message that the session's reactions, stickers and
        files go to. Called when the turn of *msg* runs, not when it arrives:
        a message that waits does not take the replies of the running turn."""
        msg_id = msg.metadata.get("message_id") if msg.metadata else None
        if msg_id is not None:
            self._message_context[session_id] = {
                "channel_name": msg.channel_name,
                "target": msg.sender_id,
                "message_id": msg_id,
            }

    def _cancel_pending(self, session_id: str) -> None:
        """Cancel all pending futures for a session."""
        for _, fut in self._pending_batches.pop(session_id, []):
            if not fut.done():
                fut.cancel()

    # ------------------------------------------------------------------ #
    #  Reactions                                                            #
    # ------------------------------------------------------------------ #

    async def set_reaction(
        self, session_id: str, emoji: str, channel: str | None = None,
    ) -> bool:
        """Set a reaction on the last inbound message for a session.

        ``channel`` is the channel of the turn that asks (see
        :meth:`send_file`). The reaction is set only when the last inbound
        message came from that channel: a turn of another channel, or of
        no channel, does not react on it.

        Returns True if the reaction was set, False if no context or
        the channel does not support reactions.
        """
        ctx = self._message_context.get(session_id)
        if not ctx or channel is None or ctx["channel_name"] != channel:
            return False

        channel = self._channels.get(ctx["channel_name"])
        if not channel or ChannelCapability.REACTIONS not in channel.capabilities:
            return False

        await channel.set_reaction(ctx["target"], ctx["message_id"], emoji)
        return True

    # ------------------------------------------------------------------ #
    #  Stickers                                                             #
    # ------------------------------------------------------------------ #

    async def send_sticker(
        self, session_id: str, sticker: str, channel: str | None = None,
    ) -> bool:
        """Send a sticker to the chat associated with a session.

        ``channel`` is the channel of the turn that asks, as for
        :meth:`set_reaction`.

        Returns True if the sticker was sent, False if no context or
        the channel does not support stickers.
        """
        ctx = self._message_context.get(session_id)
        if not ctx or channel is None or ctx["channel_name"] != channel:
            return False

        channel = self._channels.get(ctx["channel_name"])
        if not channel or not hasattr(channel, "send_sticker"):
            return False

        await channel.send_sticker(ctx["target"], sticker)
        return True

    # ------------------------------------------------------------------ #
    #  File delivery                                                        #
    # ------------------------------------------------------------------ #

    async def send_file(
        self,
        session_id: str,
        file_path: str,
        channel: str | None = None,
    ) -> bool:
        """Deliver a file via the channel passed by the caller.

        Refuses delivery if ``channel`` is None — falling back to
        ``_message_context`` would leak files from cron/planner runs
        to whatever chat last touched the session (e.g. a stale
        Telegram inbound from hours earlier).

        ``_message_context`` is consulted only to look up the target
        identifier when its cached channel matches the requested
        ``channel``; otherwise the target is empty. Channels needing
        a real target (Telegram) fail safely inside their own
        ``send_file``; broadcast channels (web) succeed regardless.

        Returns True on successful delivery, False otherwise.
        """
        if channel is None:
            return False

        chan_obj = self._channels.get(channel)
        if not chan_obj or ChannelCapability.SEND_FILES not in chan_obj.capabilities:
            return False

        ctx = self._message_context.get(session_id)
        target = ctx["target"] if ctx and ctx.get("channel_name") == channel else ""
        return await chan_obj.send_file(target, file_path, session_id=session_id)

    # ------------------------------------------------------------------ #
    #  Observation buffer                                                    #
    # ------------------------------------------------------------------ #

    async def observe(
        self,
        msg: ObservedMessage,
        ttl_days: int = 7,
        max_stored_messages: int = DEFAULT_MAX_ROWS,
    ) -> bool:
        """Buffer a message a channel collected for the source inbox.

        Channels reach the database through the router, never through the
        engine directly, so this is the seam. Returns True if the record was
        buffered.

        A failure is swallowed and logged. This sits on a channel's dispatch
        path, ahead of any live handling, so a database hiccup must not take
        down message handling for the sake of a buffered copy.
        """
        db = getattr(self.engine, "db", None)
        if db is None:
            return False
        try:
            await db.insert_channel_observation(
                channel=msg.channel_name,
                channel_key=msg.channel_key,
                payload=asdict(msg),
                ttl_days=ttl_days,
                max_rows=max_stored_messages,
            )
            return True
        except Exception as e:
            logger.warning(
                "Failed to buffer an observation from %s: %s", msg.channel_name, e,
            )
            return False

    # ------------------------------------------------------------------ #
    #  Interactive tool response routing                                    #
    # ------------------------------------------------------------------ #

    async def handle_interaction_response(
        self,
        session_id: str,
        interaction_id: str,
        result: dict[str, Any] | None = None,
        denied: bool = False,
        deny_message: str = "",
        actor: Actor | None = None,
    ) -> bool:
        """Route an interactive tool response to the correct handler.

        ``actor`` is the person of the connection that answered; the outcome
        of an answer carries it.

        Returns True if the response was delivered, False if no handler found.
        """
        handler = get_handler(session_id)
        if not handler:
            logger.warning("No interactive handler for session %s", session_id)
            return False

        if denied:
            handler.deny(interaction_id, deny_message)
        else:
            handler.resolve(interaction_id, result, answered_by=actor)
        return True

    # ------------------------------------------------------------------ #
    #  Session management helpers                                          #
    #  Thin wrappers around engine.sessions — channels use these           #
    #  instead of touching engine.sessions directly.                       #
    # ------------------------------------------------------------------ #

    async def get_active_session(
        self, channel_key: str, source: str,
    ) -> str:
        """Get or create the active session for an unidentified channel user."""
        return await self.engine.sessions.get_active_session(
            channel_key, source=source, actor=None,
        )

    async def get_last_session(self, channel_key: str) -> str | None:
        """Get the last used session for a channel without auto-creating."""
        return await self.engine.sessions.get_last_session(channel_key)

    async def switch_session(
        self, channel_key: str, session_id: str,
    ) -> None:
        """Switch the active session for a channel."""
        await self.engine.sessions.set_active_session(
            channel_key, session_id,
        )

    async def create_session(
        self,
        channel_key: str,
        title: str | None = None,
        source: str = "web",
    ) -> str:
        """Create a new session and map it to a channel."""
        session_id = str(uuid.uuid4())[:8]
        await self.engine.sessions.get_or_create(
            session_id, title=title, source=source,
            actor=None, origin=channel_origin(source, channel_key),
        )
        await self.engine.sessions.set_active_session(
            channel_key, session_id,
        )
        return session_id

    async def list_sessions(self, limit: int = 20) -> list[dict[str, Any]]:
        """List sessions, most recently updated first."""
        return await self.engine.sessions.list_sessions(limit=limit)

    async def list_interactive_sessions(
        self, limit: int, offset: int = 0, current_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Switchable sessions for the /sessions keyboard: interactive sources
        only, current → starred → recent, paginated. See
        :meth:`nerve.agent.sessions.SessionManager.list_interactive_sessions`.
        """
        return await self.engine.sessions.list_interactive_sessions(
            limit=limit, offset=offset, current_id=current_id,
        )

    async def channel_keys_for_session(self, session_id: str) -> list[str]:
        """The channel keys routed to a session, most recently used first."""
        return await self.engine.db.get_channel_keys_for_session(session_id)

    async def forget_channel(self, channel_key: str) -> None:
        """Unmap a channel key, so its next message starts a new session."""
        await self.engine.db.delete_channel_session(channel_key)

    async def set_session_title(self, session_id: str, title: str) -> None:
        """Retitle a session from a channel, e.g. after a Telegram topic rename."""
        await self.engine.db.update_session_title(
            session_id, title, attribution=UNATTRIBUTED, reason="channel",
        )
        await broadcaster.broadcast(session_id, {
            "type": "session_updated",
            "session_id": session_id,
            "title": title,
        })

    async def session_titled(self, session_id: str, title: str) -> None:
        """Tell every channel that a session got its generated title."""
        for channel in list(self._channels.values()):
            try:
                await channel.on_session_titled(session_id, title)
            except Exception as exc:
                logger.warning(
                    "%s could not act on the title of session %s: %s",
                    channel.name, session_id, exc,
                )

    def turn_started(self, event: TurnStarted) -> None:
        """Tell every channel a turn started. Never raises, never blocks."""
        for channel in list(self._channels.values()):
            try:
                channel.on_turn_started(event)
            except Exception as exc:
                logger.warning(
                    "%s could not act on a turn of %s starting: %s",
                    channel.name, event.session_id, exc,
                )

    def turn_finished(self, event: TurnFinished) -> None:
        """Tell every channel a turn finished. Never raises, never blocks."""
        for channel in list(self._channels.values()):
            try:
                channel.on_turn_finished(event)
            except Exception as exc:
                logger.warning(
                    "%s could not act on a turn of %s finishing: %s",
                    channel.name, event.session_id, exc,
                )

    async def session_ending(
        self, session_id: str, reason: str, timeout: float = 15.0,
    ) -> None:
        """Tell every channel a session is being archived or deleted.

        Each channel gets ``timeout`` seconds; one that fails or hangs is
        logged and skipped, so a Telegram outage cannot hold up a delete.
        """
        for channel in list(self._channels.values()):
            try:
                await asyncio.wait_for(
                    channel.on_session_ending(session_id, reason), timeout,
                )
            except Exception as exc:
                logger.warning(
                    "%s could not act on session %s being %s: %r",
                    channel.name, session_id, reason, exc,
                )

    async def list_conversation_sessions(
        self, channel_key: str, limit: int = 20,
    ) -> list[dict[str, Any]]:
        """List live mappings for one exact conversation and its children."""
        return await self.engine.db.list_channel_sessions_for_conversation(
            channel_key,
            limit=limit,
            exclude_statuses=("archived", "stopped"),
        )

    # Channel commands come from a channel user that names no person, so
    # the session changes that they make are unattributed.

    async def stop_session(self, session_id: str) -> bool:
        """Stop a session through the engine lifecycle boundary."""
        return await self.engine.stop_session(session_id, attribution=UNATTRIBUTED)

    async def stop_turn(self, session_id: str) -> dict[str, Any]:
        """Stop the session's turn (background agents keep running) and
        return the engine's ``StopTurnResult``, so ``/stop`` can say why a
        turn was left running (see :func:`turn_stop_note`)."""
        return await self.engine.stop_turn(session_id, attribution=UNATTRIBUTED)

    async def set_session_starred(self, session_id: str, starred: bool) -> bool:
        """Star/unstar a session. Starred sessions are never auto-archived."""
        return await self.engine.sessions.set_starred(
            session_id, starred, attribution=UNATTRIBUTED,
        )

    async def toggle_session_starred(self, session_id: str) -> bool:
        """Toggle a session's starred state."""
        return await self.engine.sessions.toggle_starred(
            session_id, attribution=UNATTRIBUTED,
        )

    async def get_session(self, session_id: str) -> dict[str, Any] | None:
        """Fetch a session row (title/status/…), or None if it is gone."""
        return await self.engine.db.get_session(session_id)

    async def get_session_messages(
        self, session_id: str, limit: int,
    ) -> list[dict[str, Any]]:
        """Recent messages for a session, oldest→newest (native chat order)."""
        return await self.engine.db.get_messages(session_id, limit=limit)

    async def count_session_messages(self, session_id: str) -> int:
        """Total message count for a session (to know if more history exists)."""
        return await self.engine.db.count_messages(session_id)

    async def list_plans(
        self, status: str | None = None, limit: int = 100,
    ) -> list[dict[str, Any]]:
        """List plans (optionally filtered by status), newest first."""
        return await self.engine.db.list_plans(status=status, limit=limit)

    async def get_plan(self, plan_id: str) -> dict[str, Any] | None:
        """Fetch a plan row (joined with its task title), or None if gone."""
        return await self.engine.db.get_plan(plan_id)

    # ------------------------------------------------------------------ #
    #  Outbound: engine → channel (cron delivery, etc.)                    #
    # ------------------------------------------------------------------ #

    async def deliver(
        self,
        channel_name: str,
        target: str,
        message: str,
        session_id: str | None = None,
    ) -> None:
        """Deliver a complete message to a channel target.

        Used by cron jobs and other non-interactive output delivery, which
        have no return value to read — see :meth:`deliver_addressed` for the
        same send with the refusal reason attached.
        """
        await self.deliver_addressed(channel_name, target, message, session_id)

    async def deliver_addressed(
        self,
        channel_name: str,
        target: str,
        message: str,
        session_id: str | None = None,
        *,
        also_to_channel: bool = False,
    ) -> Decision:
        """Deliver to a target the caller names, reporting why if refused.

        The target is always supplied by the caller and never inferred from
        ``_message_context``, so a cron run cannot spill into whatever chat
        last touched the session — the same reasoning as :meth:`send_file`.

        The channel first resolves the target, for example a channel name to
        its conversation ID (:meth:`BaseChannel.resolve_target`). Then it
        authorizes the resolved destination, because only it knows what a
        target means; see :meth:`BaseChannel.authorize_outbound`. Returning
        the :class:`~nerve.channels.access.Decision` lets a caller say why
        nothing was sent instead of only that nothing was. Every decision
        after the resolution names the resolved target.

        A transport failure propagates rather than becoming a refusal: "the
        policy said no" and "Slack was down" are different answers. A channel
        whose policy is checked at delivery raises
        :class:`~nerve.channels.base.OutboundRefused`, which becomes a refusal.

        With *also_to_channel*, the message is a reply in a thread that the
        thread's channel shows as well. A channel that does not declare
        :attr:`ChannelCapability.ALSO_TO_CHANNEL` is refused before anything
        is sent, and a channel that declares it refuses a target without a
        thread.
        """
        channel = self._channels.get(channel_name)
        if not channel:
            logger.warning("Cannot deliver to unknown channel: %s", channel_name)
            return Decision(False, f"unknown channel {channel_name!r}")
        if also_to_channel and ChannelCapability.ALSO_TO_CHANNEL not in channel.capabilities:
            return Decision(False, f"{channel_name} cannot show a reply in the channel as well")

        try:
            resolved = await channel.resolve_target(target)
        except OutboundRefused as refusal:
            # The reason names the target, which can hold a channel name.
            logger.info(
                "Refused addressed delivery to %s: the target names no single conversation",
                channel_name,
            )
            return Decision(False, refusal.reason)

        verdict = await channel.authorize_outbound(resolved)
        if not verdict.allowed:
            logger.info(
                "Refused addressed delivery to %s: %s", channel_name, verdict.reason,
            )
            return replace(verdict, resolved_target=resolved)

        outbound = OutboundMessage(
            target=resolved,
            text=channel.format_response(message),
            session_id=session_id or "",
            also_to_channel=also_to_channel,
        )
        try:
            thread_target = await channel.send(outbound)
        except OutboundRefused as refusal:
            logger.info(
                "Refused addressed delivery to %s at delivery: %s", channel_name, refusal.reason,
            )
            return Decision(False, refusal.reason, resolved_target=resolved)
        except Exception:
            # A message of several parts can fail after its first parts are
            # posted. The channel has named the thread by then.
            await self._count_unseen_posts(channel, outbound.thread_target, session_id, len(outbound.sent_ids))
            raise
        await self._count_unseen_posts(channel, thread_target, session_id, len(outbound.sent_ids))
        return replace(
            verdict, thread_target=thread_target, resolved_target=resolved, sent_ids=tuple(outbound.sent_ids),
        )

    async def _count_unseen_posts(
        self,
        channel: BaseChannel,
        thread_target: str | None,
        session_id: str | None,
        posts: int,
    ) -> None:
        """Count the posts of a session in a thread that is not its own.

        *thread_target* is the target that replies in the posts' thread use,
        which a channel with threads returns from its send. The session key
        of that thread is the channel's name and the target. The session of
        the thread does not see the posts, so they are counted for the
        thread, and the channel tells the count to the session that takes
        the thread's next message (:meth:`take_unseen_posts`). *posts* is
        the number of messages that the send posted; a send that names its
        thread posted at least one.

        Nothing is counted for a post of the thread's own session, for a
        channel that returns no thread target, or where no tool reads the
        thread (:meth:`BaseChannel.how_to_read`): the count would point at
        messages that the session cannot read.

        The posts are sent by now, so a failure to count them is logged and
        not raised.
        """
        if not thread_target or not channel.how_to_read(thread_target):
            return
        key = f"{channel.name}:{thread_target}"
        try:
            if session_id and await self.get_last_session(key) == session_id:
                return
            await self.engine.db.count_unseen_posts(key, max(posts, 1))
        except Exception as error:  # noqa: BLE001 - the message is already sent
            logger.warning("Could not count a post to %s for the session of its thread: %s", channel.name, error)

    async def take_unseen_posts(self, channel_key: str) -> int:
        """The number of posts that other sessions made in a thread, counted once.

        It is the count that :meth:`_count_unseen_posts` kept for the thread
        with the session key *channel_key*, and the count starts again at
        zero. Zero when the lookup fails: the message then goes on without
        the count.
        """
        try:
            return await self.engine.db.take_unseen_posts(channel_key)
        except Exception as error:  # noqa: BLE001 - the message must still reach its session
            logger.warning("Could not read the unseen posts of %s: %s", channel_key.partition(":")[0], error)
            return 0

    # ------------------------------------------------------------------ #
    #  Streaming adapter lifecycle                                         #
    # ------------------------------------------------------------------ #

    async def _setup_streaming(
        self,
        channel: BaseChannel,
        target: str,
        session_id: str,
        message_id: str | None = None,
        *,
        stream: bool = True,
    ) -> TurnListener:
        """Create the streaming adapter of a channel response, as the
        listener of the turn's run. The engine puts it on the session's
        channel only while that run holds the session's run lock: a run that
        waits in the turn queue gets nothing of the turn before it.
        *message_id* is the message that the turn answers, for its done mark.
        With *stream* false, the answer is one message when the turn ends,
        also in a channel that streams."""
        adapter = StreamAdapter(channel, target, session_id, message_id, stream=stream)
        await adapter.initialize()
        return TurnListener(f"{channel.name}:{target}", adapter.on_event)

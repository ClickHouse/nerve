"""Build and run hosted channels and hosted sources from the process config.

The runtime owns the token verifier, the stream manager, the operation
runner, the inbox reader, one :class:`HostedChannel` for each chat provider in
hosted mode (see :mod:`nerve.channels.hosted.providers`), and one
:class:`HostedSourceConsumer` for each hosted source. The hosted settings and
the provider modes are read once at startup; a change needs a restart. A
reload reads the gateway key file again and publishes the subscriptions
again: the hosted sources, and the chat providers that the frame names, such
as email, each while it is switched on. The switch, the settings, and the
source grant of each chat provider are read per event, so they follow a
reload.
"""

from __future__ import annotations

import dataclasses
import logging
import uuid
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable

from nerve.channels.hosted.auth import GatewayTokenVerifier
from nerve.channels.hosted.channel import HostedChannel
from nerve.channels.hosted.contract import (
    MAX_FRAME_BYTES,
    MAX_TRANSFER_BYTES,
    SourceSubscription,
    StreamLimits,
    Subscriptions,
    SubscriptionsResult,
)
from nerve.channels.hosted.contract.model import NON_MEMBER_MESSAGES_PROVIDER
from nerve.channels.hosted.intake import EventConsumer, InboxReader, ReaderSettings
from nerve.channels.hosted.manager import StreamManager
from nerve.channels.hosted.operations import OperationRunner, OperationTiming
from nerve.channels.hosted.providers import HostedChatProvider, hosted_chat_providers
from nerve.channels.hosted.sources import (
    HostedSourceConsumer,
    chat_subscription,
    generic_sources,
    hosted_sources,
    subscribed_sources,
    subscriptions_for,
)
from nerve.channels.hosted.stream import ChannelStream, StreamTiming

if TYPE_CHECKING:
    from starlette.websockets import WebSocket

    from nerve.channels.router import ChannelRouter
    from nerve.config import NerveConfig
    from nerve.db import Database

logger = logging.getLogger(__name__)

# What Nerve accepts from the gateway on every stream. The whole protocol
# frame keeps every admitted event deliverable, and the transfer limit is the
# largest range of a file that one read can return.
RECEIVE_LIMITS = StreamLimits(
    frame_bytes=MAX_FRAME_BYTES,
    transfer_bytes=MAX_TRANSFER_BYTES,
    memory_bytes=2 * MAX_TRANSFER_BYTES,
    in_flight_requests=64,
)


def hosted_channel_providers(config: NerveConfig) -> list[str]:
    """The chat providers whose traffic comes from the gateway.

    A provider that is switched off is included. Its channel reads the
    provider's switch for each event and rejects the events that arrive
    while it is off (see :mod:`nerve.channels.hosted.providers`).
    """
    return [provider.name for provider in hosted_chat_providers(config)]


def hosted_providers(config: NerveConfig) -> list[str]:
    """Every provider whose traffic comes from the gateway: chat, then sources.

    A hosted GitHub source that is switched off is included too: the gateway
    is told that the agent subscribes to nothing, and the records already on
    their way are kept for when it is switched on. Linear is included while
    it is switched on (see :func:`~nerve.channels.hosted.sources.hosted_sources`).
    """
    return hosted_channel_providers(config) + hosted_sources(config)


def published_subscriptions(
    config: NerveConfig, sources: Iterable[str], chat_providers: Iterable[HostedChatProvider],
) -> Subscriptions:
    """The ``subscriptions`` payload: the hosted *sources* that are switched
    on, then each of the *chat_providers* that the frame names
    (``subscribes``) while it is switched on, then the
    ``non_member_messages`` entry.

    That entry is part of every payload, also of one without a source: it
    says that this runtime tells a message of a person who is not a member of
    the agent from a member's message. A gateway that admits such messages
    gives them only to a runtime whose subscriptions have the entry. The
    stream that sends the payload adds the ``subscriptions_result`` entry to
    it when the frame has room (see
    :meth:`ChannelStream.publish_subscriptions`).
    """
    body = subscriptions_for(config, sources)
    chat = tuple(
        chat_subscription(provider.name)
        for provider in chat_providers if provider.subscribes and provider.switched_on(config)
    )
    marks = SourceSubscription(provider=NON_MEMBER_MESSAGES_PROVIDER)
    return dataclasses.replace(body, sources=(*body.sources, *chat, marks))


class HostedChannelRuntime:
    """Everything hosted mode needs, started and stopped as one unit.

    ``db`` is where hosted sources buffer their records; without it, the
    router's engine database is used.
    """

    def __init__(
        self,
        config: NerveConfig,
        router: ChannelRouter,
        config_getter: Callable[[], NerveConfig],
        *,
        stream_timing: StreamTiming = StreamTiming(),
        reader_settings: ReaderSettings = ReaderSettings(),
        operation_timing: OperationTiming = OperationTiming(),
        notification_service: Any | None = None,
        db: Database | None = None,
    ) -> None:
        settings = config.channels.hosted
        problems = settings.problems()
        if problems:
            raise ValueError("; ".join(problems))
        providers = hosted_chat_providers(config)
        source_providers = hosted_sources(config)
        if not providers and not source_providers:
            raise ValueError("no provider is in hosted mode")
        if db is None:
            db = getattr(getattr(router, "engine", None), "db", None)
        if source_providers and db is None:
            raise ValueError("hosted sources need a database to buffer their records")
        self.router = router
        self._config = config_getter
        tenant_id = uuid.UUID(settings.tenant_id)
        agent_id = uuid.UUID(settings.agent_id)
        self.verifier = GatewayTokenVerifier(
            key_file=settings.gateway_jwks_file,
            issuer=settings.issuer,
            audience=settings.audience,
            tenant_id=tenant_id,
            agent_id=agent_id,
        )
        # The chat providers that the subscriptions frame names while they
        # are switched on (see HostedChatProvider.subscribes).
        self._subscribing = [provider for provider in providers if provider.subscribes]
        self.streams = StreamManager(
            verifier=self.verifier,
            receive_limits=RECEIVE_LIMITS,
            max_streams=settings.max_streams,
            timing=stream_timing,
            on_ready=self._stream_ready,
            on_nudge=self._stream_nudged,
            subscriptions=self.subscriptions,
            on_subscriptions_result=self._subscriptions_result,
            no_wake=lambda: self._no_wake,
        )
        # Whether a job waits for a source's records (see
        # follow_waiting_jobs), and the sources for which it last said no:
        # the frames say that their records need not wake the agent. Until
        # it is asked, every source's records wake it.
        self._waits_for_source: Callable[[str], bool] | None = None
        self._no_wake: frozenset[str] = frozenset()
        # The newest answer of the gateway to a subscriptions frame, from any
        # stream, and when it arrived (see subscription_report).
        self._result: SubscriptionsResult | None = None
        self._result_at: datetime | None = None
        self.operations = OperationRunner(self.streams, operation_timing)
        self.channels: dict[str, HostedChannel] = {
            provider.name: HostedChannel(
                provider, router, config_getter,
                operations=self.operations,
                notifications=notification_service,
                **provider.channel_options(),
            )
            for provider in providers
        }
        # Source consumers read events but are not channels: they stay out of
        # the router, so nothing routes a reply or a notification to them.
        self.sources: dict[str, HostedSourceConsumer] = {
            provider: HostedSourceConsumer(provider, db, config_getter)
            for provider in source_providers
        }
        consumers: dict[str, EventConsumer] = {**self.channels, **self.sources}
        self.reader = InboxReader(self.streams, consumers, settings=reader_settings)
        self._registered: list[HostedChannel] = []

    async def start(self) -> None:
        """Register the channels and start reading once a stream opens."""
        for channel in self.channels.values():
            if self.router.get_channel(channel.name) is not None:
                raise RuntimeError(f"a {channel.name} channel is already registered")
        for channel in self.channels.values():
            self.router.register(channel)
            self._registered.append(channel)
            await channel.start()
        self.reader.start()
        logger.info(
            "Hosted providers ready for gateway streams: %s",
            ", ".join([*self.channels, *(f"{name} (source)" for name in self.sources)]),
        )

    async def stop(self) -> None:
        """Drain and close the streams, then stop the channels and sources."""
        await self.streams.drain()
        await self.reader.stop()
        await self.streams.close()
        for source in self.sources.values():
            await source.stop()
        for channel in self._registered:
            try:
                await channel.stop()
            finally:
                self.router.unregister(channel)
        self._registered.clear()

    def reload_keys(self) -> str:
        """Read the gateway key file again, for a config reload.

        Raises :class:`~nerve.channels.hosted.auth.KeyFileError` and keeps the
        current keys when the file cannot be used.
        """
        return f"{self.verifier.reload_keys()} gateway key(s)"

    def subscriptions(self) -> Subscriptions:
        """The ``subscriptions`` payload from the current config.

        It names the hosted sources that are switched on, then each chat
        provider that the frame names while it is switched on, then the
        ``non_member_messages`` entry. So a runtime without a source sends a
        frame too.
        """
        return published_subscriptions(self._config(), self.sources, self._subscribing)

    async def republish_subscriptions(self) -> str:
        """Send the subscriptions again on every open stream, after a reload.

        Returns a summary for the reload. When no stream sent them, the
        summary is a note that says so, not an error: the gateway keeps the
        subscriptions that it had until a stream sends the current ones, and
        each stream sends them when it connects, before Nerve reads from it.
        """
        ready = sum(1 for stream in self.streams.streams if stream.ready)
        sent = await self.streams.publish_subscriptions()
        if sent:
            return f"published on {sent} stream(s)"
        if not ready:
            return (
                "not sent yet: no gateway stream is open; the gateway gets them when a "
                "stream connects, before Nerve reads from it"
            )
        return (
            f"not sent yet: none of the {ready} open stream(s) sent them in time; the "
            "gateway gets them when a stream connects, before Nerve reads from it, or "
            "at the next reload"
        )

    def subscription_report(self) -> dict[str, dict[str, Any]]:
        """What the gateway decided for each generic source, by provider.

        Each entry is ``{"status", "reason", "detail", "reported_at"}`` from
        the newest answer, only for the providers that the current settings
        subscribe to as generic sources. Empty before the first answer, and
        with a gateway that does not send one.
        """
        if self._result is None or self._result_at is None:
            return {}
        current = set(generic_sources(self._config(), self.sources))
        reported_at = self._result_at.replace(microsecond=0).isoformat().replace("+00:00", "Z")
        return {
            source.provider: {
                "status": source.status,
                "reason": source.reason,
                "detail": source.detail,
                "reported_at": reported_at,
            }
            for source in self._result.sources if source.provider in current
        }

    def _subscriptions_result(self, stream: ChannelStream, result: SubscriptionsResult) -> None:
        """Keep the newest answer, and log each provider whose answer changed.

        The ``non_member_messages`` entry is no source, so what a gateway
        that does not know it answers for it is left out.
        """
        result = dataclasses.replace(result, sources=tuple(
            source for source in result.sources if source.provider != NON_MEMBER_MESSAGES_PROVIDER
        ))
        previous = {
            source.provider: (source.status, source.reason, source.detail)
            for source in (self._result.sources if self._result is not None else ())
        }
        self._result = result
        self._result_at = datetime.now(timezone.utc)
        for source in result.sources:
            if previous.get(source.provider) == (source.status, source.reason, source.detail):
                continue
            detail = f": {source.detail}" if source.detail else ""
            if source.status == "refused":
                logger.warning(
                    "Hosted source %s: the channel gateway refused the subscription (%s)%s; no records arrive",
                    source.provider, source.reason or "no reason given", detail,
                )
            else:
                logger.info(
                    "Hosted source %s: the channel gateway reports the subscription as %s%s",
                    source.provider, source.status, detail,
                )

    def set_delivery_listener(self, listener: Callable[[str], Any] | None) -> None:
        """Call *listener* with the provider name whenever a source record is stored."""
        for source in self.sources.values():
            source.set_delivery_listener(listener)

    def follow_waiting_jobs(self, waits_for: Callable[[str], bool] | None) -> None:
        """Ask *waits_for* whether a job waits for a source's records, each
        time :meth:`waiting_jobs_changed` is called.

        While it says that none waits for the records of a hosted source that
        the settings subscribe to, every subscriptions frame carries that
        source's no-wake entry
        (``<source>_no_wake``): nothing here acts on such a record, so the
        gateway keeps it and wakes the agent for none, and Nerve reads it the
        next time it runs for another reason. Before this is called, and
        with ``None``, the records of every source wake the agent.
        """
        self._waits_for_source = waits_for

    async def waiting_jobs_changed(self) -> None:
        """Take the answers of :meth:`follow_waiting_jobs` again, and send
        the subscriptions again when one changed.

        Called after the jobs may have changed: when the scheduler starts,
        after a reload, and after a job is switched on or off. The frames
        between two calls carry what the last call found, so a frame built in
        the middle of a reload never says something that no call confirmed.
        """
        waits_for = self._waits_for_source
        no_wake = frozenset(
            source for source in subscribed_sources(self._config())
            if source in self.sources and not waits_for(source)
        ) if waits_for is not None else frozenset()
        if no_wake == self._no_wake:
            return
        quiet, woken = sorted(no_wake - self._no_wake), sorted(self._no_wake - no_wake)
        self._no_wake = no_wake
        if quiet:
            logger.info(
                "Hosted sources: no enabled job waits for the records of %s, so the gateway is "
                "told that they need not wake this agent; they arrive when it next runs",
                ", ".join(quiet),
            )
        if woken:
            logger.info(
                "Hosted sources: a job waits for the records of %s, so the gateway is told that "
                "they wake this agent", ", ".join(woken),
            )
        try:
            await self.republish_subscriptions()
        except Exception:  # noqa: BLE001 - each stream that connects sends the current ones
            logger.exception("Hosted sources: sending the subscriptions again failed")

    async def serve(self, websocket: WebSocket) -> None:
        """Handle one upgrade at the stream endpoint."""
        await self.streams.serve(websocket)

    def _stream_ready(self, stream: ChannelStream) -> None:
        self.reader.read_now()

    def _stream_nudged(self, stream: ChannelStream, purpose: str) -> None:
        self.reader.nudge(purpose)


__all__ = [
    "RECEIVE_LIMITS",
    "HostedChannelRuntime",
    "hosted_channel_providers",
    "hosted_providers",
]

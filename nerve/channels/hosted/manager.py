"""The stream endpoint, and the choice of stream for each request.

Every gateway replica opens its own stream, so Nerve holds several equal
streams to one agent. Nerve prefers the oldest ready stream that is not
draining and has room for another request. When the preferred stream closes
or drains, the next one takes its place. A draining stream is used only when
no other stream is open. An operation goes only to a stream that advertised
the operation for its connection, with the same preference.

The upgrade is refused before the WebSocket opens: ``401`` without detail for
any authentication failure, ``503`` above the stream limit, and ``404`` when
hosted channels are off.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import uuid
from collections.abc import Collection
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from starlette.responses import Response as HTTPResponse
from starlette.websockets import WebSocket

from nerve.channels.hosted.auth import GatewayTokenVerifier, TokenRejected
from nerve.channels.hosted.contract import Capabilities, StreamLimits, Subscriptions, SubscriptionsResult
from nerve.channels.hosted.stream import (
    CLOSE_GOING_AWAY,
    ChannelStream,
    StreamTiming,
)

logger = logging.getLogger(__name__)

STREAM_PATH = "/_internal/channel/v1/stream"


async def refuse_upgrade(websocket: WebSocket, status: int) -> None:
    """Answer an upgrade with an HTTP status and no body or detail."""
    try:
        await websocket.send_denial_response(HTTPResponse(status_code=status))
    except RuntimeError:
        # A server without the denial response extension answers 403.
        await websocket.close(code=1008)


def bearer_token(websocket: WebSocket) -> str | None:
    """The token of the one ``Authorization: Bearer`` header, or ``None``.

    The token is read from this header only, never from a query parameter or
    a cookie.
    """
    values = websocket.headers.getlist("authorization")
    if len(values) != 1:
        return None
    scheme, _, token = values[0].partition(" ")
    if scheme.lower() != "bearer" or not token or " " in token:
        return None
    return token


class StreamManager:
    """Accept authenticated gateway streams and choose among them.

    ``on_ready`` and ``on_nudge`` report stream events to the inbox reader.
    ``subscriptions``, when given, is what every stream publishes after it
    negotiates (see :meth:`ChannelStream.publish_subscriptions`).
    ``on_subscriptions_result`` receives the gateway's answer to the newest
    subscriptions frame of a stream. ``no_wake``, when given, tells every
    stream which sources' records need not wake the agent (see
    :meth:`ChannelStream._with_entries`).
    """

    def __init__(
        self,
        *,
        verifier: GatewayTokenVerifier,
        receive_limits: StreamLimits,
        max_streams: int,
        timing: StreamTiming = StreamTiming(),
        on_ready: Callable[[ChannelStream], None] = lambda stream: None,
        on_nudge: Callable[[ChannelStream, str], None] = lambda stream, purpose: None,
        subscriptions: Callable[[], Subscriptions | None] | None = None,
        on_subscriptions_result: Callable[[ChannelStream, SubscriptionsResult], None] = (
            lambda stream, result: None
        ),
        no_wake: Callable[[], Collection[str]] | None = None,
    ) -> None:
        self._verifier = verifier
        self._receive_limits = receive_limits
        self._max_streams = max_streams
        self._timing = timing
        self._on_ready = on_ready
        self._on_nudge = on_nudge
        self._subscriptions = subscriptions
        self._no_wake = no_wake
        self._on_subscriptions_result = on_subscriptions_result
        self._streams: dict[int, ChannelStream] = {}
        self._ids = itertools.count(1)
        self._changed = asyncio.Event()
        self._closing = False
        self.refused: dict[int, int] = {}

    @property
    def streams(self) -> list[ChannelStream]:
        """Open streams, oldest first."""
        return [self._streams[key] for key in sorted(self._streams)]

    def status(self) -> dict[str, Any]:
        """``{"streams": n, "connected": bool, "last_event_at": iso | None}``.

        For the setup page and ``nerve doctor``: how many streams the gateway
        holds open, whether one of them has negotiated (``ready``), and when
        the gateway last sent anything on any of them — heartbeats included,
        so it reads as liveness; ``None`` while no stream is open.
        """
        streams = self.streams
        last_event_at = None
        if streams:
            age = min(stream.seconds_since_last_received() for stream in streams)
            when = datetime.now(timezone.utc) - timedelta(seconds=age)
            last_event_at = when.replace(microsecond=0).isoformat().replace("+00:00", "Z")
        return {
            "streams": len(streams),
            "connected": any(stream.ready for stream in streams),
            "last_event_at": last_event_at,
        }

    # ------------------------------------------------------------------ #
    #  Endpoint                                                            #
    # ------------------------------------------------------------------ #

    async def serve(self, websocket: WebSocket) -> None:
        """Authenticate one upgrade, then serve the stream until it closes."""
        status = await self._authorize(websocket)
        if status is None and (self._closing or len(self._streams) >= self._max_streams):
            status = 503
        if status is not None:
            self.refused[status] = self.refused.get(status, 0) + 1
            await refuse_upgrade(websocket, status)
            return

        stream = ChannelStream(
            websocket,
            stream_id=next(self._ids),
            receive_limits=self._receive_limits,
            listener=self,
            timing=self._timing,
            subscriptions=self._subscriptions,
            no_wake=self._no_wake,
        )
        # Reserved before the first await, so concurrent upgrades cannot
        # both pass the stream limit.
        self._streams[stream.id] = stream
        try:
            await websocket.accept()
            logger.info("Channel stream %d opened (%d open)", stream.id, len(self._streams))
            await stream.run()
        finally:
            self._streams.pop(stream.id, None)
            logger.info(
                "Channel stream %d closed%s (%d open)",
                stream.id,
                f": {stream.close_reason}" if stream.close_reason else "",
                len(self._streams),
            )
            self._notify()

    async def _authorize(self, websocket: WebSocket) -> int | None:
        """``401`` for any failed check, otherwise ``None``.

        Every browser sends ``Origin`` on a WebSocket upgrade, and the gateway
        never does, so a request with one is refused before the token is read.
        """
        if "origin" in websocket.headers:
            logger.info("Channel stream upgrade refused: Origin header present")
            return 401
        token = bearer_token(websocket)
        if token is None:
            logger.info("Channel stream upgrade refused: no single bearer token")
            return 401
        try:
            await self._verifier.verify(token)
        except TokenRejected as error:
            logger.info("Channel stream upgrade refused: %s", error)
            return 401
        return None

    # ------------------------------------------------------------------ #
    #  Stream choice                                                       #
    # ------------------------------------------------------------------ #

    def preferred(self) -> ChannelStream | None:
        """The stream for the next request, or ``None`` when none can take one."""
        ready = [stream for stream in self.streams if stream.ready]
        steady = [stream for stream in ready if not stream.draining]
        for stream in steady:
            if stream.has_capacity():
                return stream
        if steady:
            return None
        for stream in ready:
            if stream.has_capacity():
                return stream
        return None

    async def wait_for_stream(self) -> ChannelStream:
        """Wait until :meth:`preferred` has a stream, and return it."""
        while True:
            stream = self.preferred()
            if stream is not None:
                return stream
            changed = self._changed
            await changed.wait()

    def operation_stream(
        self, connection_id: uuid.UUID, operation: str, read_bytes: int = 0, upload_bytes: int = 0,
        options: tuple[str, ...] = (),
    ) -> ChannelStream | None:
        """The stream for the next *operation* on *connection_id*, or ``None``.

        ``None`` also when streams advertise the operation but none has room
        for it now, including room for a read of up to *read_bytes* or an
        upload of *upload_bytes*. With *options*, only a stream that lists
        each of these operation options for the connection is chosen: the
        gateway of another stream would close it on the operation.
        """
        able = [
            stream for stream in self.streams
            if stream.ready and stream.supports(connection_id, operation)
            and stream.accepts(connection_id, options)
        ]
        steady = [stream for stream in able if not stream.draining]
        for stream in steady or able:
            if stream.has_operation_capacity(connection_id, read_bytes, upload_bytes):
                return stream
        return None

    def connections(self, operation: str, provider: str | None = None) -> set[uuid.UUID]:
        """The connections that some ready stream advertised *operation* for.

        With *provider*, only the connections that serve that provider's
        hosted chat channel: those whose capabilities name it, and those
        whose capabilities name no provider.
        """
        return {
            connection_id
            for stream in self.streams if stream.ready
            for connection_id, capabilities in stream.capabilities.items()
            if stream.supports(connection_id, operation)
            and (provider is None or capabilities.serves(provider))
        }

    def accepts(self, connection_id: uuid.UUID, options: tuple[str, ...]) -> bool:
        """Whether some ready stream lists each of the operation *options* for *connection_id*."""
        return any(
            stream.ready and stream.accepts(connection_id, options) for stream in self.streams
        )

    async def wait_for_change(self, timeout: float | None) -> None:
        """Wait up to *timeout* seconds, or without a limit for ``None``, for a
        stream, request, or capability change."""
        changed = self._changed
        try:
            await asyncio.wait_for(changed.wait(), timeout)
        except TimeoutError:
            pass

    async def publish_subscriptions(self) -> int:
        """Send the current source subscriptions on every ready stream.

        Returns the number of streams that sent them. Each stream bounds its
        own send, so a stalled one costs at most that bound; a stream that
        fails is logged and the others still send. A stream that negotiates
        later sends the settings current at that time.
        """
        streams = [stream for stream in self.streams if stream.ready]
        outcomes = await asyncio.gather(
            *(stream.publish_subscriptions() for stream in streams), return_exceptions=True,
        )
        for stream, outcome in zip(streams, outcomes):
            if isinstance(outcome, Exception):
                logger.error(
                    "Channel stream %d: publishing the source subscriptions failed: %r",
                    stream.id, outcome, exc_info=outcome,
                )
        return sum(1 for outcome in outcomes if outcome is True)

    def capabilities_for(self, connection_id: uuid.UUID) -> Capabilities | None:
        """The capabilities of *connection_id* on the preferred stream that has them."""
        for stream in self.streams:
            if stream.ready and not stream.draining and connection_id in stream.capabilities:
                return stream.capabilities[connection_id]
        for stream in self.streams:
            if stream.ready and connection_id in stream.capabilities:
                return stream.capabilities[connection_id]
        return None

    def _notify(self) -> None:
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    # ------------------------------------------------------------------ #
    #  Stream events                                                       #
    # ------------------------------------------------------------------ #

    def stream_ready(self, stream: ChannelStream) -> None:
        self._notify()
        self._on_ready(stream)

    def stream_nudged(self, stream: ChannelStream, purpose: str) -> None:
        self._on_nudge(stream, purpose)

    def stream_capabilities(
        self, stream: ChannelStream, connection_id: uuid.UUID, capabilities: Capabilities,
    ) -> None:
        self._notify()

    def stream_changed(self, stream: ChannelStream) -> None:
        self._notify()

    def stream_subscriptions_result(self, stream: ChannelStream, result: SubscriptionsResult) -> None:
        self._on_subscriptions_result(stream, result)

    # ------------------------------------------------------------------ #
    #  Shutdown                                                            #
    # ------------------------------------------------------------------ #

    async def drain(self, seconds: float = 10.0) -> None:
        """Refuse new streams, and send ``drain`` on every open stream."""
        self._closing = True
        await asyncio.gather(
            *(stream.drain("shutdown", seconds) for stream in self.streams),
            return_exceptions=True,
        )

    async def close(self) -> None:
        """Close every stream."""
        self._closing = True
        await asyncio.gather(
            *(stream.close(CLOSE_GOING_AWAY) for stream in self.streams),
            return_exceptions=True,
        )


__all__ = ["STREAM_PATH", "StreamManager", "bearer_token", "refuse_upgrade"]

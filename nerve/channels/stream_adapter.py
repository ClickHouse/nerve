"""Stream adapter — translates broadcaster events into channel-appropriate output.

Each inbound message gets a StreamAdapter that handles the response lifecycle:
- For channels with STREAMING + edit support (Telegram): sends a placeholder,
  accumulates tokens, edits periodically, sends final edit on "done".
- For all other channels, for a turn that does not stream its answer, and
  when no placeholder was created: accumulates everything, sends once on
  "done".

A turn that ends without text posts nothing, and its placeholder is deleted.
A turn in which the agent called the ``no_reply`` tool posts nothing either,
whatever text it holds, and no error (see :meth:`AgentEngine.mark_no_reply`).

With ``cost_footer`` the final reply ends with the turn's booked cost and its
duration (``agent.cost_footer``), from the ``done`` event.

A channel with a typing indicator also gets ``send_done`` for the message
that the turn answered, after the answer of a turn that completed, also when
that answer could not be sent or the turn posts none.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import time
from typing import Any

from nerve.channels.base import (
    BaseChannel,
    ChannelCapability,
    OutboundMessage,
)

logger = logging.getLogger(__name__)

STREAMING_INDICATOR = "\n\n⏳⏳⏳"


class StreamAdapter:
    """Translates StreamBroadcaster events into channel-specific output.

    Created per inbound message by the ChannelRouter. It is the listener of
    that message's run (``TurnListener``), so it gets the events of that
    run's turn only.

    With ``stream=False`` the answer is not shown while the agent writes it,
    also in a channel that streams: no placeholder, one message at the end.
    With ``cost_footer=True`` the final message ends with the turn's cost and
    duration (:func:`cost_footer`).
    """

    def __init__(
        self,
        channel: BaseChannel,
        target: str,
        session_id: str,
        message_id: str | None = None,
        *,
        stream: bool = True,
        cost_footer: bool = False,
    ):
        self.channel = channel
        self.target = target
        self.session_id = session_id
        self.message_id = message_id

        # Streaming state
        self._buffer: str = ""
        self._placeholder_id: str | None = None
        self._last_edit: float = 0.0
        self._edit_lock = asyncio.Lock()

        # Set by a tool call: the next text starts a new paragraph.
        self._tool_since_text: bool = False

        # Set by the no_reply tool: the turn posts nothing from here on.
        self._no_reply: bool = False

        self._cost_footer = cost_footer
        # The duration of the footer when the turn reports none.
        self._started = time.monotonic()

        # Precompute capability checks
        self._supports_streaming = (
            stream and ChannelCapability.STREAMING in channel.capabilities
        )
        self._supports_edit = channel.constraints.supports_message_edit
        self._edit_interval = channel.constraints.min_edit_interval
        self._max_len = channel.constraints.max_message_length
        self._supports_interactive = (
            ChannelCapability.INTERACTIVE in channel.capabilities
        )
        self._supports_typing = (
            ChannelCapability.TYPING_INDICATOR in channel.capabilities
        )

    async def initialize(self) -> None:
        """Set up streaming — send placeholder if appropriate."""
        if self._supports_streaming and self._supports_edit:
            self._placeholder_id = await self.channel.send_placeholder(
                self.target, self.session_id,
            )

    async def on_event(self, session_id: str, message: dict[str, Any]) -> None:
        """Handle a broadcaster event. Registered as a broadcaster callback."""
        msg_type = message.get("type")

        # Sub-agent work and agent/queue state are not part of the reply: a
        # channel shows the orchestrator's answer only. (The session channel
        # no longer carries sidechain frames; this guards a mixed deploy.)
        if message.get("parent_tool_use_id"):
            return
        if isinstance(msg_type, str) and (
            msg_type.startswith("agent_")
            or msg_type in ("queue_update", "session_agents")
        ):
            return

        if msg_type == "token":
            await self._handle_token(message.get("content", ""))

        elif msg_type == "tool_use":
            # A channel reply does not show tool calls.
            self._tool_since_text = True

        elif msg_type == "done":
            try:
                await self._handle_done(message)
            except Exception:
                # The turn completed even though its answer was not sent.
                await self._mark_done()
                raise
            await self._mark_done()

        elif msg_type == "error":
            await self._handle_error(message.get("error", "unknown"))

        elif msg_type == "no_reply":
            await self._handle_no_reply()

        elif msg_type == "interaction":
            await self._handle_interaction(message)

        # Other event types (thinking, tool_result, session_*, file_changed,
        # plan_update) are silently consumed for non-web channels. The web
        # channel handles those via its direct broadcaster callback.

    # ------------------------------------------------------------------ #
    #  Event handlers                                                      #
    # ------------------------------------------------------------------ #

    async def _handle_token(self, content: str) -> None:
        if self._no_reply:
            return
        if self._tool_since_text and self._buffer:
            self._buffer += "\n\n"
        self._tool_since_text = False
        self._buffer += content

        if not self._supports_streaming or not self._supports_edit:
            return  # Accumulate for final send

        if not self._placeholder_id:
            return

        now = asyncio.get_event_loop().time()
        if now - self._last_edit < self._edit_interval:
            return  # Rate limited

        display = self._normalize_text(self._buffer)
        if not display:
            return

        async with self._edit_lock:
            # Stamped before the attempt. A failed edit still has to hold the
            # interval, or every later token retries at once and each retry
            # can sleep on a rate limit inside the agent's token loop.
            self._last_edit = asyncio.get_event_loop().time()
            try:
                indicator = STREAMING_INDICATOR
                display = self._truncate(display, reserve=len(indicator))
                await self.channel.edit_message(
                    self.target, self._placeholder_id, display + indicator,
                    throttle=True,
                )
            except Exception:
                pass  # Edit failures are non-fatal

    async def _handle_no_reply(self) -> None:
        """The agent called the ``no_reply`` tool: the turn posts nothing,
        neither the text before the call nor the text after it. The
        placeholder goes now, not when the turn ends."""
        self._no_reply = True
        self._buffer = ""
        await self._delete_placeholder()

    async def _delete_placeholder(self) -> None:
        """Delete the placeholder, when there is one. A failure leaves it."""
        async with self._edit_lock:
            placeholder_id, self._placeholder_id = self._placeholder_id, None
            if placeholder_id is None:
                return
            try:
                await self.channel.delete_message(self.target, placeholder_id)
            except Exception as e:
                logger.debug("Placeholder not deleted in %s: %s", self.target, e)

    async def _handle_done(self, message: dict[str, Any] | None = None) -> None:
        if self._no_reply:
            return
        if not self._normalize_text(self._buffer):
            # A turn without text posts nothing.
            await self._delete_placeholder()
            return
        if self._cost_footer and message is not None:
            footer = cost_footer(
                message.get("cost_usd"),
                message.get("duration_ms"),
                time.monotonic() - self._started,
                estimated_cost_usd=message.get("estimated_cost_usd"),
            )
            if footer:
                self._buffer = self._buffer.rstrip() + "\n\n" + footer
        if self._supports_streaming and self._supports_edit and self._placeholder_id:
            # Send final text as a new message (triggers notification),
            # then delete the streaming placeholder.
            async with self._edit_lock:
                text = self._normalize_text(self._buffer)
                formatted = self.channel.format_response(text)
                placeholder_id = self._placeholder_id
                try:
                    await self.channel.send(OutboundMessage(
                        target=self.target,
                        text=formatted,
                        session_id=self.session_id,
                    ))
                except Exception:
                    # Send failed → fallback to final edit (keep placeholder)
                    try:
                        await self.channel.edit_message(
                            self.target, placeholder_id, self._truncate(text),
                        )
                    except Exception:
                        pass
                    return
                # Sent OK → delete placeholder
                try:
                    await self.channel.delete_message(self.target, placeholder_id)
                except Exception:
                    pass  # Duplicate is better than lost response
        else:
            # No placeholder exists: the channel does not stream, the turn
            # does not, the channel cannot edit, or the placeholder was not
            # created. Nothing has shown the response yet, so send it as one
            # message.
            text = self._normalize_text(self._buffer)
            formatted = self.channel.format_response(text)
            await self.channel.send(OutboundMessage(
                target=self.target,
                text=formatted,
                session_id=self.session_id,
            ))

    async def _mark_done(self) -> None:
        if not self._supports_typing or self.message_id is None:
            return
        try:
            await self.channel.send_done(self.target, self.message_id)
        except Exception as e:
            logger.debug("Done mark failed for %s: %s", self.target, e)

    async def _handle_error(self, error: str) -> None:
        if self._no_reply:
            # The turn posts nothing, so its failure is not posted either.
            # The error stays in the session.
            return
        error_text = f"Error: {error}"
        if self._supports_streaming and self._supports_edit and self._placeholder_id:
            async with self._edit_lock:
                placeholder_id = self._placeholder_id
                try:
                    await self.channel.send(OutboundMessage(
                        target=self.target,
                        text=error_text,
                        session_id=self.session_id,
                    ))
                except Exception:
                    try:
                        await self.channel.edit_message(
                            self.target, placeholder_id, error_text,
                        )
                    except Exception:
                        pass
                    return
                try:
                    await self.channel.delete_message(self.target, placeholder_id)
                except Exception:
                    pass
        else:
            await self.channel.send(OutboundMessage(
                target=self.target,
                text=error_text,
                session_id=self.session_id,
            ))

    async def _handle_interaction(self, message: dict[str, Any]) -> None:
        if self._supports_interactive:
            await self.channel.send_interaction(
                target=self.target,
                session_id=self.session_id,
                interaction_id=message.get("interaction_id", ""),
                interaction_type=message.get("interaction_type", ""),
                tool_name=message.get("tool_name", ""),
                tool_input=message.get("tool_input", {}),
            )

    # ------------------------------------------------------------------ #
    #  Helpers                                                             #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _normalize_text(text: str) -> str:
        """Strip leading/trailing whitespace and collapse excessive blank lines."""
        text = text.strip()
        text = re.sub(r"\n{3,}", "\n\n", text)
        return text

    def _truncate(self, text: str, reserve: int = 0) -> str:
        """Truncate text to max message length if constrained.

        Args:
            reserve: Characters to reserve at the end (e.g. for streaming indicator).
        """
        limit = self._max_len
        if not limit:
            return text
        effective = limit - reserve
        if len(text) > effective:
            return text[:effective]
        return text


def _format_duration(seconds: float) -> str:
    s = int(seconds)
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m"
    return f"{s // 3600}h {s % 3600 // 60:02d}m"


def cost_footer(
    cost_usd: Any, duration_ms: Any, elapsed_s: float,
    *, estimated_cost_usd: Any = None,
) -> str:
    """The last line of a channel reply: ``— ⏱ 4m · $1.56``.

    *cost_usd* is the turn's billed cost. Without one the line shows the
    API-equivalent estimate as ``~$1.56`` (*estimated_cost_usd*: Codex on a
    ChatGPT plan), else the duration only. The duration is the turn's own (*duration_ms*), else the
    time since the message arrived (*elapsed_s*). Values that are not finite
    non-negative numbers are left out.
    """
    def number(value: Any) -> float | None:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        value = float(value)
        return value if math.isfinite(value) and value >= 0 else None

    duration_ms = number(duration_ms)
    seconds = duration_ms / 1000 if duration_ms is not None else number(elapsed_s)
    cost = number(cost_usd)
    estimate = number(estimated_cost_usd)
    parts = []
    if seconds is not None:
        parts.append(f"⏱ {_format_duration(seconds)}")
    if cost is not None:
        parts.append(f"${cost:.2f}")
    elif estimate is not None:
        parts.append(f"~${estimate:.2f}")
    return "— " + " · ".join(parts) if parts else ""

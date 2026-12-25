"""The cost footer of channel replies (``agent.cost_footer``).

With the switch on, a channel reply ends with the turn's booked cost and its
duration, ``— ⏱ 4m · $1.56``, from the turn's ``done`` event. Off (the
default), replies are unchanged. A turn that posts nothing gets no footer.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from nerve.channels.base import ChannelCapability, ChannelConstraints
from nerve.channels.router import ChannelRouter
from nerve.channels.stream_adapter import StreamAdapter, cost_footer
from nerve.config import AgentConfig


def _adapter(*, streaming: bool = False, footer: bool = True) -> tuple[StreamAdapter, MagicMock]:
    channel = MagicMock()
    channel.capabilities = ChannelCapability.SEND_TEXT
    if streaming:
        channel.capabilities |= ChannelCapability.STREAMING
    channel.constraints = ChannelConstraints(
        max_message_length=4000, supports_message_edit=streaming,
    )
    channel.format_response = lambda text: text
    channel.send = AsyncMock()
    channel.send_placeholder = AsyncMock(return_value="1.1" if streaming else None)
    channel.edit_message = AsyncMock()
    channel.delete_message = AsyncMock()
    return StreamAdapter(channel, "C1", "s1", cost_footer=footer), channel


@pytest.mark.parametrize("cost, duration_ms, elapsed, line", [
    (1.5612, 240_000, 1.0, "— ⏱ 4m · $1.56"),
    (0.004, 12_400, 1.0, "— ⏱ 12s · $0.00"),
    (3.2, 3_780_000, 1.0, "— ⏱ 1h 03m · $3.20"),
    # No duration from the turn: the time since the message arrived.
    (0.5, None, 75.0, "— ⏱ 1m · $0.50"),
    # No cost: the duration only.
    (None, 30_000, 1.0, "— ⏱ 30s"),
    # Values that are no numbers are left out.
    ("1.0", "x", float("nan"), ""),
    (True, -5, 2.0, "— ⏱ 2s"),
])
def test_the_footer_line(cost, duration_ms, elapsed, line):
    assert cost_footer(cost, duration_ms, elapsed) == line


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_a_reply_ends_with_the_footer(streaming):
    adapter, channel = _adapter(streaming=streaming)
    await adapter.initialize()
    await adapter.on_event("s1", {"type": "token", "content": "All green.\n"})
    await adapter.on_event("s1", {"type": "done", "cost_usd": 0.72, "duration_ms": 61_000})
    [call] = channel.send.await_args_list
    assert call.args[0].text == "All green.\n\n— ⏱ 1m · $0.72"
    # The streamed edits never show it.
    for edit in channel.edit_message.await_args_list:
        assert "⏱" not in edit.args[2]


@pytest.mark.asyncio
async def test_the_footer_is_off_by_default():
    channel = _adapter()[1]
    adapter = StreamAdapter(channel, "C1", "s1")
    await adapter.on_event("s1", {"type": "token", "content": "All green."})
    await adapter.on_event("s1", {"type": "done", "cost_usd": 0.72, "duration_ms": 61_000})
    [call] = channel.send.await_args_list
    assert call.args[0].text == "All green."


@pytest.mark.asyncio
@pytest.mark.parametrize("events", [
    [],                                                        # no text
    [{"type": "token", "content": "x"}, {"type": "no_reply"}],  # no_reply
])
async def test_a_turn_that_posts_nothing_gets_no_footer(events):
    adapter, channel = _adapter()
    for event in events:
        await adapter.on_event("s1", event)
    await adapter.on_event("s1", {"type": "done", "cost_usd": 0.72})
    channel.send.assert_not_awaited()


@pytest.mark.parametrize("value, on", [
    (True, True), (False, False),
    # A mock engine or a config without the switch: off.
    (MagicMock(), False), (None, False),
])
def test_the_router_reads_the_switch_strictly(value, on):
    engine = MagicMock()
    engine.config.agent.cost_footer = value
    assert ChannelRouter(engine)._cost_footer() is on


@pytest.mark.parametrize("raw, on", [
    ({}, False), ({"cost_footer": True}, True), ({"cost_footer": "false"}, False),
    ({"cost_footer": "true"}, True),
])
def test_the_config_switch(raw, on):
    assert AgentConfig.from_dict(raw).cost_footer is on

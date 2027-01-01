"""The cost footer of channel replies (``agent.cost_footer``).

With the switch on, a channel reply ends with the turn's booked cost and its
duration, ``— ⏱ 4m · $1.56``, from the turn's ``done`` event. Off (the
default), replies are unchanged. A turn that posts nothing gets no footer. An
API-equivalent estimate is marked, ``~$1.56``. Telegram, which cuts a long
reply at a fixed length, keeps the line in one message.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from nerve.channels.base import ChannelCapability, ChannelConstraints, OutboundMessage
from nerve.channels.router import ChannelRouter
from nerve.channels.stream_adapter import StreamAdapter, cost_footer
from nerve.channels.telegram import MAX_MSG_LEN, TelegramChannel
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


@pytest.mark.parametrize("cost, estimate, line", [
    (None, 1.5612, "— ⏱ 4m · ~$1.56"),
    (0.5, 1.5612, "— ⏱ 4m · $0.50"),
    (None, None, "— ⏱ 4m"),
])
def test_an_estimate_is_marked_and_shown_only_without_a_billed_cost(cost, estimate, line):
    assert cost_footer(cost, 240_000, 1.0, estimated_cost_usd=estimate) == line


@pytest.mark.asyncio
async def test_a_reply_with_an_estimate_only_marks_it():
    adapter, channel = _adapter()
    await adapter.on_event("s1", {"type": "token", "content": "All green."})
    await adapter.on_event("s1", {
        "type": "done", "estimated_cost_usd": 0.72, "duration_ms": 61_000,
    })
    [call] = channel.send.await_args_list
    assert call.args[0].text == "All green.\n\n— ⏱ 1m · ~$0.72"


FOOTER = "— ⏱ 4m · $1.56"


async def _telegram_messages(text: str) -> list[str]:
    """The messages that Telegram gets for a reply with this text."""
    channel = TelegramChannel(lambda: MagicMock(), MagicMock())
    channel._record_reply_route = AsyncMock()
    channel._app = MagicMock()
    channel._app.bot.send_message = AsyncMock(return_value=SimpleNamespace(message_id=1))
    await channel.send(OutboundMessage(target="42", text=text, session_id="s1"))
    return [call.kwargs["text"] for call in channel._app.bot.send_message.await_args_list]


@pytest.mark.asyncio
@pytest.mark.parametrize("messages", [1, 2])
@pytest.mark.parametrize("room", range(-3, len(FOOTER) + 3))
async def test_telegram_never_splits_the_footer(messages, room):
    """*room*: how many characters of the footer line fit before the cut."""
    body = "x" * (messages * MAX_MSG_LEN - room - 2)
    text = f"{body}\n\n{FOOTER}"
    sent = await _telegram_messages(text)
    assert "".join(sent) == text
    assert all(chunk.strip() and len(chunk) <= MAX_MSG_LEN for chunk in sent)
    assert sent[-1].endswith(FOOTER)
    if 0 < room < len(FOOTER):
        assert sent[-1] == FOOTER


@pytest.mark.asyncio
@pytest.mark.parametrize("text", [
    "x" * (2 * MAX_MSG_LEN + 5),                       # one line
    "a\n" + "x" * (MAX_MSG_LEN + 5),                   # a last line too long for one message
    "x" * MAX_MSG_LEN + "\n" + "y" * MAX_MSG_LEN,      # only the line break before it
])
async def test_telegram_cuts_other_long_text_at_the_limit(text):
    sent = await _telegram_messages(text)
    assert sent == [text[i:i + MAX_MSG_LEN] for i in range(0, len(text), MAX_MSG_LEN)]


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

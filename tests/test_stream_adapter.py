"""Channel replies show the orchestrator's answer text only.

A channel reply shows no tool calls. The session channel no longer carries
sub-agent frames, but a channel reply must not pick up a sub-agent's text,
nor agent and queue state, even from a mixed deploy.

A channel with a typing indicator gets the done mark of the message that a
completed turn answered, after the answer, also when the answer could not be
sent, and none for a failed or stopped turn.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from nerve.channels.base import ChannelCapability, ChannelConstraints, OutboundRefused
from nerve.channels.hosted.channel import HostedChannel
from nerve.channels.hosted.operations import OperationFailed
from nerve.channels.stream_adapter import StreamAdapter


def _adapter(
    *, streaming: bool = False, typing: bool = False, message_id: str | None = None,
) -> tuple[StreamAdapter, MagicMock]:
    channel = MagicMock()
    channel.capabilities = ChannelCapability.SEND_TEXT
    if streaming:
        channel.capabilities |= ChannelCapability.STREAMING
    if typing:
        channel.capabilities |= ChannelCapability.TYPING_INDICATOR
    channel.constraints = ChannelConstraints(
        max_message_length=4000, supports_message_edit=streaming,
    )
    channel.format_response = lambda text: text
    channel.send = AsyncMock()
    channel.send_placeholder = AsyncMock(return_value=None)
    channel.edit_message = AsyncMock()
    channel.delete_message = AsyncMock()
    channel.send_done = AsyncMock()
    return StreamAdapter(channel, "C1", "s1", message_id), channel


@pytest.mark.asyncio
async def test_parent_tagged_events_are_ignored():
    adapter, channel = _adapter()
    await adapter.on_event("s1", {"type": "token", "content": "Answer. "})
    await adapter.on_event("s1", {
        "type": "token", "content": "sub-agent text", "parent_tool_use_id": "toolu_A",
    })
    await adapter.on_event("s1", {
        "type": "tool_use", "tool": "Bash", "parent_tool_use_id": "toolu_A",
    })
    await adapter.on_event("s1", {"type": "token", "content": "Done."})
    await adapter.on_event("s1", {"type": "done"})
    [call] = channel.send.await_args_list
    assert call.args[0].text == "Answer. Done."


@pytest.mark.asyncio
@pytest.mark.parametrize("message", [
    {"type": "agent_update", "session_id": "s1", "agents": [], "summary": {}},
    {"type": "agent_event", "session_id": "s1", "agent_id": "ag_1", "item": {"kind": "text"}},
    {"type": "queue_update", "session_id": "s1", "queue": []},
    {"type": "session_agents", "session_id": "s1", "background_count": 1,
     "has_background_tasks": True},
    # A parent-tagged terminal frame must not end the reply either.
    {"type": "done", "parent_tool_use_id": "toolu_A"},
    {"type": "error", "error": "boom", "parent_tool_use_id": "toolu_A"},
])
async def test_agent_and_queue_state_is_ignored(message):
    adapter, channel = _adapter()
    await adapter.on_event("s1", {"type": "token", "content": "Answer."})
    await adapter.on_event("s1", message)
    channel.send.assert_not_awaited()
    await adapter.on_event("s1", {"type": "done"})
    [call] = channel.send.await_args_list
    assert call.args[0].text == "Answer."


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_tool_calls_do_not_show_in_a_reply(streaming):
    adapter, channel = _adapter(streaming=streaming)
    if streaming:
        adapter._placeholder_id = "1.1"
    await adapter.on_event("s1", {"type": "tool_use", "tool": "Read"})
    await adapter.on_event("s1", {"type": "token", "content": "Checking."})
    for tool in ("Bash", "Bash", "mcp__nerve__skill_get"):
        await adapter.on_event("s1", {"type": "tool_use", "tool": tool})
    await adapter.on_event("s1", {"type": "token", "content": "Found "})
    await adapter.on_event("s1", {"type": "token", "content": "it."})
    await adapter.on_event("s1", {"type": "done"})
    [call] = channel.send.await_args_list
    assert call.args[0].text == "Checking.\n\nFound it."
    for edit in channel.edit_message.await_args_list:
        assert "Bash" not in edit.args[2]
        assert "Read" not in edit.args[2]


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_a_completed_turn_marks_its_message_after_the_answer(streaming):
    adapter, channel = _adapter(streaming=streaming, typing=True, message_id="1.5")
    if streaming:
        adapter._placeholder_id = "1.6"
    order = MagicMock()
    order.attach_mock(channel.send, "send")
    order.attach_mock(channel.send_done, "send_done")
    await adapter.on_event("s1", {"type": "token", "content": "All green."})
    await adapter.on_event("s1", {"type": "done"})
    assert [name for name, _, _ in order.mock_calls] == ["send", "send_done"]
    channel.send_done.assert_awaited_once_with("C1", "1.5")


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    OutboundRefused("no such message"),
    OperationFailed("delete", "unavailable", "provider_unavailable"),
])
async def test_hosted_placeholder_cleanup_logs_failure_and_finishes_the_turn(caplog, failure):
    adapter, channel = _adapter(streaming=True, typing=True, message_id="1.5")
    adapter._placeholder_id = "1.6"
    channel._provider = "slack"
    channel.remove_message = AsyncMock(side_effect=failure)
    channel.delete_message = HostedChannel.delete_message.__get__(channel)

    await adapter.on_event("s1", {"type": "token", "content": "All green."})
    await adapter.on_event("s1", {"type": "done"})

    channel.remove_message.assert_awaited_once_with("C1", "1.6", placeholder=True)
    assert "Hosted slack delete in C1 failed" in caplog.text
    channel.send.assert_awaited_once()
    channel.send_done.assert_awaited_once_with("C1", "1.5")


@pytest.mark.asyncio
async def test_a_completed_turn_without_an_answer_is_marked_too():
    adapter, channel = _adapter(typing=True, message_id="1.5")
    await adapter.on_event("s1", {"type": "done"})
    channel.send.assert_not_awaited()
    channel.send_done.assert_awaited_once_with("C1", "1.5")


@pytest.mark.asyncio
async def test_a_completed_turn_whose_answer_fails_is_marked_too():
    adapter, channel = _adapter(typing=True, message_id="1.5")
    channel.send.side_effect = RuntimeError("rate limited")
    await adapter.on_event("s1", {"type": "token", "content": "All green."})
    with pytest.raises(RuntimeError):
        await adapter.on_event("s1", {"type": "done"})
    channel.send_done.assert_awaited_once_with("C1", "1.5")


@pytest.mark.asyncio
async def test_a_turn_stopped_while_its_answer_is_sent_is_not_marked():
    adapter, channel = _adapter(typing=True, message_id="1.5")
    channel.send.side_effect = asyncio.CancelledError
    await adapter.on_event("s1", {"type": "token", "content": "All green."})
    with pytest.raises(asyncio.CancelledError):
        await adapter.on_event("s1", {"type": "done"})
    channel.send_done.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("typing", "message_id", "event"), [
    (True, "1.5", {"type": "error", "error": "boom"}),
    (True, "1.5", {"type": "stopped"}),
    (True, None, {"type": "done"}),
    (False, "1.5", {"type": "done"}),
])
async def test_no_done_mark(typing, message_id, event):
    adapter, channel = _adapter(typing=typing, message_id=message_id)
    await adapter.on_event("s1", {"type": "token", "content": "Partial."})
    await adapter.on_event("s1", event)
    channel.send_done.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_done_mark_does_not_fail_the_turn():
    adapter, channel = _adapter(typing=True, message_id="1.5")
    channel.send_done.side_effect = RuntimeError("gateway down")
    await adapter.on_event("s1", {"type": "token", "content": "All green."})
    await adapter.on_event("s1", {"type": "done"})
    [call] = channel.send.await_args_list
    assert call.args[0].text == "All green."

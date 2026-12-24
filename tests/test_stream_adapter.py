"""Channel replies show the orchestrator's answer text only.

A channel reply shows no tool calls. The session channel no longer carries
sub-agent frames, but a channel reply must not pick up a sub-agent's text,
nor agent and queue state, even from a mixed deploy.

A channel with a typing indicator gets the done mark of the message that a
completed turn answered, after the answer, also when the answer could not be
sent, and none for a failed or stopped turn.

A turn without text posts nothing, and its placeholder is deleted. After the
``no_reply`` event, which the ``no_reply`` tool sends, the turn posts
nothing whatever it holds: no text, no error, and the placeholder goes at
once. A turn that does not stream its answer (``stream=False``) has no
placeholder, also in a channel that streams.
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
    stream: bool = True,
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
    return StreamAdapter(channel, "C1", "s1", message_id, stream=stream), channel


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


@pytest.mark.asyncio
async def test_a_streamed_turn_without_text_deletes_its_placeholder_and_posts_nothing():
    adapter, channel = _adapter(streaming=True, typing=True, message_id="1.5")
    channel.send_placeholder.return_value = "1.6"
    await adapter.initialize()
    await adapter.on_event("s1", {"type": "tool_use", "tool": "react"})
    await adapter.on_event("s1", {"type": "token", "content": " \n"})
    await adapter.on_event("s1", {"type": "done"})
    channel.delete_message.assert_awaited_once_with("C1", "1.6")
    channel.send.assert_not_awaited()
    channel.edit_message.assert_not_awaited()
    channel.send_done.assert_awaited_once_with("C1", "1.5")


@pytest.mark.asyncio
async def test_no_reply_deletes_the_placeholder_at_once_and_the_turn_posts_nothing():
    adapter, channel = _adapter(streaming=True, typing=True, message_id="1.5")
    channel.send_placeholder.return_value = "1.6"
    await adapter.initialize()
    await adapter.on_event("s1", {"type": "token", "content": "They are talking to each other."})
    channel.edit_message.assert_awaited_once()

    await adapter.on_event("s1", {"type": "no_reply", "session_id": "s1"})

    channel.delete_message.assert_awaited_once_with("C1", "1.6")
    await adapter.on_event("s1", {"type": "token", "content": "No reply needed."})
    await adapter.on_event("s1", {"type": "done"})
    channel.send.assert_not_awaited()
    channel.edit_message.assert_awaited_once()
    channel.delete_message.assert_awaited_once()
    # The turn completed: its message still gets the done mark.
    channel.send_done.assert_awaited_once_with("C1", "1.5")


@pytest.mark.asyncio
async def test_no_reply_during_an_edit_deletes_the_placeholder_after_the_edit():
    adapter, channel = _adapter(streaming=True)
    channel.send_placeholder.return_value = "1.6"
    await adapter.initialize()
    editing, finish = asyncio.Event(), asyncio.Event()
    order: list[str] = []

    async def _edit(*args, **kwargs) -> None:
        order.append("edit starts")
        editing.set()
        await finish.wait()
        order.append("edit ends")

    async def _delete(*args) -> None:
        order.append("delete")

    channel.edit_message.side_effect = _edit
    channel.delete_message.side_effect = _delete
    # Bounded: an adapter that takes text after the mark waits here for the
    # edit, which this test ends only later.
    async with asyncio.timeout(2):
        token = asyncio.create_task(adapter.on_event("s1", {"type": "token", "content": "Before."}))
        await editing.wait()
        mark = asyncio.create_task(adapter.on_event("s1", {"type": "no_reply", "session_id": "s1"}))
        for _ in range(3):
            await asyncio.sleep(0)
        # The mark waits for the edit, and text that arrives meanwhile is not taken.
        assert not mark.done()
        await adapter.on_event("s1", {"type": "token", "content": "After."})
        finish.set()
        await asyncio.gather(token, mark)
        await adapter.on_event("s1", {"type": "done"})
    assert order == ["edit starts", "edit ends", "delete"]
    channel.send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("flags", [
    {}, {"streaming": True}, {"streaming": True, "stream": False},
], ids=["channel_does_not_stream", "placeholder_was_not_created", "turn_does_not_stream"])
async def test_no_reply_holds_back_the_text_of_a_turn_without_a_placeholder(flags):
    """The text before the call and the text after it. The placeholder of
    the channel that streams was not created: ``send_placeholder`` gave none."""
    adapter, channel = _adapter(**flags)
    await adapter.initialize()
    await adapter.on_event("s1", {"type": "token", "content": "Before."})
    await adapter.on_event("s1", {"type": "no_reply", "session_id": "s1"})
    await adapter.on_event("s1", {"type": "tool_use", "tool": "Read"})
    await adapter.on_event("s1", {"type": "token", "content": "After."})
    await adapter.on_event("s1", {"type": "done"})
    channel.send.assert_not_awaited()
    channel.delete_message.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_a_turn_that_fails_after_no_reply_posts_no_error(streaming):
    adapter, channel = _adapter(streaming=streaming)
    channel.send_placeholder.return_value = "1.6" if streaming else None
    await adapter.initialize()
    await adapter.on_event("s1", {"type": "no_reply", "session_id": "s1"})
    await adapter.on_event("s1", {"type": "error", "error": "boom"})
    channel.send.assert_not_awaited()
    channel.edit_message.assert_not_awaited()
    # The placeholder went with the call, and the error does not ask again.
    assert channel.delete_message.await_count == (1 if streaming else 0)


@pytest.mark.asyncio
async def test_a_placeholder_that_cannot_be_deleted_does_not_fail_the_turn():
    adapter, channel = _adapter(streaming=True, typing=True, message_id="1.5")
    channel.send_placeholder.return_value = "1.6"
    channel.delete_message.side_effect = RuntimeError("gateway down")
    await adapter.initialize()
    await adapter.on_event("s1", {"type": "no_reply", "session_id": "s1"})
    await adapter.on_event("s1", {"type": "done"})
    channel.delete_message.assert_awaited_once_with("C1", "1.6")
    channel.send.assert_not_awaited()
    channel.send_done.assert_awaited_once_with("C1", "1.5")


@pytest.mark.asyncio
async def test_a_turn_that_does_not_stream_has_no_placeholder_in_a_channel_that_streams():
    adapter, channel = _adapter(streaming=True, stream=False)
    await adapter.initialize()
    channel.send_placeholder.assert_not_awaited()
    await adapter.on_event("s1", {"type": "token", "content": "All "})
    await adapter.on_event("s1", {"type": "token", "content": "green."})
    channel.edit_message.assert_not_awaited()
    await adapter.on_event("s1", {"type": "done"})
    [call] = channel.send.await_args_list
    assert call.args[0].text == "All green."
    channel.delete_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_turn_that_does_not_stream_and_has_no_text_posts_nothing():
    adapter, channel = _adapter(streaming=True, stream=False)
    await adapter.initialize()
    await adapter.on_event("s1", {"type": "done"})
    channel.send_placeholder.assert_not_awaited()
    channel.send.assert_not_awaited()

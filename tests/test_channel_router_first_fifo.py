"""FIFO admissions while an explicitly opened session waits for its first input."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nerve.channels.base import ChannelCapability, InboundMessage
from nerve.channels.router import ChannelRouter


@pytest.mark.asyncio
@pytest.mark.parametrize("has_body", [True, False])
@pytest.mark.parametrize("cancel_waiter", [False, True])
async def test_first_message_reservation_preserves_prior_admissions(
    monkeypatch, has_body, cancel_waiter,
):
    channel_key = "telegram:123"
    engine = SimpleNamespace(sessions=SimpleNamespace(
        turn_tasks_snapshot=lambda: {},
        get_last_session=AsyncMock(return_value="previous"),
        get_or_create=AsyncMock(),
        set_active_session=AsyncMock(),
    ))
    router = ChannelRouter(engine)
    router.register(SimpleNamespace(name="telegram", capabilities=ChannelCapability(0)))
    router.BATCH_DEBOUNCE = 0
    _, _, session_id = await router.replace_active_session(
        channel_key, source="telegram", first_message=True,
    )
    queued = asyncio.Event()
    discard_queued = asyncio.Event()
    callers = []
    first = router._first_messages[session_id]
    dispatched = []
    release = router.release_first_message
    shield = asyncio.shield

    def inbound(text, target=session_id):
        return InboundMessage(
            channel_name="telegram", channel_key=channel_key, sender_id="123",
            text=text, session_id=target, activate_session=False,
        )

    def spawn(text, *, first_message=False):
        task = asyncio.create_task(router.handle_message(inbound(text), first_message=first_message))
        callers.append(task)
        return task

    def wait_first(future):
        if future is first:
            current = asyncio.current_task()
            if current is earlier:
                queued.set()
            elif current is discarded:
                discard_queued.set()
        return shield(future)

    def release_with_racer(_session_id):
        # C runs before the older waiter B resumes from shield().
        spawn("C")
        release(_session_id)

    async def single(_channel, msg, target):
        dispatched.append((target, msg.text))
        return "ok"

    async def batch(_channel, messages, target):
        dispatched.extend((target, msg.text) for msg, _ in messages)
        return "ok"

    monkeypatch.setattr(asyncio, "shield", wait_first)
    monkeypatch.setattr(router, "release_first_message", release_with_racer)
    monkeypatch.setattr(router, "_run_single", single)
    monkeypatch.setattr(router, "_run_batch", batch)
    discarded = None
    earlier = spawn("B")
    try:
        await asyncio.wait_for(queued.wait(), 2)
        if cancel_waiter:
            discarded = spawn("discard")
            await asyncio.wait_for(discard_queued.wait(), 2)
            discarded.cancel()
            with pytest.raises(asyncio.CancelledError):
                await discarded

        # Another target can deliver without waiting for this session's body.
        assert await asyncio.wait_for(
            router.handle_message(inbound("independent", "previous")), 2,
        ) == "ok"
        assert dispatched == [("previous", "independent")]

        if has_body:
            assert await asyncio.wait_for(spawn("A", first_message=True), 2) == "ok"
        else:
            # /new may abandon its body before it ever reaches the router.
            router.release_first_message(session_id)

        assert await asyncio.wait_for(earlier, 2) == "ok"
        assert await asyncio.wait_for(callers[-1], 2) == "ok"
        expected = ["A", "B", "C"] if has_body else ["B", "C"]
        assert [text for target, text in dispatched if target == session_id] == expected
        assert session_id not in router._first_messages
        assert session_id not in router._pending_batches
    finally:
        release(session_id)
        for caller in callers:
            if not caller.done():
                caller.cancel()
        await asyncio.gather(*callers, return_exceptions=True)

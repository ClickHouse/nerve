"""Cancellation while the channel router collects the first batch."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nerve.channels.base import ChannelCapability, InboundMessage
from nerve.channels.router import ChannelRouter


@pytest.mark.asyncio
@pytest.mark.parametrize("race", ["none", "third", "canceled_follower"])
async def test_canceled_first_message_hands_debounce_to_accepted_follower(monkeypatch, race):
    channel_key = "telegram:123"
    engine = SimpleNamespace(sessions=SimpleNamespace(
        turn_tasks_snapshot=lambda: {},
        get_last_session=AsyncMock(return_value="previous"),
        get_or_create=AsyncMock(),
        set_active_session=AsyncMock(),
    ))
    router = ChannelRouter(engine)
    router.register(SimpleNamespace(name="telegram", capabilities=ChannelCapability(0)))
    router.BATCH_DEBOUNCE = 15
    _, _, session_id = await router.replace_active_session(
        channel_key, source="telegram", first_message=True,
    )
    first_sleep = asyncio.Event()
    keep_sleeping = asyncio.Event()
    accepted = asyncio.Event()
    abandoned = asyncio.Event()
    dispatched = []
    real_sleep = asyncio.sleep

    async def sleep(delay):
        if delay == router.BATCH_DEBOUNCE:
            if not first_sleep.is_set():
                first_sleep.set()
                await keep_sleeping.wait()
            return
        await real_sleep(delay)

    def note_message(_session_id, message):
        if message.text == "reply":
            accepted.set()
        if message.text == "canceled reply":
            abandoned.set()

    async def single(_channel, message, _session_id):
        dispatched.append(message.text)
        return "done"

    async def batch(_channel, messages, _session_id):
        dispatched.extend(message.text for message, _ in messages)
        return "done"

    def inbound(text):
        return InboundMessage(
            channel_name="telegram", channel_key=channel_key, sender_id="123", text=text,
            session_id=session_id, activate_session=False,
        )

    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(router, "_note_message_context", note_message)
    monkeypatch.setattr(router, "_run_single", single)
    monkeypatch.setattr(router, "_run_batch", batch)

    driver = asyncio.create_task(router.handle_message(inbound("/new body"), first_message=True))
    callers = [driver]
    try:
        await asyncio.wait_for(first_sleep.wait(), 2)
        reply = asyncio.create_task(router.handle_message(inbound("reply")))
        callers.append(reply)
        await asyncio.wait_for(accepted.wait(), 2)
        if race == "canceled_follower":
            canceled = asyncio.create_task(router.handle_message(inbound("canceled reply")))
            callers.append(canceled)
            await asyncio.wait_for(abandoned.wait(), 2)
            canceled.cancel()
            with pytest.raises(asyncio.CancelledError):
                await canceled

        driver.cancel()
        expected = ["reply"]
        if race != "none":
            third = asyncio.create_task(router.handle_message(inbound("third")))
            callers.append(third)
            expected.append("third")
        with pytest.raises(asyncio.CancelledError):
            await driver

        assert await asyncio.wait_for(reply, 2) == "done"
        if race != "none":
            assert await asyncio.wait_for(third, 2) == "done"
        assert dispatched == expected
        assert session_id not in router._pending_batches
        assert session_id not in router._first_messages
    finally:
        keep_sleeping.set()
        for caller in callers:
            if not caller.done():
                caller.cancel()
        await asyncio.gather(*callers, return_exceptions=True)

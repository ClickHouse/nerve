"""A channel reply holds the events of its own run only.

The router gives the engine the channel's stream adapter as the listener of
the run (``AgentEngine.run(listener=...)``). The engine puts it on the
session's channel while the run holds the session's run lock, and takes it
off before the lock goes to the next run. A channel message that waits in
the turn queue behind a web turn thus gets none of the web turn's text or
questions, and a web turn queued behind a channel turn sends nothing to the
channel. Autonomous turns that the run's pre-query drain runs do not go to
the channel either.
"""

from __future__ import annotations

import asyncio
import contextlib

import pytest

from nerve.agent.backends import events as ev
from nerve.agent.engine import AgentEngine
from nerve.agent.streaming import broadcaster
from nerve.channels.base import BaseChannel, ChannelCapability, InboundMessage
from nerve.channels.router import ChannelRouter
from nerve.config import NerveConfig

SID = "s-listener"
LISTENER_ID = "fakechat:C1"


class _Chat(BaseChannel):
    """A chat app channel with text and buttons, without streaming."""

    def __init__(self) -> None:
        self.sent: list[str] = []
        self.asked: list[str] = []

    @property
    def name(self) -> str:
        return "fakechat"

    @property
    def capabilities(self) -> ChannelCapability:
        return ChannelCapability.SEND_TEXT | ChannelCapability.INTERACTIVE

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def send(self, message) -> None:
        self.sent.append(message.text)

    async def send_interaction(self, target, session_id, interaction_id, *args, **kwargs) -> None:
        self.asked.append(interaction_id)


class _Client:
    """A runtime whose turn answers "reply to <prompt>" when it is released."""

    native_session_id = "native-l"
    model = "claude-test"

    def __init__(self, idle: list[list] | None = None) -> None:
        self.prompts: list[str] = []
        self._idle = list(idle or [])
        self._turn_end: asyncio.Event | None = None
        # Called when the engine reads a buffered batch, as a tool call of
        # the autonomous turn would run then.
        self.on_idle_batch = lambda: None

    def release(self) -> None:
        if self._turn_end is not None:
            self._turn_end.set()

    async def wait_turns(self, n: int) -> None:
        async def _until():
            while len(self.prompts) < n or self._turn_end is None or self._turn_end.is_set():
                await asyncio.sleep(0.01)
        await asyncio.wait_for(_until(), timeout=5)

    async def start_turn(self, turn) -> None:
        self.prompts.append(turn.text.split("\n\n<system-reminder>")[0])

    async def receive_turn(self):
        end = self._turn_end = asyncio.Event()
        prompt = self.prompts[-1]
        await end.wait()
        yield ev.TextDelta(text=f"reply to {prompt}")
        yield ev.TurnCompleted(native_session_id="native-l")

    def is_alive(self) -> bool:
        return True

    async def disconnect(self, timeout: float = 5.0) -> None:
        pass

    def try_receive_idle_events(self):
        if not self._idle:
            return None
        self.on_idle_batch()
        return self._idle.pop(0)

    async def receive_idle_events(self, timeout):
        if self._idle:
            return self._idle.pop(0)
        await asyncio.sleep(timeout if timeout is not None else 3600)
        raise asyncio.TimeoutError

    def buffer_used(self) -> int:
        return 0


async def _setup(db, tmp_path, monkeypatch, client: _Client) -> tuple[AgentEngine, _Chat]:
    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True, exist_ok=True)
    cfg = NerveConfig.from_dict({"workspace": str(workspace), "agent": {"backend": "claude"}})
    engine = AgentEngine(cfg, db)
    await engine.sessions.get_or_create(SID, title="t", source="web", backend="claude", actor=None)

    async def _get_client(sid, source, model, **_kw):
        engine.sessions.set_client(sid, client)
        return client

    engine._get_or_create_client = _get_client
    monkeypatch.setattr(ChannelRouter, "BATCH_DEBOUNCE", 0)
    chat = _Chat()
    engine.router.register(chat)
    return engine, chat


def _channel_message(engine: AgentEngine, text: str) -> asyncio.Task:
    return asyncio.create_task(engine.router.handle_message(InboundMessage(
        channel_name="fakechat", channel_key="fakechat:C1", sender_id="C1",
        text=text, session_id=SID,
    )))


def _web_message(engine: AgentEngine, db, text: str, client_msg_id: str) -> asyncio.Task:
    return asyncio.create_task(engine.run(
        SID, text, source="web", channel="web", origin="web",
        actor=db.system_actor, client_msg_id=client_msg_id,
    ))


async def _wait_queued(engine: AgentEngine, n: int) -> None:
    async def _until():
        while len(engine.queue_view(SID)) < n:
            await asyncio.sleep(0.01)
    await asyncio.wait_for(_until(), timeout=5)


def _channel_listeners() -> list[str]:
    return [cid for cid, _ in broadcaster._listeners.get(SID, []) if cid == LISTENER_ID]


@contextlib.asynccontextmanager
async def _web_client():
    """What a web client of the session gets."""
    seen: list[dict] = []

    async def _cb(_sid, message):
        seen.append(message)

    await broadcaster.register(SID, "web-client", _cb)
    try:
        yield seen
    finally:
        await broadcaster.unregister(SID, "web-client")


async def _finish(client: _Client, *tasks: asyncio.Task) -> None:
    async def _until():
        while not all(t.done() for t in tasks):
            client.release()
            await asyncio.sleep(0.02)
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(_until(), timeout=5)
    for task in tasks:
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task


@pytest.mark.asyncio
async def test_a_channel_message_queued_behind_a_web_turn_gets_only_its_own_reply(
    db, tmp_path, monkeypatch,
):
    client = _Client()
    engine, chat = await _setup(db, tmp_path, monkeypatch, client)
    web = _web_message(engine, db, "web question", "w1")
    await client.wait_turns(1)
    channel = _channel_message(engine, "chat question")
    try:
        await _wait_queued(engine, 1)
        # The web turn asks its person a question while the channel waits.
        await broadcaster.broadcast_interaction(
            SID, "question", "int-web", "AskUserQuestion", {"questions": []},
        )
        client.release()
        assert await asyncio.wait_for(web, timeout=5) == "reply to web question"
        assert chat.sent == []

        await client.wait_turns(2)
        client.release()
        assert await asyncio.wait_for(channel, timeout=5) == "reply to chat question"
        assert chat.sent == ["reply to chat question"]
        assert chat.asked == []
        assert _channel_listeners() == []
        assert engine._turn_listeners == {}
    finally:
        await _finish(client, web, channel)


@pytest.mark.asyncio
async def test_a_web_turn_queued_behind_a_channel_turn_sends_nothing_to_the_channel(
    db, tmp_path, monkeypatch,
):
    client = _Client()
    engine, chat = await _setup(db, tmp_path, monkeypatch, client)
    at_start: list[list[str]] = []
    async with _web_client() as seen:
        channel = _channel_message(engine, "chat question")
        await client.wait_turns(1)
        assert _channel_listeners() == [LISTENER_ID]

        async def _started(_sid, message):
            # The web run holds the run lock from here.
            removed = message.get("removed") or []
            if message.get("type") == "queue_update" and any(
                r["client_msg_id"] == "w1" and r["reason"] == "started" for r in removed
            ):
                at_start.append(_channel_listeners())

        await broadcaster.register(SID, "start-check", _started)
        web = _web_message(engine, db, "web question", "w1")
        try:
            await _wait_queued(engine, 1)
            client.release()
            assert await asyncio.wait_for(channel, timeout=5) == "reply to chat question"
            await client.wait_turns(2)
            client.release()
            assert await asyncio.wait_for(web, timeout=5) == "reply to web question"
            assert chat.sent == ["reply to chat question"]
            assert at_start == [[]]
            # The web client got both turns.
            texts = [m["content"] for m in seen if m.get("type") == "token"]
            assert texts == ["reply to chat question", "reply to web question"]
        finally:
            await broadcaster.unregister(SID, "start-check")
            await _finish(client, channel, web)


@pytest.mark.asyncio
async def test_a_cancelled_channel_run_takes_its_listener_off_and_passes_the_lock(
    db, tmp_path, monkeypatch,
):
    client = _Client()
    engine, chat = await _setup(db, tmp_path, monkeypatch, client)
    channel = _channel_message(engine, "chat question")
    await client.wait_turns(1)
    web = _web_message(engine, db, "web question", "w1")
    try:
        await _wait_queued(engine, 1)
        engine.sessions.turn_task(SID).cancel()
        assert await asyncio.wait_for(channel, timeout=5) == "[Stopped by user]"
        await client.wait_turns(2)
        assert _channel_listeners() == []
        sent = list(chat.sent)
        client.release()
        assert await asyncio.wait_for(web, timeout=5) == "reply to web question"
        assert chat.sent == sent
        assert "reply to web question" not in chat.sent
    finally:
        await _finish(client, channel, web)


@pytest.mark.asyncio
@pytest.mark.parametrize(("batch", "web_sees"), [
    pytest.param([
        ev.SystemEvent(subtype="init"),
        ev.TextDelta(text="background news"),
        ev.TurnCompleted(native_session_id="native-l"),
    ], ["auto_turn", "token", "done"], id="with-a-reply"),
    # Nothing to show and no usage: the drain sends no done for it.
    pytest.param([
        ev.SystemEvent(subtype="init"),
        ev.TurnCompleted(native_session_id="native-l"),
    ], ["auto_turn"], id="without-a-done"),
])
async def test_an_autonomous_turn_that_the_run_drains_first_does_not_go_to_the_channel(
    db, tmp_path, monkeypatch, batch, web_sees,
):
    # A background task settled before the message: its turn is buffered.
    client = _Client(idle=[batch])
    engine, chat = await _setup(db, tmp_path, monkeypatch, client)
    # The channel that a send_file call of the autonomous turn delivers to.
    file_channels: list[str | None] = []
    client.on_idle_batch = lambda: file_channels.append(engine.get_active_channel(SID))
    async with _web_client() as seen:
        channel = _channel_message(engine, "chat question")
        try:
            await client.wait_turns(1)
            # The drain ran the autonomous turn: the web client has it.
            assert [
                m["type"] for m in seen if m["type"] in ("auto_turn", "token", "done")
            ] == web_sees
            assert file_channels == [None]
            assert _channel_listeners() == [LISTENER_ID]
            assert engine.get_active_channel(SID) == "fakechat"
            client.release()
            assert await asyncio.wait_for(channel, timeout=5) == "reply to chat question"
            assert chat.sent == ["reply to chat question"]
        finally:
            await _finish(client, channel)

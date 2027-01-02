"""Steering: a message sent with ``mode="steer"`` goes into the running turn.

While a turn runs on a client that can steer, the message goes to the
runtime and is listed as ``steering`` until the model reads it
(``SteerDelivered``). The turn is then stored in parts: the reply before the
message, the message as a user row, the rest. Where the turn cannot take the
message (no steering, a refusal, a stop) it is queued, and a steer that the
turn did not read is queued when the turn ends.
"""

from __future__ import annotations

import asyncio
import contextlib

import pytest

from nerve import notes
from nerve.agent.backends import events as ev
from nerve.agent.engine import AgentEngine
from nerve.agent.streaming import broadcaster
from nerve.config import NerveConfig, NotificationsConfig
from nerve.notifications.service import NotificationService

SID = "s-steer"


class _Client:
    """A runtime whose turns stream what the test pushes."""

    native_session_id = "native-s"
    model = "gpt-test"

    def __init__(self, *, steers: bool = True, take: bool = True) -> None:
        self.prompts: list[str] = []
        self.steered: list[tuple[str, str]] = []
        self._steers = steers
        self.take = take
        self.events: asyncio.Queue = asyncio.Queue()
        self.interrupts = 0
        self.deliver_then_fail = False
        self.hold_start: asyncio.Event | None = None
        self.ack: asyncio.Event | None = None
        self.arrived: set[str] = set()

    @property
    def supports_steer(self) -> bool:
        return self._steers

    @property
    def interrupt_spares_background(self) -> bool:
        return True

    def arrived_steers(self) -> set[str]:
        return set(self.arrived)

    async def steer(self, turn, client_msg_id: str) -> bool:
        self.steered.append((turn.text, client_msg_id))
        if self.ack is not None:
            await self.ack.wait()
            return True
        if self.deliver_then_fail:
            # The model reads it, then the request gets no clear answer.
            self.push(ev.SteerDelivered(client_msg_id=client_msg_id))
            await asyncio.sleep(0.2)
            return False
        return self.take

    async def interrupt(self, *, cancel_queued: bool = False) -> None:
        self.interrupts += 1
        self.push(ev.TurnCompleted(native_session_id="native-s", status="interrupted"))

    def push(self, *events) -> None:
        for event in events:
            self.events.put_nowait(event)

    def end(self) -> None:
        self.push(ev.TurnCompleted(native_session_id="native-s"))

    async def wait_turns(self, n: int) -> None:
        async def _until():
            while len(self.prompts) < n:
                await asyncio.sleep(0.01)
        await asyncio.wait_for(_until(), timeout=5)

    async def start_turn(self, turn) -> None:
        self.prompts.append(turn.text.split(f"\n\n[nerve:{notes.key()} time ")[0])
        if self.hold_start is not None:
            await self.hold_start.wait()

    async def receive_turn(self):
        while True:
            event = await self.events.get()
            yield event
            if isinstance(event, ev.TurnCompleted):
                return

    def is_alive(self) -> bool:
        return True

    async def disconnect(self, timeout: float = 5.0) -> None:
        pass

    def try_receive_idle_events(self):
        return None

    def buffer_used(self) -> int:
        return 0


async def _engine(db, tmp_path, client: _Client) -> AgentEngine:
    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True, exist_ok=True)
    cfg = NerveConfig.from_dict({"workspace": str(workspace), "agent": {"backend": "claude"}})
    engine = AgentEngine(cfg, db)
    engine._STOP_WAIT_SECONDS = 0.3
    await engine.sessions.get_or_create(SID, title="t", source="web", backend="claude", actor=None)

    async def _get_client(sid, source, model, **_kw):
        engine.sessions.set_client(sid, client)
        return client

    engine._get_or_create_client = _get_client
    return engine


@contextlib.asynccontextmanager
async def _listening():
    seen: list[dict] = []

    async def _cb(_sid, message):
        seen.append(message)

    await broadcaster.register(SID, "test-steer", _cb)
    try:
        yield seen
    finally:
        await broadcaster.unregister(SID, "test-steer")


async def _until(cond, timeout: float = 5) -> None:
    async def _loop():
        while not cond():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(_loop(), timeout=timeout)


async def _rows(db) -> list[tuple[str, str]]:
    return [(r["role"], r["content"]) for r in await db.get_messages(SID)]


async def _settle(client: _Client, *tasks: asyncio.Task) -> None:
    """End every turn until the tasks are done (test cleanup)."""
    async def _loop():
        while not all(t.done() for t in tasks):
            if client.events.empty():
                client.end()
            await asyncio.sleep(0.02)
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(_loop(), timeout=5)
    for task in tasks:
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task


async def _first_turn(engine, client, actor, text="first"):
    task = asyncio.create_task(engine.run(SID, text, channel="web", origin="web", actor=actor, client_msg_id="m1"))
    await client.wait_turns(1)
    await _until(lambda: engine._steer_state()[0].get(SID) is client)
    return task


@pytest.mark.asyncio
async def test_a_steer_goes_into_the_turn_and_splits_the_reply(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    async with _listening() as seen:
        first = await _first_turn(engine, client, alice)
        try:
            client.push(ev.TextDelta(text="Working on it. "))
            reply = await asyncio.wait_for(engine.run(
                SID, "also check the logs", actor=alice, client_msg_id="m2", mode="steer",
            ), timeout=2)
            assert reply == ""
            assert engine.queue_view(SID) == []
            assert [s["client_msg_id"] for s in engine.steering_view(SID)] == ["m2"]
            text, msg_id = client.steered[0]
            assert msg_id == "m2"
            assert text.startswith(f"also check the logs\n\n[nerve:{notes.key()} time ")
            client.push(
                ev.SteerDelivered(client_msg_id="m2"),
                ev.TextDelta(text="The logs are clean."),
            )
            client.end()
            assert await asyncio.wait_for(first, timeout=5) == "The logs are clean."
        finally:
            await _settle(client, first)
    assert await _rows(db) == [
        ("user", "first"),
        ("assistant", "Working on it. "),
        ("user", "also check the logs"),
        ("assistant", "The logs are clean."),
    ]
    rows = await db.get_messages(SID)
    assert rows[1]["blocks"] == [{"type": "text", "content": "Working on it. "}]
    assert rows[2]["actor_id"] == alice.actor_id
    assert rows[3]["blocks"] == [{"type": "text", "content": "The logs are clean."}]
    assert client.prompts == ["first"]
    assert engine.steering_view(SID) == []
    delivered = [m for m in seen if m.get("type") == "steer_delivered"]
    assert delivered == [{
        "type": "steer_delivered", "session_id": SID, "client_msg_id": "m2",
        "content": "also check the logs", "blocks": None,
        "actor_id": alice.actor_id, "retracted_text": "",
    }]
    steering = [
        [s["client_msg_id"] for s in m["steering"]]
        for m in seen if m.get("type") == "queue_update"
    ]
    assert ["m2"] in steering
    assert steering[-1] == []


@pytest.mark.asyncio
async def test_a_refused_steer_is_queued_and_runs_after_the_turn(db, tmp_path):
    alice = db.system_actor
    client = _Client(take=False)
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    second = asyncio.create_task(engine.run(
        SID, "second", actor=alice, client_msg_id="m2", mode="steer",
    ))
    try:
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        assert engine.steering_view(SID) == []
        assert [m for _t, m in client.steered] == ["m2"]
        client.end()
        await client.wait_turns(2)
        assert client.prompts == ["first", "second"]
    finally:
        await _settle(client, first, second)


@pytest.mark.asyncio
@pytest.mark.parametrize("steers,mode", [(True, "queue"), (False, "steer")])
async def test_no_steer_without_steer_mode_or_steering(db, tmp_path, steers, mode):
    alice = db.system_actor
    client = _Client(steers=steers)
    engine = await _engine(db, tmp_path, client)
    first = asyncio.create_task(engine.run(SID, "first", channel="web", origin="web", actor=alice, client_msg_id="m1"))
    await client.wait_turns(1)
    second = asyncio.create_task(engine.run(
        SID, "second", actor=alice, client_msg_id="m2", mode=mode,
    ))
    try:
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        assert client.steered == []
    finally:
        await _settle(client, first, second)
    assert client.prompts == ["first", "second"]


@pytest.mark.asyncio
async def test_a_steer_with_no_turn_runs_as_a_turn(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    task = asyncio.create_task(engine.run(SID, "hello", channel="web", origin="web", actor=alice, client_msg_id="m1", mode="steer"))
    try:
        await client.wait_turns(1)
        assert client.steered == []
    finally:
        await _settle(client, task)


@pytest.mark.asyncio
async def test_a_steer_that_the_turn_did_not_read_runs_next(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    async with _listening() as seen:
        first = await _first_turn(engine, client, alice)
        try:
            await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
            assert [s["client_msg_id"] for s in engine.steering_view(SID)] == ["m2"]
            # The runtime drops input that the model did not read when the
            # turn is interrupted.
            client.push(ev.TurnCompleted(native_session_id="native-s", status="interrupted"))
            await client.wait_turns(2)
            assert client.prompts == ["first", "second"]
            assert engine.steering_view(SID) == []
            queued = [m for m in seen if m.get("type") == "queue_update" and m["queue"]]
            assert queued and queued[0]["queue"][0]["client_msg_id"] == "m2"
        finally:
            await _settle(client, first)
            await _settle(client, *engine.__dict__.get("_requeue_tasks", set()))
    assert [c for r, c in await _rows(db) if r == "user"] == ["first", "second"]


@pytest.mark.asyncio
async def test_a_message_sent_during_a_stop_is_queued(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    # An interrupt that does not end the turn: the stop waits for it.
    client.interrupt = _no_interrupt
    stop = asyncio.create_task(engine.stop_turn(SID))
    second = None
    try:
        await _until(lambda: engine._steer_state()[0].get(SID) is None)
        second = asyncio.create_task(engine.run(
            SID, "second", actor=alice, client_msg_id="m2", mode="steer",
        ))
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        assert client.steered == []
    finally:
        await _settle(client, first, stop, *([second] if second else []))


async def _no_interrupt(*, cancel_queued: bool = False) -> None:
    return None


@pytest.mark.asyncio
async def test_text_that_the_runtime_took_back_is_not_stored(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    async with _listening() as seen:
        first = await _first_turn(engine, client, alice)
        try:
            client.push(ev.TextDelta(text="Riv"))
            await engine.run(SID, "add KIWI", actor=alice, client_msg_id="m2", mode="steer")
            client.push(
                ev.SteerDelivered(client_msg_id="m2", retracted_text="Riv"),
                ev.TextDelta(text="Rivers. KIWI"),
            )
            client.end()
            await asyncio.wait_for(first, timeout=5)
        finally:
            await _settle(client, first)
    # The part before the steer has no reply left: no assistant row for it.
    assert await _rows(db) == [
        ("user", "first"), ("user", "add KIWI"), ("assistant", "Rivers. KIWI"),
    ]
    delivered = [m for m in seen if m.get("type") == "steer_delivered"]
    assert delivered[0]["retracted_text"] == "Riv"


@pytest.mark.asyncio
async def test_text_that_is_not_the_tail_of_one_block_stays_in_content_and_blocks(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    async with _listening() as seen:
        first = await _first_turn(engine, client, alice)
        try:
            # The text to take back spans two text blocks.
            client.push(
                ev.TextDelta(text="Ri"), ev.ThinkingDelta(text="hm"), ev.TextDelta(text="v"),
            )
            await engine.run(SID, "add KIWI", actor=alice, client_msg_id="m2", mode="steer")
            client.push(
                ev.SteerDelivered(client_msg_id="m2", retracted_text="Riv"),
                ev.TextDelta(text="Rivers. KIWI"),
            )
            client.end()
            await asyncio.wait_for(first, timeout=5)
        finally:
            await _settle(client, first)
    rows = await db.get_messages(SID)
    assert [(r["role"], r["content"]) for r in rows] == [
        ("user", "first"), ("assistant", "Riv"), ("user", "add KIWI"),
        ("assistant", "Rivers. KIWI"),
    ]
    texts = [b["content"] for b in rows[1]["blocks"] if b["type"] == "text"]
    assert texts == ["Ri", "v"]
    delivered = [m for m in seen if m.get("type") == "steer_delivered"]
    assert delivered[0]["retracted_text"] == ""


@pytest.mark.asyncio
async def test_a_tool_call_across_the_steer_keeps_its_result(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    try:
        client.push(
            ev.TextDelta(text="Running it."),
            ev.ToolUse(tool_use_id="t1", name="Bash", input={"command": "sleep 12"}),
        )
        await engine.run(SID, "say BANANA too", actor=alice, client_msg_id="m2", mode="steer")
        client.push(
            ev.SteerDelivered(client_msg_id="m2"),
            ev.ToolOutputDelta(tool_use_id="t1", content="do"),
            ev.ToolResult(tool_use_id="t1", content="done", is_error=False),
            ev.TextDelta(text="It printed done. BANANA"),
        )
        client.end()
        await asyncio.wait_for(first, timeout=5)
    finally:
        await _settle(client, first)
    rows = await db.get_messages(SID)
    assert [(r["role"], r["content"]) for r in rows] == [
        ("user", "first"),
        ("assistant", "Running it."),
        ("user", "say BANANA too"),
        ("assistant", "It printed done. BANANA"),
    ]
    tool = [b for b in rows[1]["blocks"] if b["type"] == "tool_call"]
    assert tool[0]["tool_use_id"] == "t1" and tool[0]["result"] == "done"
    assert all(b["type"] == "text" for b in rows[3]["blocks"])


@pytest.mark.asyncio
async def test_two_steers_in_one_turn(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    try:
        client.push(ev.TextDelta(text="One."))
        await engine.run(SID, "APPLE", actor=alice, client_msg_id="m2", mode="steer")
        await engine.run(SID, "PEAR", actor=alice, client_msg_id="m3", mode="steer")
        assert [s["client_msg_id"] for s in engine.steering_view(SID)] == ["m2", "m3"]
        client.push(
            ev.SteerDelivered(client_msg_id="m2"),
            ev.SteerDelivered(client_msg_id="m3"),
            ev.TextDelta(text="APPLE PEAR"),
        )
        client.end()
        await asyncio.wait_for(first, timeout=5)
    finally:
        await _settle(client, first)
    assert await _rows(db) == [
        ("user", "first"), ("assistant", "One."), ("user", "APPLE"),
        ("user", "PEAR"), ("assistant", "APPLE PEAR"),
    ]


@pytest.mark.asyncio
async def test_a_hard_stop_stores_the_parts(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    try:
        client.push(ev.TextDelta(text="Before."))
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="After"))
        await _until(lambda: client.events.empty())
        await asyncio.sleep(0.05)
        client.interrupt = _no_interrupt
        result = await engine.stop_turn(SID)
        assert result["turn"] == "killed"
        await asyncio.wait_for(first, timeout=5)
    finally:
        await _settle(client, first)
    assert await _rows(db) == [
        ("user", "first"), ("assistant", "Before."), ("user", "second"),
        ("assistant", "After\n\n[Stopped by user]"),
    ]


@pytest.mark.asyncio
async def test_a_repeated_steer_runs_once(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    try:
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        assert [m for _t, m in client.steered] == ["m2"]
    finally:
        await _settle(client, first)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend,steer", [("codex", True), ("claude", True), ("antigravity", False)])
async def test_the_snapshot_says_whether_a_new_chat_can_steer(db, tmp_path, backend, steer):
    # No client yet (a new chat, or a chat after a restart): the backend of
    # the session decides.
    engine = AgentEngine(NerveConfig.from_dict({"workspace": str(tmp_path)}), db)
    await engine.sessions.get_or_create("s-new", title="t", source="web", backend=backend, actor=None)
    snap = await engine.agent_snapshot("s-new")
    assert snap["capabilities"]["steer"] is steer


@pytest.mark.asyncio
async def test_the_rows_of_a_steer_have_the_time_the_model_read_it(db, tmp_path, monkeypatch):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    monkeypatch.setattr("nerve.agent.engine._db_timestamp", lambda: "2000-01-01 00:00:01")
    try:
        client.push(ev.TextDelta(text="Before."))
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="After."))
        client.end()
        await asyncio.wait_for(first, timeout=5)
    finally:
        await _settle(client, first)
    # Rows sort by created_at: the turn's first message is newer than the
    # fixed time, so the order is read by id here.
    rows = sorted(await db.get_messages(SID), key=lambda r: r["id"])
    assert [(r["content"], r["created_at"] == "2000-01-01 00:00:01") for r in rows] == [
        ("first", False), ("Before.", True), ("second", True), ("After.", False),
    ]


@pytest.mark.asyncio
async def test_a_steer_that_was_read_is_never_queued(db, tmp_path):
    # The model read the message, then the request failed: it ran once.
    alice = db.system_actor
    client = _Client()
    client.deliver_then_fail = True
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    try:
        # A queued run would wait for the turn: the run returns at once.
        assert await asyncio.wait_for(engine.run(
            SID, "second", actor=alice, client_msg_id="m2", mode="steer",
        ), timeout=2) == ""
        assert engine.queue_view(SID) == []
        client.end()
        await asyncio.wait_for(first, timeout=5)
    finally:
        await _settle(client, first)
    assert client.prompts == ["first"]
    assert [c for r, c in await _rows(db) if r == "user"] == ["first", "second"]


@pytest.mark.asyncio
async def test_the_rows_of_a_split_turn_are_stored_together_or_not_at_all(db, tmp_path, monkeypatch):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    insert = db._insert_message

    async def _failing(session_id, role, content, *args, **kwargs):
        if role == "user" and content == "second":
            raise OSError("disk full")
        return await insert(session_id, role, content, *args, **kwargs)

    first = await _first_turn(engine, client, alice)
    try:
        client.push(ev.TextDelta(text="Before."))
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="After."))
        monkeypatch.setattr(db, "_insert_message", _failing)
        client.end()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(first, timeout=5)
    finally:
        await _settle(client, first)
    # No part of the turn's end: not the reply before the message alone.
    assert await _rows(db) == [("user", "first")]


@pytest.mark.asyncio
async def test_a_stop_during_the_start_of_a_turn_keeps_steering_closed(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    client.hold_start = asyncio.Event()
    client.interrupt = _no_interrupt
    engine = await _engine(db, tmp_path, client)
    first = asyncio.create_task(engine.run(SID, "first", channel="web", origin="web", actor=alice, client_msg_id="m1"))
    stop = second = None
    try:
        await client.wait_turns(1)
        stop = asyncio.create_task(engine.stop_turn(SID))
        await asyncio.sleep(0.05)
        client.hold_start.set()
        await asyncio.sleep(0.05)
        assert engine._steer_state()[0].get(SID) is None
        second = asyncio.create_task(engine.run(
            SID, "second", actor=alice, client_msg_id="m2", mode="steer",
        ))
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        assert client.steered == []
    finally:
        await _settle(client, first, *(t for t in (stop, second) if t))


@pytest.mark.asyncio
@pytest.mark.parametrize("channel,origin", [("telegram", "telegram"), (None, None), ("web", "api")])
async def test_a_turn_from_outside_the_web_chat_takes_no_steer(db, tmp_path, channel, origin):
    # Its reply goes to its own sender (a channel, the REST API, a cron job).
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = asyncio.create_task(engine.run(
        SID, "first", channel=channel, origin=origin, actor=alice, client_msg_id="m1",
    ))
    second = None
    try:
        await client.wait_turns(1)
        second = asyncio.create_task(engine.run(
            SID, "second", channel="web", actor=alice, client_msg_id="m2", mode="steer",
        ))
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        assert client.steered == []
    finally:
        await _settle(client, first, *([second] if second else []))


# The run of each caller that starts a turn itself, as that caller passes it.
_SELF_STARTED = {
    "wakeup": {"source": "wakeup", "internal": True, "bump_updated_at": False},
    "run later": {"source": "cron", "internal": True},
    "after a restart": {"source": "web", "internal": True},
    "session ended": {"source": "wakeup"},
}


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", list(_SELF_STARTED))
async def test_a_turn_that_the_instance_starts_in_a_web_chat_takes_a_steer(db, tmp_path, kind):
    # A fired wakeup, a "Run later" message, the continuation after a
    # restart, the wake-up for an ended turn of a started session: nobody
    # reads the result of the run, its reply goes to the chat only.
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = asyncio.create_task(engine.run(
        SID, "check the deploy", actor=alice, chat_only=True, **_SELF_STARTED[kind],
    ))
    try:
        await client.wait_turns(1)
        await _until(lambda: engine.steer_window(SID) is not None)
        client.push(ev.TextDelta(text="Checking. "))
        # As the WebSocket sends a message of the composer.
        await engine.run(
            SID, "and the logs", channel="web", origin="web", actor=alice,
            client_msg_id="m2", mode="steer", steer_window=engine.steer_window(SID),
        )
        assert [m for _t, m in client.steered] == ["m2"]
        assert engine.queue_view(SID) == []
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="Both are fine."))
        client.end()
        assert await asyncio.wait_for(first, timeout=5) == "Both are fine."
    finally:
        await _settle(client, first)
    assert (await _rows(db))[-3:] == [
        ("assistant", "Checking. "),
        ("user", "and the logs"),
        ("assistant", "Both are fine."),
    ]
    # The message started no turn of its own.
    assert client.prompts == ["check the deploy"]


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["telegram", "cron", "api"])
async def test_a_turn_that_the_instance_starts_outside_the_web_ui_takes_no_steer(
    db, tmp_path, source,
):
    # The session is not a chat of the web UI.
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    sid = "s-" + source
    await engine.sessions.get_or_create(sid, title="t", source=source, backend="claude", actor=None)
    first = asyncio.create_task(engine.run(
        sid, "check the deploy", source="wakeup", internal=True, actor=alice, chat_only=True,
    ))
    second = None
    try:
        await client.wait_turns(1)
        await asyncio.sleep(0.1)
        assert engine.steer_window(sid) is None
        second = asyncio.create_task(engine.run(
            sid, "second", channel="web", origin="web", actor=alice,
            client_msg_id="m2", mode="steer",
        ))
        await _until(lambda: len(engine.queue_view(sid)) == 1)
        assert client.steered == []
    finally:
        await _settle(client, first, *([second] if second else []))


@pytest.mark.asyncio
async def test_a_failed_write_of_a_split_turn_is_tried_again(db, tmp_path, monkeypatch):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    insert = db._insert_message
    failures = []

    async def _once(session_id, role, content, *args, **kwargs):
        if role == "user" and content == "second" and not failures:
            failures.append(1)
            raise OSError("database is locked")
        return await insert(session_id, role, content, *args, **kwargs)

    first = await _first_turn(engine, client, alice)
    try:
        client.push(ev.TextDelta(text="Before."))
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="After."))
        monkeypatch.setattr(db, "_insert_message", _once)
        client.end()
        await asyncio.wait_for(first, timeout=10)
    finally:
        await _settle(client, first)
    assert failures == [1]
    assert await _rows(db) == [
        ("user", "first"), ("assistant", "Before."), ("user", "second"), ("assistant", "After."),
    ]


@pytest.mark.asyncio
async def test_a_steer_taken_while_a_stop_waits_runs_once(db, tmp_path):
    # The runtime answers the steer while the stop waits; the model reads it.
    alice = db.system_actor
    client = _Client()
    client.ack = asyncio.Event()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    client.interrupt = _no_interrupt
    steering = asyncio.create_task(engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer"))
    stop = None
    try:
        await _until(lambda: client.steered)
        stop = asyncio.create_task(engine.stop_turn(SID))
        await asyncio.sleep(0.05)
        client.ack.set()
        assert await asyncio.wait_for(steering, timeout=2) == ""
        assert engine.queue_view(SID) == []
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="Read it."))
        await asyncio.wait_for(stop, timeout=5)
        await asyncio.wait_for(first, timeout=5)
        await asyncio.sleep(0.1)
    finally:
        await _settle(client, first, steering, *([stop] if stop else []))
        await _settle(client, *engine.__dict__.get("_requeue_tasks", set()))
    assert client.prompts == ["first"]
    assert [c for r, c in await _rows(db) if r == "user"] == ["first", "second"]


@pytest.mark.asyncio
async def test_the_stop_mark_of_a_turn_lasts_until_the_run_ends(db, tmp_path):
    engine = await _engine(db, tmp_path, _Client())

    async def _turn():
        engine.sessions.set_turn_task(SID, asyncio.current_task())
        engine._close_steering(SID, stop=True)
        await engine._end_steering(SID, run_ended=False)    # a crash retry
        engine._open_steering(SID, _Client())
        kept = engine._steer_state()[0].get(SID)
        await engine._end_steering(SID, run_ended=True)
        return kept, engine.__dict__.get("_steer_stopped", {}).get(SID)

    assert await asyncio.create_task(_turn()) == (None, None)


@pytest.mark.asyncio
async def test_a_stop_during_the_write_of_a_split_turn_keeps_its_rows(db, tmp_path, monkeypatch):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    write = engine.sessions.add_messages
    gate, writing = asyncio.Event(), asyncio.Event()

    async def _slow(session_id, rows):
        writing.set()
        await gate.wait()
        return await write(session_id, rows)

    first = await _first_turn(engine, client, alice)
    try:
        client.push(ev.TextDelta(text="Before."))
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="After."))
        monkeypatch.setattr(engine.sessions, "add_messages", _slow)
        client.end()
        await asyncio.wait_for(writing.wait(), timeout=5)
        first.cancel()                      # a hard stop while the write waits
        await asyncio.sleep(0.1)
        assert not first.done()             # the run waits for its rows
        gate.set()
        with contextlib.suppress(BaseException):
            await asyncio.wait_for(first, timeout=5)
    finally:
        await _settle(client, first)
    assert [c for r, c in await _rows(db)] == ["first", "Before.", "second", "After."]


@pytest.mark.asyncio
async def test_a_hard_stop_stores_a_steer_that_the_model_read_and_does_not_run_it_again(db, tmp_path):
    # The runtime delivered it, but the turn's consumer stopped before it
    # read the delivery (a slow tab held it up).
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    try:
        client.push(ev.TextDelta(text="Before."))
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        client.arrived.add("m2")
        await _until(lambda: client.events.empty())
        await asyncio.sleep(0.05)
        client.interrupt = _no_interrupt
        assert (await engine.stop_turn(SID))["turn"] == "killed"
        await asyncio.wait_for(first, timeout=5)
        await asyncio.sleep(0.1)
    finally:
        await _settle(client, first)
        await _settle(client, *engine.__dict__.get("_requeue_tasks", set()))
    assert client.prompts == ["first"]
    assert await _rows(db) == [
        ("user", "first"), ("assistant", "Before.\n\n[Stopped by user]"), ("user", "second"),
    ]


@pytest.mark.asyncio
async def test_the_next_turn_waits_for_the_rows_of_a_stopped_one(db, tmp_path, monkeypatch):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    write = engine.sessions.add_messages
    gate, writing = asyncio.Event(), asyncio.Event()

    async def _slow(session_id, rows):
        writing.set()
        await gate.wait()
        return await write(session_id, rows)

    first = await _first_turn(engine, client, alice)
    third = None
    try:
        client.push(ev.TextDelta(text="Before."))
        await engine.run(SID, "second", actor=alice, client_msg_id="m2", mode="steer")
        client.push(ev.SteerDelivered(client_msg_id="m2"), ev.TextDelta(text="After."))
        third = asyncio.create_task(engine.run(SID, "third", channel="web", origin="web", actor=alice, client_msg_id="m3"))
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        monkeypatch.setattr(engine.sessions, "add_messages", _slow)
        client.end()
        await asyncio.wait_for(writing.wait(), timeout=5)
        first.cancel()                      # a hard stop while the write waits
        await asyncio.sleep(0.2)
        assert client.prompts == ["first"]  # the next turn waits for the rows
        gate.set()
        await client.wait_turns(2)
    finally:
        await _settle(client, first, *([third] if third else []))
    assert [c for r, c in await _rows(db)][:4] == ["first", "Before.", "second", "After."]


@pytest.mark.asyncio
async def test_a_steer_goes_only_into_the_window_it_arrived_in(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, alice)
    late = None
    try:
        window = engine.steer_window(SID)
        assert window is not None
        client.end()
        await asyncio.wait_for(first, timeout=5)
        # The next turn opens another window.
        second = asyncio.create_task(engine.run(SID, "next", channel="web", origin="web", actor=alice, client_msg_id="m2"))
        await client.wait_turns(2)
        await _until(lambda: engine.steer_window(SID) not in (None, window))
        late = asyncio.create_task(engine.run(
            SID, "for the first turn", actor=alice, client_msg_id="m3", mode="steer", steer_window=window,
        ))
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        assert client.steered == []
    finally:
        await _settle(client, first, second, *([late] if late else []))


# ------------------------------------------------------------------ #
#  An answer to a question of the agent (ask_user)                    #
# ------------------------------------------------------------------ #

def _answer(nid: str) -> str:
    """The text of the turn that gives the answer "yes" to the question."""
    return f"{notes.note('question', f'{nid} answered')}\n{notes.quote('Deploy it?')}\nyes"


async def _asked(engine, db, tmp_path) -> tuple[NotificationService, str]:
    """A notification service on the engine, and the id of a question that
    the session asked."""
    cfg = NerveConfig()
    cfg.workspace = tmp_path
    cfg.notifications = NotificationsConfig(
        channels=["web"], telegram_chat_id=None, default_expiry_hours=48,
        priority_prefixes={"high": "", "urgent": ""},
    )
    service = NotificationService(cfg, db, engine)
    engine.set_notification_service(service)
    question = await service.ask_question(SID, "Deploy it?", options=["yes", "no"])
    return service, question["notification_id"]


async def _finish(engine, client: _Client) -> None:
    """End the turns of the session until it runs none and none waits (test
    cleanup: the service starts the run of an answer itself)."""
    async def _loop():
        idle = 0
        while idle < 3:
            if engine.is_session_running(SID) or engine.queue_view(SID):
                idle = 0
                if client.events.empty():
                    client.end()
            else:
                idle += 1
            await asyncio.sleep(0.02)
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(_loop(), timeout=5)


@pytest.mark.asyncio
async def test_an_answer_to_a_question_goes_into_the_running_turn(db, tmp_path):
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    service, nid = await _asked(engine, db, tmp_path)
    async with _listening() as seen:
        first = await _first_turn(engine, client, alice)
        try:
            client.push(ev.TextDelta(text="Working on it. "))
            assert await service.handle_answer(nid, "yes", "web", answerer=alice)
            await _until(lambda: engine.steering_view(SID))
            # The chat knows the answer's bubble by the id that it is
            # steered with.
            injected = next(m for m in seen if m.get("type") == "answer_injected")
            text, msg_id = client.steered[0]
            assert msg_id == injected["client_msg_id"]
            assert text.startswith(_answer(nid) + f"\n\n[nerve:{notes.key()} time ")
            assert [s["client_msg_id"] for s in engine.steering_view(SID)] == [msg_id]
            assert engine.queue_view(SID) == []
            client.push(ev.SteerDelivered(client_msg_id=msg_id), ev.TextDelta(text="Deploying."))
            client.end()
            assert await asyncio.wait_for(first, timeout=5) == "Deploying."
        finally:
            await _settle(client, first)
            await _finish(engine, client)
    assert await _rows(db) == [
        ("user", "first"),
        ("assistant", "Working on it. "),
        ("user", _answer(nid)),
        ("assistant", "Deploying."),
    ]
    # The answer started no turn of its own.
    assert client.prompts == ["first"]
    answer = (await db.get_messages(SID))[2]
    assert answer["actor_id"] == alice.actor_id
    assert answer["channel"] == "web"


@pytest.mark.asyncio
async def test_an_answer_waits_for_a_turn_that_takes_no_steered_message(db, tmp_path):
    # A turn from outside the web chat: its reply goes to its own sender.
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    service, nid = await _asked(engine, db, tmp_path)
    async with _listening() as seen:
        first = asyncio.create_task(engine.run(
            SID, "first", channel="telegram", origin="telegram", actor=alice, client_msg_id="m1",
        ))
        try:
            await client.wait_turns(1)
            assert await service.handle_answer(nid, "yes", "web", answerer=alice)
            await _until(lambda: len(engine.queue_view(SID)) == 1)
            assert client.steered == []
            # The queue entry has the id of the answer's bubble: the chat
            # shows the answer as a queued row until its turn starts.
            injected = next(m for m in seen if m.get("type") == "answer_injected")
            assert engine.queue_view(SID)[0]["client_msg_id"] == injected["client_msg_id"]
            client.end()
            await client.wait_turns(2)
        finally:
            await _settle(client, first)
            await _finish(engine, client)
    assert client.prompts == ["first", _answer(nid)]


@pytest.mark.asyncio
async def test_an_answer_that_must_not_be_steered_waits_for_the_turn(db, tmp_path):
    # For a caller that reports the turn of the answer.
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    service, nid = await _asked(engine, db, tmp_path)
    first = await _first_turn(engine, client, alice)
    try:
        assert await service.handle_answer(nid, "yes", "mcp", answerer=alice, steer=False)
        await _until(lambda: len(engine.queue_view(SID)) == 1)
        assert client.steered == []
    finally:
        await _settle(client, first)
        await _finish(engine, client)
    assert client.prompts == ["first", _answer(nid)]


@pytest.mark.asyncio
@pytest.mark.parametrize("answered_by,steers", [("web", True), ("telegram", False)])
async def test_the_turn_of_an_answer_given_in_the_web_chat_takes_steered_messages(
    db, tmp_path, answered_by, steers,
):
    # As a turn that a message of the web chat starts. The turn of an answer
    # given in a channel does not: its files and reactions go to the channel.
    alice = db.system_actor
    client = _Client()
    engine = await _engine(db, tmp_path, client)
    service, nid = await _asked(engine, db, tmp_path)
    second = None
    try:
        assert await service.handle_answer(
            nid, "yes", answered_by, answerer=alice if answered_by == "web" else None,
        )
        await client.wait_turns(1)
        assert client.prompts == [_answer(nid)]
        if steers:
            await _until(lambda: engine.steer_window(SID) is not None)
        else:
            await asyncio.sleep(0.1)
            assert engine.steer_window(SID) is None
        second = asyncio.create_task(engine.run(
            SID, "and the docs", channel="web", origin="web", actor=alice,
            client_msg_id="m2", mode="steer",
        ))
        if steers:
            await _until(lambda: client.steered)
            assert client.steered[0][1] == "m2"
            assert engine.queue_view(SID) == []
        else:
            await _until(lambda: len(engine.queue_view(SID)) == 1)
            assert client.steered == []
    finally:
        await _settle(client, *([second] if second else []))
        await _finish(engine, client)

"""Codex multi-agent v2 sub-agents and the live context meter.

A spawn comes as a ``subAgentActivity`` item; the sub-agent's own thread
streams on the same app-server connection with its own ``threadId``. The
shapes follow app-server 0.177.4 (ids are made up).
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from nerve.agent.backends import events as ev
from nerve.agent.backends.base import BackendError, SessionSpec, TurnInput
from nerve.agent.backends.codex.backend import CodexBackend, CodexClient
from nerve.agent.engine import AgentEngine, _TurnState
from nerve.config import NerveConfig

PARENT = "thread-main"
TURN = "turn-main"
CHILD = "thread-child"
CHILD_TURN = "turn-child"
SPAWN = "call-spawn-1"

PRICING = {
    "model-a": {"input": 1.0, "cached_input": 0.1, "output": 10.0},
    "model-b": {"input": 2.0, "cached_input": 0.2, "output": 20.0},
}


def _config(tmp_path) -> NerveConfig:
    return NerveConfig.from_dict({
        "workspace": str(tmp_path),
        "agent": {"backend": "codex"},
        "codex": {"home_dir": str(tmp_path / "home"), "model": "model-a", "pricing": PRICING},
    })


def _client(tmp_path) -> CodexClient:
    cfg = _config(tmp_path)
    deps = SimpleNamespace(
        config=lambda: cfg, external_mcp_servers=lambda: [], library=lambda: None,
        gateway_port=lambda: None, mint_session_token=None,
        tool_ctx_factory=lambda sid: None, registry=None, db=None,
    )
    client = CodexClient(CodexBackend(deps), SessionSpec(
        session_id="s1", source="web", model="model-a", effort="high",
        system_prompt="", cwd=str(tmp_path),
    ))
    client._thread_id = PARENT
    client._turn_id = TURN
    return client


class _Requests:
    """Stands in for ``CodexAppServerClient.request``."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def __call__(self, method, params=None, timeout=None):
        self.calls.append((method, params))
        if method == "turn/start":
            return {"turn": {"id": "turn-next"}}
        return {}


def _note(method: str, params: dict) -> dict:
    return {"method": method, "params": params}


def _spawn_item(kind: str = "started", *, call_id: str = SPAWN, thread: str = CHILD,
                path: str = "/root/review", model: str | None = "model-b") -> dict:
    return {
        "type": "subAgentActivity", "id": call_id, "kind": kind,
        "agentThreadId": thread, "agentPath": path, "model": model,
        "reasoningEffort": "low",
    }


def _on(thread: str, turn: str, method: str, **params) -> dict:
    return _note(method, {"threadId": thread, "turnId": turn, **params})


def _usage(total: tuple[int, int, int], last: tuple[int, int, int], window: int | None = None) -> dict:
    def tok(t):
        return {"inputTokens": t[0], "cachedInputTokens": t[1], "outputTokens": t[2]}
    usage = {"total": tok(total), "last": tok(last)}
    if window:
        usage["modelContextWindow"] = window
    return usage


async def _route(client: CodexClient, note: dict, *, in_turn: bool = True) -> list:
    return await client._route_note(note, in_turn=in_turn)


async def _spawned(client: CodexClient) -> list:
    return await _route(client, _on(PARENT, TURN, "item/started", item=_spawn_item()))


# --------------------------------------------------------------------------- #
#  Spawn                                                                      #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_spawn_is_a_background_agent_call_with_its_thread_as_task(tmp_path):
    client = _client(tmp_path)
    tool_use, started, receipt = await _spawned(client)
    assert isinstance(tool_use, ev.ToolUse) and tool_use.name == "Agent"
    assert tool_use.tool_use_id == SPAWN and tool_use.parent_tool_use_id is None
    assert tool_use.input == {
        "name": "review", "description": "review", "model": "model-b",
        "agent_path": "/root/review", "run_in_background": True,
    }
    assert isinstance(started, ev.SubagentStarted) and started.tool_use_id == SPAWN
    assert isinstance(receipt, ev.ToolResult) and receipt.tool_use_id == SPAWN
    assert receipt.structured == {"status": "async_launched", "agentId": CHILD}
    # Its item/completed, and the other kinds, add nothing.
    for kind in ("started", "interacted", "interrupted", "completed"):
        item = _spawn_item(kind, call_id=f"x-{kind}" if kind != "started" else SPAWN)
        assert await _route(client, _on(PARENT, TURN, "item/completed", item=item)) == []


@pytest.mark.asyncio
async def test_a_sub_agent_spawned_by_a_sub_agent_belongs_to_its_spawner(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    nested = _spawn_item(call_id="call-nested", thread="thread-grandchild", path="/root/review/lint")
    events = await _route(client, _on(CHILD, CHILD_TURN, "item/started", item=nested))
    assert [type(e) for e in events] == [ev.ToolUse, ev.SubagentStarted, ev.ToolResult]
    assert all(e.parent_tool_use_id == SPAWN for e in events)
    assert events[0].tool_use_id == "call-nested"
    # The grandchild's own work is a sidechain of its own call.
    (text,) = await _route(client, _on("thread-grandchild", "turn-g", "item/completed", item={
        "type": "agentMessage", "id": "m-g", "text": "lint is clean",
    }))
    assert text.parent_tool_use_id == "call-nested"


@pytest.mark.asyncio
async def test_collab_tools_other_than_a_spawn_are_plain_tool_calls(tmp_path):
    client = _client(tmp_path)
    (call,) = await client._map_item_started({
        "type": "collabAgentToolCall", "id": "call-wait", "tool": "wait", "status": "inProgress",
        "receiverThreadIds": [CHILD], "prompt": None, "agentsStates": {},
    })
    assert isinstance(call, ev.ToolUse)
    assert (call.name, call.tool_use_id, call.input) == ("wait", "call-wait", {"receivers": [CHILD]})
    (result,) = await client._map_item_completed({
        "type": "collabAgentToolCall", "id": "call-wait", "tool": "wait", "status": "completed",
        "receiverThreadIds": [CHILD], "agentsStates": {},
    })
    assert result.tool_use_id == "call-wait"
    (send,) = await client._map_item_started({
        "type": "collabAgentToolCall", "id": "call-send", "tool": "sendInput", "prompt": "go on",
    })
    assert (send.name, send.input) == ("send_input", {"prompt": "go on"})
    # A spawn of an older CLI is still an agent.
    spawn = await client._map_item_started({
        "type": "collabAgentToolCall", "id": "call-old", "tool": "spawnAgent", "prompt": "Review",
    })
    assert [type(e) for e in spawn] == [ev.ToolUse, ev.SubagentStarted]
    assert spawn[0].name == "Agent"


# --------------------------------------------------------------------------- #
#  The sub-agent's thread                                                     #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_sub_agent_thread_becomes_sidechain_events_and_task_frames(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)

    (start,) = await _route(client, _note("turn/started", {
        "threadId": CHILD, "turn": {"id": CHILD_TURN, "rootTurnId": TURN, "status": "inProgress"},
    }))
    assert (start.subtype, start.data) == ("task_started", {
        "task_id": CHILD, "tool_use_id": SPAWN, "task_type": "local_agent",
        "description": "review", "is_backgrounded": True,
    })
    # Deltas are not mapped; the whole answer comes with item/completed.
    assert await _route(client, _on(CHILD, CHILD_TURN, "item/agentMessage/delta",
                                    itemId="m1", delta="Look")) == []
    (call,) = await _route(client, _on(CHILD, CHILD_TURN, "item/started", item={
        "type": "commandExecution", "id": "cmd-1", "command": "echo hi", "cwd": "/w",
    }))
    assert (call.name, call.parent_tool_use_id) == ("Bash", SPAWN)
    (result,) = await _route(client, _on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "commandExecution", "id": "cmd-1", "aggregatedOutput": "hi\n", "exitCode": 0,
    }))
    assert (result.content, result.parent_tool_use_id) == ("hi", SPAWN)
    (thinking,) = await _route(client, _on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "reasoning", "id": "r1", "summary": ["Check the output."], "content": [],
    }))
    assert isinstance(thinking, ev.ThinkingDelta) and thinking.parent_tool_use_id == SPAWN
    (text,) = await _route(client, _on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "agentMessage", "id": "m1", "text": "Looks good.",
    }))
    assert isinstance(text, ev.TextDelta)
    assert (text.text, text.parent_tool_use_id) == ("Looks good.", SPAWN)
    # Its plan, model reroute and errors are its own: nothing of the parent changes.
    assert await _route(client, _on(CHILD, CHILD_TURN, "item/started", item={
        "type": "plan", "id": "p1", "text": "1. check",
    })) == []
    assert await _route(client, _on(CHILD, CHILD_TURN, "model/rerouted",
                                    fromModel="model-b", toModel="model-x")) == []
    assert client.model == "model-a"

    (end,) = await _route(client, _note("turn/completed", {
        "threadId": CHILD, "turn": {"id": CHILD_TURN, "status": "completed", "items": [
            {"type": "agentMessage", "id": "m1", "text": "Looks good."},
        ]},
    }))
    assert (end.subtype, end.data) == ("task_notification", {
        "task_id": CHILD, "tool_use_id": SPAWN, "status": "completed",
        "summary": "Looks good.", "result": "Looks good.",
    })


@pytest.mark.asyncio
@pytest.mark.parametrize("status, error, task_status, summary", [
    ("interrupted", None, "stopped", "Half way."),
    ("failed", {"message": "quota"}, "failed", "quota"),
])
async def test_a_sub_agent_turn_that_did_not_complete_has_no_result(
    tmp_path, status, error, task_status, summary,
):
    client = _client(tmp_path)
    await _spawned(client)
    await _route(client, _note("turn/started", {"threadId": CHILD, "turn": {"id": CHILD_TURN}}))
    await _route(client, _on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "agentMessage", "id": "m1", "text": "Half way.",
    }))
    (end,) = await _route(client, _note("turn/completed", {
        "threadId": CHILD, "turn": {"id": CHILD_TURN, "status": status, "error": error, "items": []},
    }))
    assert end.data["status"] == task_status
    assert end.data["summary"] == summary
    assert "result" not in end.data


@pytest.mark.asyncio
async def test_notifications_of_an_unknown_thread_or_another_turn_are_dropped(tmp_path):
    client = _client(tmp_path)
    assert await _route(client, _on("thread-other", "turn-x", "item/completed", item={
        "type": "agentMessage", "id": "m", "text": "not ours",
    })) == []
    assert await _route(client, _on(PARENT, "turn-old", "item/started", item={
        "type": "commandExecution", "id": "c", "command": "ls",
    })) == []
    # Between turns this thread's own notifications only give the baseline.
    assert client._last_total is None
    assert await _route(client, _on(PARENT, TURN, "thread/tokenUsage/updated",
                                    tokenUsage=_usage((100, 0, 5), (100, 0, 5))),
                        in_turn=False) == []
    assert client._last_total == {"inputTokens": 100, "cachedInputTokens": 0, "outputTokens": 5}


# --------------------------------------------------------------------------- #
#  Usage and cost                                                             #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_sub_agent_usage_is_priced_at_its_model_and_counted_in_the_next_turn(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    # First call of the child: total == last (no baseline yet).
    (first,) = await _route(client, _on(CHILD, CHILD_TURN, "thread/tokenUsage/updated",
                                        tokenUsage=_usage((1000, 400, 10), (1000, 400, 10))))
    assert isinstance(first, ev.SubagentUsage)
    assert (first.parent_tool_use_id, first.model) == (SPAWN, "model-b")
    assert first.usage == {
        "input_tokens": 600, "output_tokens": 10,
        "cache_read_input_tokens": 400, "cache_creation_input_tokens": 0,
    }
    # model-b: 600 * 2 + 400 * 0.2 + 10 * 20 per 1M tokens.
    assert first.cost_usd == pytest.approx((600 * 2 + 400 * 0.2 + 10 * 20) / 1e6)
    # A notification that does not increase the total is no call.
    assert await _route(client, _on(CHILD, CHILD_TURN, "thread/tokenUsage/updated",
                                    tokenUsage=_usage((1000, 400, 10), (1000, 400, 10)))) == []
    (second,) = await _route(client, _on(CHILD, CHILD_TURN, "thread/tokenUsage/updated",
                                         tokenUsage=_usage((2500, 1400, 30), (1500, 1000, 20))))
    assert second.message_id != first.message_id
    assert second.usage["input_tokens"] == 500 and second.usage["cache_read_input_tokens"] == 1000

    # The parent's own call in this turn.
    await _route(client, _on(PARENT, TURN, "thread/tokenUsage/updated",
                             tokenUsage=_usage((200, 0, 4), (200, 0, 4))))
    done = client._map_turn_completed({"turn": {"id": TURN, "status": "completed"}})
    # Parent 200/0/4 + child 2500 (1400 cached)/30.
    assert done.usage.input_tokens == 200 + 1100
    assert done.usage.cache_read_tokens == 1400
    assert done.usage.output_tokens == 4 + 30
    parent_cost = (200 * 1 + 4 * 10) / 1e6
    child_cost = (1100 * 2 + 1400 * 0.2 + 30 * 20) / 1e6
    cost = done.total_cost_usd if done.total_cost_usd is not None else done.estimated_cost_usd
    assert cost == pytest.approx(parent_cost + child_cost)
    assert done.usage.raw["subagents"] == {CHILD: {
        "model": "model-b", "inputTokens": 2500, "cachedInputTokens": 1400, "outputTokens": 30,
    }}

    # Counted once: the next turn without new child work has none of it.
    client._reset_turn_usage_accounting()
    later = client._map_turn_completed({"turn": {"id": TURN, "status": "completed"}})
    assert later.usage is None


@pytest.mark.asyncio
async def test_sub_agent_work_between_turns_goes_into_the_next_turn(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    client._turn_id = None  # the parent turn ended
    events = await _route(client, _on(CHILD, CHILD_TURN, "thread/tokenUsage/updated",
                                      tokenUsage=_usage((1000, 0, 10), (1000, 0, 10))), in_turn=False)
    assert [type(e) for e in events] == [ev.SubagentUsage]
    done = client._map_turn_completed({"turn": {"id": "turn-next", "status": "completed"}})
    # No parent usage reported: the sub-agent's tokens are the turn's.
    assert (done.usage.input_tokens, done.usage.output_tokens) == (1000, 10)
    cost = done.total_cost_usd if done.total_cost_usd is not None else done.estimated_cost_usd
    assert cost == pytest.approx((1000 * 2 + 10 * 20) / 1e6)


@pytest.mark.asyncio
async def test_each_parent_model_call_reports_the_context(tmp_path):
    client = _client(tmp_path)
    (seen,) = await _route(client, _on(PARENT, TURN, "thread/tokenUsage/updated",
                                       tokenUsage=_usage((5000, 0, 10), (5000, 0, 10), window=400_000)))
    assert seen == ev.ContextObserved(tokens=5000, max_tokens=400_000)
    # Not a model call (no increase): nothing.
    assert await _route(client, _on(PARENT, TURN, "thread/tokenUsage/updated",
                                    tokenUsage=_usage((5000, 0, 10), (5000, 0, 10)))) == []
    (next_call,) = await _route(client, _on(PARENT, TURN, "thread/tokenUsage/updated",
                                            tokenUsage=_usage((11000, 5000, 20), (6000, 5000, 10))))
    assert next_call.tokens == 6000
    # A sub-agent's calls do not move the parent's meter.
    await _spawned(client)
    events = await _route(client, _on(CHILD, CHILD_TURN, "thread/tokenUsage/updated",
                                      tokenUsage=_usage((900, 0, 1), (900, 0, 1))))
    assert not any(isinstance(e, ev.ContextObserved) for e in events)


# --------------------------------------------------------------------------- #
#  Between turns, turn start, stop                                            #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_the_idle_stream_maps_sub_agent_notifications(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    client._turn_id = None
    queue = client._transport.notifications
    queue.put_nowait(_note("turn/completed", {
        "threadId": CHILD, "turn": {"id": CHILD_TURN, "status": "completed", "items": [
            {"type": "agentMessage", "id": "m", "text": "done"},
        ]},
    }))
    queue.put_nowait(_on(PARENT, TURN, "item/completed", item=_spawn_item("completed", call_id="x")))
    queue.put_nowait({"method": "__transport_died__", "params": {}})
    assert client.buffer_used() == 3
    # The parent's own activity item adds nothing; the batch ends at the
    # transport's end.
    (end,) = await client.try_receive_idle_events()
    assert (end.subtype, end.data["status"]) == ("task_notification", "completed")
    assert client.try_receive_idle_events() is None  # nothing buffered
    queue.put_nowait({"method": "__transport_died__", "params": {}})
    assert client.try_receive_idle_events() is None  # the app-server ended


@pytest.mark.asyncio
async def test_a_turn_maps_the_sub_agent_notifications_that_came_before_it(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    client._turn_id = None
    client._transport.request = _Requests()
    queue = client._transport.notifications
    queue.put_nowait(_on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "agentMessage", "id": "m", "text": "child answer",
    }))
    queue.put_nowait(_on(PARENT, TURN, "thread/tokenUsage/updated",
                         tokenUsage=_usage((100, 0, 1), (100, 0, 1))))
    await client.start_turn(TurnInput(text="next"))
    assert queue.empty()
    queue.put_nowait(_note("turn/completed", {
        "threadId": PARENT, "turn": {"id": "turn-next", "status": "completed"},
    }))
    events = [e async for e in client.receive_turn()]
    texts = [e for e in events if isinstance(e, ev.TextDelta)]
    assert [(t.text, t.parent_tool_use_id) for t in texts] == [("child answer", SPAWN)]
    assert isinstance(events[-1], ev.TurnCompleted)


@pytest.mark.asyncio
async def test_stop_task_interrupts_the_sub_agent_turn(tmp_path):
    client = _client(tmp_path)
    requests = client._transport.request = _Requests()
    assert client.supports_task_stop is True
    assert client.interrupt_spares_background is True
    await _spawned(client)
    with pytest.raises(BackendError):
        await client.stop_task(CHILD)  # no turn runs on it yet
    await _route(client, _note("turn/started", {"threadId": CHILD, "turn": {"id": CHILD_TURN}}))
    await client.stop_task(CHILD)
    assert requests.calls == [("turn/interrupt", {"threadId": CHILD, "turnId": CHILD_TURN})]
    with pytest.raises(BackendError):
        await client.stop_task("thread-unknown")


# --------------------------------------------------------------------------- #
#  Through the engine                                                         #
# --------------------------------------------------------------------------- #

SID = "sess-cs1"


async def _engine(db, tmp_path) -> AgentEngine:
    engine = AgentEngine(_config(tmp_path), db)
    await engine.sessions.get_or_create(SID, source="web", backend="codex", actor=None)
    engine.agents.on_client_connected(SID, 1, backend="codex")
    return engine


async def _feed(engine: AgentEngine, client: CodexClient, notes: list[dict], st: _TurnState) -> None:
    for note in notes:
        for event in await client._route_note(note, in_turn=True):
            await engine._process_agent_event(SID, event, st)


@pytest.mark.asyncio
async def test_a_sub_agent_becomes_a_background_record_that_streams_and_settles(db, tmp_path):
    engine = await _engine(db, tmp_path)
    client = _client(tmp_path)
    st = _TurnState()
    await _feed(engine, client, [
        _on(PARENT, TURN, "item/started", item=_spawn_item()),
        _note("turn/started", {"threadId": CHILD, "turn": {"id": CHILD_TURN}}),
        _on(CHILD, CHILD_TURN, "item/completed", item={"type": "agentMessage", "id": "m", "text": "On it."}),
        _on(CHILD, CHILD_TURN, "thread/tokenUsage/updated",
            tokenUsage=_usage((1000, 0, 10), (1000, 0, 10))),
    ], st)
    (rec,) = engine.agents._sessions[SID].records.values()
    assert (rec.backend, rec.kind, rec.status, rec.background) == ("codex", "agent", "running", True)
    assert rec.task_id == CHILD and rec.name == "review"
    view = engine.agents.to_view(rec)
    assert view["controls"]["stop"] is True and view["controls"]["transcript"] is True
    assert rec.cost_usd == pytest.approx((1000 * 2 + 10 * 20) / 1e6)  # the backend's price
    # The spawn is a tool_call block of the turn with its receipt; the
    # sub-agent's text is not the orchestrator's.
    (block,) = [b for b in st.ordered_blocks if b["type"] == "tool_call"]
    assert block["tool"] == "Agent" and "review" in str(block.get("result"))
    assert "On it." not in st.full_response_text

    # The parent turn ends; the sub-agent runs on and settles later.
    engine.agents.settle_turn_scoped(SID)
    assert rec.status == "running"
    await _feed(engine, client, [_note("turn/completed", {
        "threadId": CHILD, "turn": {"id": CHILD_TURN, "status": "completed", "items": [
            {"type": "agentMessage", "id": "m2", "text": "All checks pass."},
        ]},
    })], st)
    assert (rec.status, rec.end_reason, rec.result_text) == ("completed", "completed", "All checks pass.")
    page = await engine.agents.transcript(SID, rec.id)
    kinds = [item["kind"] for item in page["items"]]
    assert "text" in kinds and kinds[-1] == "lifecycle"


@pytest.mark.asyncio
async def test_the_context_meter_moves_during_the_turn(db, tmp_path, monkeypatch):
    import nerve.agent.engine as engine_module

    engine = await _engine(db, tmp_path)
    sent: list[dict] = []

    async def _broadcast(session_id, message, *args, **kwargs):
        sent.append((session_id, message))

    monkeypatch.setattr(engine_module.broadcaster, "broadcast", _broadcast)
    await engine._process_agent_event(SID, ev.ContextObserved(tokens=1234, max_tokens=400_000), _TurnState())
    assert sent == [(SID, {
        "type": "context_usage", "session_id": SID,
        "context_tokens": 1234, "max_context_tokens": 400_000,
    })]


@pytest.mark.asyncio
async def test_the_idle_drain_awaits_a_backend_that_maps_asynchronously(db, tmp_path):
    engine = await _engine(db, tmp_path)
    client = _client(tmp_path)
    st = _TurnState()
    for event in await _spawned(client):
        await engine._process_agent_event(SID, event, st)
    (rec,) = engine.agents._sessions[SID].records.values()
    client._turn_id = None
    client._transport.notifications.put_nowait(_note("turn/completed", {
        "threadId": CHILD, "turn": {"id": CHILD_TURN, "status": "completed", "items": [
            {"type": "agentMessage", "id": "m", "text": "Finished late."},
        ]},
    }))
    await asyncio.wait_for(
        engine._drain_pending_messages(SID, client, "web", None, manage_framing=True), 5,
    )
    assert (rec.status, rec.result_text) == ("completed", "Finished late.")


@pytest.mark.asyncio
async def test_a_new_turn_of_an_ended_sub_agent_is_a_new_run_of_its_record(db, tmp_path):
    engine = await _engine(db, tmp_path)
    client = _client(tmp_path)
    st = _TurnState()
    done = {"type": "agentMessage", "id": "m", "text": "first answer"}
    await _feed(engine, client, [
        _on(PARENT, TURN, "item/started", item=_spawn_item()),
        _note("turn/started", {"threadId": CHILD, "turn": {"id": CHILD_TURN}}),
        _note("turn/completed", {"threadId": CHILD, "turn": {
            "id": CHILD_TURN, "status": "completed", "items": [done],
        }}),
    ], st)
    (rec,) = engine.agents._sessions[SID].records.values()
    assert (rec.status, rec.runs) == ("completed", 1)
    # The orchestrator sends it a message: its thread runs a second turn.
    await _feed(engine, client, [
        _note("turn/started", {"threadId": CHILD, "turn": {"id": "turn-child-2"}}),
    ], st)
    assert (rec.status, rec.runs, rec.result_text) == ("running", 2, None)
    await _feed(engine, client, [_note("turn/completed", {"threadId": CHILD, "turn": {
        "id": "turn-child-2", "status": "completed",
        "items": [{"type": "agentMessage", "id": "m2", "text": "second answer"}],
    }})], st)
    assert (rec.status, rec.result_text) == ("completed", "second answer")
    assert len(engine.agents._sessions[SID].records) == 1


@pytest.mark.asyncio
async def test_a_turn_maps_a_nested_spawn_and_its_thread_that_came_before_it(tmp_path):
    """A sub-agent spawned between turns by a sub-agent: its thread is not
    known until the spawn item is mapped, and its notifications that came
    in the same drain are its work too."""
    client = _client(tmp_path)
    await _spawned(client)
    client._turn_id = None
    client._transport.request = _Requests()
    queue = client._transport.notifications
    nested = _spawn_item(call_id="call-nested", thread="thread-grandchild", path="/root/review/lint")
    queue.put_nowait(_on(CHILD, CHILD_TURN, "item/started", item=nested))
    queue.put_nowait(_note("turn/started", {"threadId": "thread-grandchild", "turn": {"id": "turn-g"}}))
    queue.put_nowait(_on("thread-grandchild", "turn-g", "thread/tokenUsage/updated",
                         tokenUsage=_usage((800, 0, 8), (800, 0, 8))))
    await client.start_turn(TurnInput(text="next"))
    queue.put_nowait(_note("turn/completed", {
        "threadId": PARENT, "turn": {"id": "turn-next", "status": "completed"},
    }))
    events = [e async for e in client.receive_turn()]
    starts = [e for e in events if isinstance(e, ev.SystemEvent) and e.subtype == "task_started"]
    assert [s.data["task_id"] for s in starts] == ["thread-grandchild"]
    usage = [e for e in events if isinstance(e, ev.SubagentUsage)]
    assert [(u.parent_tool_use_id, u.usage["input_tokens"]) for u in usage] == [("call-nested", 800)]
    assert client._subagents["thread-grandchild"].turn_id == "turn-g"
    # The parent's baseline is its own.
    assert client._last_total is None


@pytest.mark.asyncio
async def test_one_idle_batch_maps_many_buffered_notifications(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    client._turn_id = None
    queue = client._transport.notifications
    for n in range(700):
        queue.put_nowait(_on(CHILD, CHILD_TURN, "item/agentMessage/delta", itemId="m", delta="x"))
    queue.put_nowait(_on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "agentMessage", "id": "m", "text": "x" * 700,
    }))
    assert await client.try_receive_idle_events() == []  # 500 deltas
    (text,) = await client.try_receive_idle_events()     # the rest and the answer
    assert text.text == "x" * 700
    assert client.try_receive_idle_events() is None


@pytest.mark.asyncio
async def test_a_later_run_does_not_reuse_the_answer_of_an_earlier_one(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    await _route(client, _note("turn/started", {"threadId": CHILD, "turn": {"id": CHILD_TURN}}))
    await _route(client, _on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "agentMessage", "id": "m1", "text": "first answer",
    }))
    await _route(client, _note("turn/completed", {
        "threadId": CHILD, "turn": {"id": CHILD_TURN, "status": "completed", "items": []},
    }))
    await _route(client, _note("turn/started", {"threadId": CHILD, "turn": {"id": "turn-child-2"}}))
    (end,) = await _route(client, _note("turn/completed", {
        "threadId": CHILD, "turn": {"id": "turn-child-2", "status": "completed", "items": []},
    }))
    assert "result" not in end.data and "summary" not in end.data


@pytest.mark.asyncio
async def test_the_idle_stream_maps_what_a_failed_turn_start_held(tmp_path):
    client = _client(tmp_path)
    await _spawned(client)
    client._turn_id = None

    async def _refuse(method, params=None, timeout=None):
        raise RuntimeError("turn/start refused")

    client._transport.request = _refuse
    client._transport.notifications.put_nowait(_on(CHILD, CHILD_TURN, "item/completed", item={
        "type": "agentMessage", "id": "m", "text": "held answer",
    }))
    with pytest.raises(RuntimeError):
        await client.start_turn(TurnInput(text="next"))
    assert client.buffer_used() == 1
    (text,) = await client.try_receive_idle_events()
    assert (text.text, text.parent_tool_use_id) == ("held answer", SPAWN)
    assert client.buffer_used() == 0 and client.try_receive_idle_events() is None

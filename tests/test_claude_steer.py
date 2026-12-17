"""Steering on the Claude backend: a message sent while a turn runs goes into
that turn (``ClaudeClient.steer``).

The CLI reads such a message after the running tool call, and sends it back
(``--replay-user-messages``) at that point. When the turn ends first, the
CLI answers it in a turn of its own. A Stop takes unread messages back
(``cancel_async_message``), so that the engine's queue runs each one once.
"""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock, UserMessage
from claude_agent_sdk.types import ToolResultBlock, ToolUseBlock

import nerve.agent.backends.claude as claude_module
from nerve.agent.backends import events as ev
from nerve.agent.backends.base import SessionSpec, TransportDiedError, TurnInput
from nerve.agent.backends.claude import ClaudeBackend, ClaudeClient, _sum_usage
from nerve.config import NerveConfig


# Pushed into the stream: the runtime exited (the stream ends with no result).
EXITED = object()


class _SDK:
    """A ClaudeSDKClient double: the test pushes the CLI's messages into
    ``stream``; each ``receive_response()`` reads up to a result."""

    def __init__(self):
        self.stream: asyncio.Queue = asyncio.Queue()
        self.written: list = []
        self.log: list[str] = []
        self.responses = 0
        self.cancel_answer: object = {"cancelled": True}
        sdk = self

        class _Query:
            async def _send_control_request(self, request, timeout=60.0):
                sdk.log.append(f"{request['subtype']}:{request.get('message_uuid', '')}")
                if request["subtype"] == "cancel_async_message":
                    if isinstance(sdk.cancel_answer, Exception):
                        raise sdk.cancel_answer
                    return sdk.cancel_answer
                return {}

        self._query = _Query()

    async def query(self, prompt):
        if isinstance(prompt, str):
            self.written.append(prompt)
            return
        async for message in prompt:
            self.written.append(message)

    def receive_response(self):
        self.responses += 1

        async def gen():
            while True:
                message = await self.stream.get()
                if message is EXITED:
                    return
                if isinstance(message, Exception):
                    raise message
                yield message
                if isinstance(message, ResultMessage):
                    return

        return gen()

    async def interrupt(self):
        self.log.append("interrupt")

    def push(self, *messages):
        for message in messages:
            self.stream.put_nowait(message)


def _client(sdk: _SDK) -> ClaudeClient:
    client = ClaudeClient.__new__(ClaudeClient)
    client._sdk = sdk
    client._spec = SessionSpec(
        session_id="s-steer", source="web", model="m", effort="high",
        system_prompt="", cwd="/tmp", idle_timeout=5.0,
    )
    client._native_session_id = None
    return client


def _tool_use() -> AssistantMessage:
    return AssistantMessage(
        content=[ToolUseBlock(id="toolu_1", name="Bash", input={"command": "sleep 20"})],
        model="m", uuid="a-1",
    )


def _tool_result() -> UserMessage:
    return UserMessage(content=[ToolResultBlock(tool_use_id="toolu_1", content="done")], uuid="u-1")


def _echo(text: str, msg_id: str) -> UserMessage:
    return UserMessage(content=text, uuid=msg_id)


def _text(text: str, uuid: str = "a-2") -> AssistantMessage:
    return AssistantMessage(content=[TextBlock(text=text)], model="m", uuid=uuid)


def _result(**overrides) -> ResultMessage:
    values = {
        "subtype": "success", "duration_ms": 10, "duration_api_ms": 8,
        "is_error": False, "num_turns": 1, "session_id": "sdk-1",
        "total_cost_usd": 0.01, "usage": {"input_tokens": 1, "output_tokens": 2},
    }
    values.update(overrides)
    return ResultMessage(**values)


async def _turn(client: ClaudeClient, text: str = "go") -> tuple[asyncio.Task, list]:
    """Start a turn and read it in a task; the list fills as events come."""
    await client.start_turn(TurnInput(text=text))
    events: list = []

    async def read():
        async for event in client.receive_turn():
            events.append(event)

    task = asyncio.create_task(read())
    await asyncio.sleep(0)
    return task, events


async def _until(predicate, timeout: float = 2.0) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


def _completed(events: list) -> list[ev.TurnCompleted]:
    return [e for e in events if isinstance(e, ev.TurnCompleted)]


@pytest.fixture
def fast_follow(monkeypatch):
    monkeypatch.setattr(claude_module, "STEER_FOLLOW_WAIT", 0.3)
    monkeypatch.setattr(claude_module, "STEER_FOLLOW_POLL", 0.05)


# --------------------------------------------------------------------- #
#  Delivery                                                              #
# --------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_message_goes_in_with_its_id_and_is_delivered_at_its_echo():
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    sdk.push(_tool_use())
    assert await client.steer(TurnInput(text="also this"), "m1") is True
    assert sdk.written[-1] == {
        "type": "user", "message": {"role": "user", "content": "also this"},
        "parent_tool_use_id": None, "uuid": "m1",
    }
    sdk.push(_tool_result(), _echo("also this", "m1"), _text("ok"), _result())
    await asyncio.wait_for(task, 2)
    delivered = [i for i, e in enumerate(events) if isinstance(e, ev.SteerDelivered)]
    texts = [i for i, e in enumerate(events) if isinstance(e, ev.TextDelta)]
    assert [events[i].client_msg_id for i in delivered] == ["m1"]
    assert delivered[0] < texts[0]
    assert events[delivered[0]].retracted_text == ""
    assert len(_completed(events)) == 1
    assert client.arrived_steers() == {"m1"}
    assert sdk.responses == 1


@pytest.mark.asyncio
async def test_two_messages_are_delivered_in_order():
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    sdk.push(_tool_use())
    assert await client.steer(TurnInput(text="one"), "m1")
    assert await client.steer(TurnInput(text="two"), "m2")
    sdk.push(_tool_result(), _echo("one", "m1"), _echo("two", "m2"), _text("ok"), _result())
    await asyncio.wait_for(task, 2)
    assert [e.client_msg_id for e in events if isinstance(e, ev.SteerDelivered)] == ["m1", "m2"]


@pytest.mark.asyncio
async def test_a_message_with_a_file_and_a_slash_keeps_the_turn_input_shape():
    sdk = _SDK()
    client = _client(sdk)
    task, _events = await _turn(client)
    attachment = {"type": "text_file", "filename": "a.txt", "content": "hi"}
    assert await client.steer(TurnInput(text="/look", images=[attachment]), "m1")
    content = sdk.written[-1]["message"]["content"]
    assert content == [
        {"type": "text", "text": "​/look"},
        {"type": "text", "text": "--- Attached: a.txt ---\nhi"},
    ]
    sdk.push(UserMessage(content=[TextBlock(text="\u200b/look")], uuid="m1"), _result())
    await asyncio.wait_for(task, 2)


@pytest.mark.asyncio
async def test_no_steer_without_an_open_turn():
    sdk = _SDK()
    client = _client(sdk)
    assert await client.steer(TurnInput(text="early"), "m0") is False
    task, _events = await _turn(client)
    sdk.push(_result())
    await asyncio.wait_for(task, 2)
    assert await client.steer(TurnInput(text="late"), "m1") is False
    assert sdk.written == ["go"]


@pytest.mark.asyncio
async def test_the_same_id_goes_in_once():
    sdk = _SDK()
    client = _client(sdk)
    task, _events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1") is True
    assert await client.steer(TurnInput(text="x"), "m1") is False
    sdk.push(_echo("x", "m1"), _result())
    await asyncio.wait_for(task, 2)
    assert len(sdk.written) == 2


# --------------------------------------------------------------------- #
#  A turn that ends before the message is read                           #
# --------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_turn_with_no_next_step_goes_on_to_the_cli_turn_for_the_message():
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="end with KIWI"), "m1")
    first = {"input_tokens": 10, "output_tokens": 5, "cache_creation": {"ephemeral_5m_input_tokens": 3}}
    second = {"input_tokens": 20, "output_tokens": 7, "cache_creation": {"ephemeral_5m_input_tokens": 4}}
    sdk.push(_text("facts", "a-1"), _result(usage=first, total_cost_usd=0.01, num_turns=1))
    await asyncio.sleep(0.1)
    assert not task.done()
    assert _completed(events) == []
    sdk.push(
        _echo("end with KIWI", "m1"), _text("facts KIWI", "a-3"),
        _result(usage=second, total_cost_usd=0.03, num_turns=1, duration_ms=5),
    )
    await asyncio.wait_for(task, 2)
    (done,) = _completed(events)
    assert done.status == "completed"
    assert done.total_cost_usd == 0.03
    assert done.num_turns == 2
    assert done.duration_ms == 15
    assert done.usage.input_tokens == 30
    assert done.usage.to_anthropic_shape()["cache_creation"] == {"ephemeral_5m_input_tokens": 7}
    assert done.native_turn_id == "a-3"
    assert [e.client_msg_id for e in events if isinstance(e, ev.SteerDelivered)] == ["m1"]
    assert sdk.responses == 2
    assert client.arrived_steers() == {"m1"}


@pytest.mark.asyncio
async def test_without_its_echo_the_message_is_taken_back(fast_follow):
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result())
    await asyncio.wait_for(task, 2)
    assert sdk.log == ["cancel_async_message:m1"]
    assert len(_completed(events)) == 1
    assert client.arrived_steers() == set()


@pytest.mark.asyncio
async def test_a_message_that_the_cli_kept_is_read_on_to_its_answer(fast_follow):
    sdk = _SDK()
    sdk.cancel_answer = {"cancelled": False}
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result())
    await _until(lambda: sdk.log == ["cancel_async_message:m1"])
    await asyncio.sleep(0.1)
    assert not task.done()
    assert client.arrived_steers() == {"m1"}
    sdk.push(_echo("x", "m1"), _text("late"), _result(total_cost_usd=0.02))
    await asyncio.wait_for(task, 2)
    assert [e.client_msg_id for e in events if isinstance(e, ev.SteerDelivered)] == ["m1"]
    (done,) = _completed(events)
    assert (done.status, done.total_cost_usd, done.num_turns) == ("completed", 0.02, 2)


@pytest.mark.asyncio
async def test_a_cli_that_cannot_take_it_back_keeps_it(fast_follow):
    sdk = _SDK()
    sdk.cancel_answer = RuntimeError("Unknown control request subtype")
    client = _client(sdk)
    task, _events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result())
    await _until(lambda: sdk.log == ["cancel_async_message:m1"])
    # The CLI runs it itself: the engine must not queue it too.
    assert client.arrived_steers() == {"m1"}
    sdk.push(_echo("x", "m1"), _result())
    await asyncio.wait_for(task, 2)


@pytest.mark.asyncio
async def test_a_runtime_that_ends_before_the_echo_keeps_the_first_answer():
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_text("facts"), _result(), EXITED)
    await asyncio.wait_for(task, 2)
    (done,) = _completed(events)
    assert done.status == "completed"
    # Unread: the engine queues it, and a new runtime runs it.
    assert client.arrived_steers() == set()


@pytest.mark.asyncio
async def test_a_stream_error_before_the_echo_keeps_the_first_answer():
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result(), RuntimeError("stream broke"))
    await asyncio.wait_for(task, 2)
    assert [e.status for e in _completed(events)] == ["completed"]


@pytest.mark.asyncio
async def test_a_runtime_that_ends_after_the_echo_fails_the_turn():
    sdk = _SDK()
    client = _client(sdk)
    task, _events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result(), _echo("x", "m1"), EXITED)
    with pytest.raises(TransportDiedError):
        await asyncio.wait_for(task, 2)


@pytest.mark.asyncio
async def test_a_failed_turn_takes_the_message_back_at_once():
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result(subtype="error_during_execution", is_error=True))
    await asyncio.wait_for(task, 2)
    assert sdk.log == ["cancel_async_message:m1"]
    assert _completed(events)[0].status == "failed"
    assert sdk.responses == 1


# --------------------------------------------------------------------- #
#  Stop                                                                  #
# --------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_stop_takes_unread_messages_back_before_the_interrupt():
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    sdk.push(_tool_use())
    assert await client.steer(TurnInput(text="x"), "m1")
    await client.interrupt()
    assert sdk.log == ["cancel_async_message:m1", "interrupt"]
    assert await client.steer(TurnInput(text="y"), "m2") is False
    sdk.push(_tool_result(), _result(terminal_reason="aborted_tools"))
    await asyncio.wait_for(task, 2)
    assert _completed(events)[0].status == "interrupted"
    assert client.arrived_steers() == set()


@pytest.mark.asyncio
async def test_stop_while_the_turn_waits_for_the_cli_turn_ends_it(fast_follow, monkeypatch):
    monkeypatch.setattr(claude_module, "STEER_FOLLOW_WAIT", 30.0)
    sdk = _SDK()
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result())
    await _until(lambda: sdk.responses == 2)
    await client.interrupt()
    await asyncio.wait_for(task, 1)
    (done,) = _completed(events)
    assert done.status == "interrupted"
    assert client.arrived_steers() == set()


@pytest.mark.asyncio
async def test_stop_while_the_cli_turn_starts_reads_its_interrupted_result(fast_follow, monkeypatch):
    monkeypatch.setattr(claude_module, "STEER_FOLLOW_WAIT", 30.0)
    sdk = _SDK()
    sdk.cancel_answer = {"cancelled": False}
    client = _client(sdk)
    task, events = await _turn(client)
    assert await client.steer(TurnInput(text="x"), "m1")
    sdk.push(_result())
    await _until(lambda: sdk.responses == 2)
    await client.interrupt()
    await asyncio.sleep(0.2)
    assert not task.done()
    sdk.push(_echo("x", "m1"), _result(terminal_reason="aborted_streaming"))
    await asyncio.wait_for(task, 2)
    (done,) = _completed(events)
    assert done.status == "interrupted"
    assert [e.client_msg_id for e in events if isinstance(e, ev.SteerDelivered)] == ["m1"]


@pytest.mark.asyncio
async def test_stop_with_nothing_unread_sends_only_the_interrupt():
    sdk = _SDK()
    client = _client(sdk)
    await client.interrupt()
    assert sdk.log == ["interrupt"]


# --------------------------------------------------------------------- #
#  Capability, options, helpers                                          #
# --------------------------------------------------------------------- #


def test_the_backend_and_its_client_can_steer():
    assert ClaudeBackend.capabilities.supports_steer is True
    assert _client(_SDK()).supports_steer is True
    no_seam = _SDK()
    no_seam._query = None
    assert _client(no_seam).supports_steer is False


def test_the_cli_sends_user_messages_back(tmp_path: Path):
    cfg = NerveConfig.from_dict({"workspace": str(tmp_path)})
    backend = ClaudeBackend(SimpleNamespace(
        config=lambda: cfg, claude_plugins=lambda: [], managed_mcp=False,
    ))
    spec = SessionSpec(
        session_id="s-1", source="web", model="claude-opus-5", effort="high",
        system_prompt="", cwd=str(tmp_path),
    )
    with patch.object(backend, "_build_mcp_servers", return_value={}), \
         patch.object(backend, "_build_hooks", return_value={}):
        options = backend._build_options(spec)
    assert "replay-user-messages" in options.extra_args
    assert options.extra_args["replay-user-messages"] is None


def test_usage_adds_up_numbers_and_nested_counts():
    a = {"input_tokens": 1, "service_tier": "standard", "cache_creation": {"ephemeral_1h_input_tokens": 2}}
    b = {"input_tokens": 3, "service_tier": "priority", "cache_creation": {"ephemeral_1h_input_tokens": 5}, "x": 1}
    assert _sum_usage(a, b) == {
        "input_tokens": 4, "service_tier": "priority",
        "cache_creation": {"ephemeral_1h_input_tokens": 7}, "x": 1,
    }

"""Codex steering: ``turn/steer`` and the delivery of a steered message.

The payload shapes are those of codex-cli 0.172.0 (live run, 2026-12-10):
a steered message comes back as a ``userMessage`` item with ``clientId``, and
a steer that arrives while the model writes an answer stops that answer (its
``agentMessage`` item never completes; a new one follows).
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from nerve.agent.backends import events as ev
from nerve.agent.backends.base import SessionSpec, TransportDiedError, TurnInput
from nerve.agent.backends.codex.appserver import CodexRpcError
from nerve.agent.backends.codex.backend import CodexBackend, CodexClient
from nerve.config import NerveConfig


def _client(tmp_path) -> CodexClient:
    cfg = NerveConfig.from_dict({
        "workspace": str(tmp_path),
        "codex": {"home_dir": str(tmp_path / "home")},
    })
    deps = SimpleNamespace(
        config=lambda: cfg,
        external_mcp_servers=lambda: [],
        library=lambda: None,
        gateway_port=lambda: None,
        mint_session_token=None,
        tool_ctx_factory=lambda sid: None,
        registry=None,
        db=None,
    )
    spec = SessionSpec(
        session_id="s1", source="web", model=None, effort="high",
        system_prompt="", cwd=str(tmp_path),
    )
    client = CodexClient(CodexBackend(deps), spec)
    client._thread_id = "thread-1"
    client._turn_id = "turn-1"
    return client


class _Requests:
    """Stands in for ``CodexAppServerClient.request``."""

    def __init__(self, error: BaseException | None = None) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.error = error

    async def __call__(self, method, params=None, timeout=None):
        self.calls.append((method, params))
        if self.error is not None:
            raise self.error
        return {"turnId": params.get("expectedTurnId")}


def _user_item(client_id: str | None, text: str = "also this") -> dict:
    return {
        "id": "item-u", "type": "userMessage", "clientId": client_id,
        "content": [{"type": "text", "text": text, "text_elements": []}],
    }


async def _started(client: CodexClient, item: dict) -> list:
    return await client._map_notification("item/started", {"item": item, "turnId": "turn-1"})


async def _completed(client: CodexClient, item: dict) -> list:
    return await client._map_notification("item/completed", {"item": item, "turnId": "turn-1"})


async def _delta(client: CodexClient, item_id: str, text: str) -> list:
    return await client._map_notification("item/agentMessage/delta", {
        "itemId": item_id, "turnId": "turn-1", "delta": text,
    })


def test_codex_can_steer(tmp_path):
    assert CodexBackend.capabilities.supports_steer is True
    assert _client(tmp_path).supports_steer is True


@pytest.mark.asyncio
async def test_steer_sends_turn_steer_for_the_current_turn(tmp_path):
    client = _client(tmp_path)
    requests = client._transport.request = _Requests()
    assert await client.steer(TurnInput(text="also this"), "m2") is True
    assert requests.calls == [("turn/steer", {
        "threadId": "thread-1",
        "expectedTurnId": "turn-1",
        "clientUserMessageId": "m2",
        "input": [{"type": "text", "text": "also this"}],
    })]


@pytest.mark.asyncio
async def test_no_steer_without_a_turn(tmp_path):
    client = _client(tmp_path)
    requests = client._transport.request = _Requests()
    client._turn_id = None
    assert await client.steer(TurnInput(text="x"), "m2") is False
    assert requests.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [
    CodexRpcError(-32600, "no active turn to steer"),
    CodexRpcError(-32600, "expected active turn id `turn-1` but found `turn-2`"),
    CodexRpcError(-32600, "cannot steer a compact turn", {
        "codexErrorInfo": {"activeTurnNotSteerable": {"turnKind": "compact"}},
    }),
])
async def test_a_refused_steer_is_false_and_never_delivered(tmp_path, error):
    client = _client(tmp_path)
    client._transport.request = _Requests(error)
    assert await client.steer(TurnInput(text="x"), "m2") is False
    assert await _started(client, _user_item("m2")) == []


@pytest.mark.asyncio
async def test_the_user_message_item_of_a_steer_delivers_it_once(tmp_path):
    client = _client(tmp_path)
    client._transport.request = _Requests()
    await client.steer(TurnInput(text="also this"), "m2")
    assert await _started(client, _user_item("m2")) == [
        ev.SteerDelivered(client_msg_id="m2", retracted_text=""),
    ]
    assert await _completed(client, _user_item("m2")) == []


@pytest.mark.asyncio
async def test_the_turns_own_input_and_unknown_ids_deliver_nothing(tmp_path):
    client = _client(tmp_path)
    client._transport.request = _Requests()
    await client.steer(TurnInput(text="also this"), "m2")
    assert await _started(client, _user_item(None, "the first message")) == []
    assert await _started(client, _user_item("other")) == []
    # Delivered from item/completed when no item/started came.
    assert await _completed(client, _user_item("m2")) == [
        ev.SteerDelivered(client_msg_id="m2", retracted_text=""),
    ]


@pytest.mark.asyncio
async def test_a_steer_is_known_as_arrived_when_the_transport_gets_its_item(tmp_path):
    # Before the consumer of the turn reads it (it can lag behind).
    client = _client(tmp_path)
    client._transport.request = _Requests()
    await client.steer(TurnInput(text="also this"), "m2")
    client._transport.on_notification({"method": "item/started", "params": {"item": _user_item("other")}})
    assert client.arrived_steers() == set()
    client._transport.on_notification({"method": "item/started", "params": {"item": _user_item("m2")}})
    assert client.arrived_steers() == {"m2"}


@pytest.mark.asyncio
async def test_the_answer_that_a_steer_stops_is_taken_back(tmp_path):
    client = _client(tmp_path)
    client._transport.request = _Requests()
    await _started(client, {"id": "msg-a", "type": "agentMessage", "text": ""})
    assert await _delta(client, "msg-a", "Riv") == [ev.TextDelta(text="Riv")]
    await client.steer(TurnInput(text="also KIWI"), "m2")
    assert await _started(client, _user_item("m2")) == [
        ev.SteerDelivered(client_msg_id="m2", retracted_text="Riv"),
    ]
    # A late delta of the stopped answer is dropped; the new answer streams.
    assert await _delta(client, "msg-a", "ers") == []
    await _started(client, {"id": "msg-b", "type": "agentMessage", "text": ""})
    assert await _delta(client, "msg-b", "Rivers.") == [ev.TextDelta(text="Rivers.")]


@pytest.mark.asyncio
async def test_a_completed_answer_is_not_taken_back(tmp_path):
    client = _client(tmp_path)
    client._transport.request = _Requests()
    await _started(client, {"id": "msg-a", "type": "agentMessage", "text": ""})
    await _delta(client, "msg-a", "Running the command now.")
    await _completed(client, {"id": "msg-a", "type": "agentMessage", "text": "Running the command now."})
    await client.steer(TurnInput(text="also BANANA"), "m2")
    assert await _started(client, _user_item("m2")) == [
        ev.SteerDelivered(client_msg_id="m2", retracted_text=""),
    ]


@pytest.mark.asyncio
async def test_a_steer_without_an_answer_may_still_be_delivered(tmp_path):
    # No answer in time: Codex can have the message. The delivery is still
    # known by its id; the engine queues it at the end of the turn otherwise.
    client = _client(tmp_path)
    client._transport.request = _Requests(
        TransportDiedError("codex app-server did not answer turn/steer within 10s"),
    )
    assert await client.steer(TurnInput(text="x"), "m2") is True
    assert await _started(client, _user_item("m2")) == [
        ev.SteerDelivered(client_msg_id="m2", retracted_text=""),
    ]

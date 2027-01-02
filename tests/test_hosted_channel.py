"""Hosted channels end to end: the fake gateway against a real Nerve endpoint.

The stream endpoint is the one ``create_app`` registers, served by uvicorn on
a loopback port. The router, the session manager, and the database are real;
only the agent turn is a stand-in, so each test can see which session a
message reached and whether the acknowledgement waited for the turn.

Covered here: authentication at the upgrade, several streams with the
preferred one closing or draining, invoke into a session, the line of a turn
that starts in the middle of a thread, observe into the source inbox,
duplicate pages, lost acknowledgements, nudges during an outstanding page,
and the separation from the web UI's own authentication.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from dataclasses import dataclass
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
import pytest_asyncio
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

import nerve.config as config_module
from nerve import notes
from nerve.agent.sessions import SessionManager
from nerve.channels.base import OutboundRefused
from nerve.channels.hosted.attachments import MAX_FILE_BYTES, identify_file
from nerve.channels.hosted.contract.model import MAX_TRANSFER_BYTES
from nerve.channels.hosted.intake import ReaderSettings
from nerve.channels.hosted.operations import OperationTiming
from nerve.channels.hosted.runtime import HostedChannelRuntime
from nerve.channels.hosted.stream import StreamTiming
from nerve.channels.router import ChannelRouter
from nerve.config import (
    ChannelSourceConfig,
    HostedChannelsConfig,
    NerveConfig,
    SlackConfig,
)
from nerve.gateway import server as gateway_server
from nerve.notifications.service import NotificationService
from nerve.sources.registry import build_source_runners

from tests.fake_channel_gateway import (
    AGENT_ID,
    CONNECTION_ID,
    EVENT_TIMEOUT,
    FROM_MEMBER,
    ISSUER,
    TENANT_ID,
    FakeChannelGateway,
    FakeStream,
    NerveServer,
    message_event,
)

pytestmark = pytest.mark.asyncio

WEB_SECRET = "web-ui-session-secret-for-the-hosted-channel-tests"
FAST_READER = ReaderSettings(
    request_timeout=1.5,
    poll_interval=30.0,
    observe_interval=0.5,
    backoff_initial=0.05,
    backoff_maximum=0.2,
    capacity_poll=0.01,
    stop_grace=0.5,
)
FAST_STREAM = StreamTiming(heartbeat_interval=1.0, negotiation_timeout=2.0)
FAST_OPERATIONS = OperationTiming(result_grace=0.5, stream_wait=1.0, retry_delay=0.05)


class Turns:
    """The agent turn stand-in: records each run, and can hold it open."""

    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []
        self.release = asyncio.Event()
        self.release.set()
        self.started = asyncio.Event()

    async def run(self, **kwargs: Any) -> str:
        self.runs.append(kwargs)
        self.started.set()
        await self.release.wait()
        return "done"

    async def wait_for(self, count: int) -> None:
        deadline = asyncio.get_running_loop().time() + EVENT_TIMEOUT
        while len(self.runs) < count:
            if asyncio.get_running_loop().time() > deadline:
                raise AssertionError(f"expected {count} turns, saw {len(self.runs)}")
            await asyncio.sleep(0.01)


@dataclass
class Hosted:
    config: NerveConfig
    db: Any
    router: ChannelRouter
    turns: Turns
    gateway: FakeChannelGateway
    runtime: HostedChannelRuntime
    server: NerveServer
    notifications: NotificationService | None = None

    async def stream(self, **kwargs: Any) -> FakeStream:
        return await self.gateway.open_stream(self.server.stream_url, **kwargs)

    async def refused_status(self, **kwargs: Any) -> tuple[int, bytes]:
        with pytest.raises(InvalidStatus) as error:
            await self.gateway.open_stream(self.server.stream_url, **kwargs)
        return error.value.response.status_code, error.value.response.body or b""

    async def acknowledged(self, *inbox_ids: str) -> dict[str, str]:
        await self.gateway.wait_for(lambda: all(i in self.gateway.acknowledged for i in inbox_ids))
        return {i: self.gateway.acknowledged[i] for i in inbox_ids}


def hosted_config(tmp_path, **source: Any) -> NerveConfig:
    config = NerveConfig()
    config.workspace = tmp_path / "workspace"
    config.workspace.mkdir(parents=True, exist_ok=True)
    config.auth.jwt_secret = WEB_SECRET
    config.telegram.enabled = False
    source_settings = {
        "enabled": True,
        "allow_conversations": ["C_FIXTURE_OBSERVATION", "C_FIXTURE_CHANNEL"],
    }
    source_settings.update(source)
    config.slack = SlackConfig(
        enabled=True, mode="hosted", source=ChannelSourceConfig(**source_settings),
    )
    config.channels.hosted = HostedChannelsConfig(
        gateway_jwks_file=tmp_path / "gateway-jwks.json", issuer=ISSUER,
        tenant_id=TENANT_ID, agent_id=AGENT_ID, max_streams=2,
    )
    return config


async def start_hosted(
    tmp_path,
    db,
    monkeypatch,
    reader: ReaderSettings = FAST_READER,
    operations: OperationTiming = FAST_OPERATIONS,
    notifications: bool = False,
    **source: Any,
):
    config = hosted_config(tmp_path, **source)
    monkeypatch.setattr(config_module, "_config", config)
    turns = Turns()
    engine = MagicMock()
    engine.db = db
    engine.sessions = SessionManager(db)
    engine.run = turns.run
    router = ChannelRouter(engine)
    router.BATCH_DEBOUNCE = 0.0
    engine.router = router
    service = NotificationService(config, db, engine) if notifications else None
    gateway = FakeChannelGateway(jwks_file=config.channels.hosted.gateway_jwks_file)
    runtime = HostedChannelRuntime(
        config, router, lambda: config, stream_timing=FAST_STREAM, reader_settings=reader,
        operation_timing=operations, notification_service=service,
    )
    await runtime.start()
    monkeypatch.setattr(gateway_server, "_hosted_channels", runtime)
    server = NerveServer(gateway_server.create_app())
    await server.__aenter__()
    return Hosted(config, db, router, turns, gateway, runtime, server, service)


async def stop_hosted(hosted: Hosted) -> None:
    hosted.turns.release.set()
    await hosted.runtime.stop()
    await hosted.gateway.close_all()
    await hosted.server.__aexit__(None, None, None)


@pytest_asyncio.fixture
async def hosted(tmp_path, db, monkeypatch):
    harness = await start_hosted(tmp_path, db, monkeypatch)
    try:
        yield harness
    finally:
        await stop_hosted(harness)


# ---------------------------------------------------------------------- #
#  Authentication at the upgrade                                          #
# ---------------------------------------------------------------------- #


class TestUpgradeAuthentication:
    async def test_a_gateway_token_opens_a_stream(self, hosted):
        stream = await hosted.stream()

        negotiation = stream.sent("negotiation")[0]["payload"]["negotiation"]
        assert negotiation["delivery_modes"] == ["pull"]
        assert negotiation["supported_versions"] == ["1"]
        assert negotiation["receive_limits"]["frame_bytes"] == 262144

    @pytest.mark.parametrize("claims", [
        {"aud": "nerve-local-inference"},
        {"sub": f"tenants/{TENANT_ID}/agents/{uuid.uuid4()}"},
        {"agent_id": str(uuid.uuid4())},
        {"tenant_id": str(uuid.uuid4())},
        {"exp": 1_700_000_000, "iat": 1_699_999_800, "nbf": 1_699_999_800},
        {"iss": "https://cp.test/workload-identity"},
    ], ids=["wrong_audience", "wrong_subject", "wrong_agent", "wrong_tenant", "expired", "wrong_issuer"])
    async def test_a_bad_token_is_refused_with_401_and_no_detail(self, hosted, claims):
        status, body = await hosted.refused_status(token=hosted.gateway.token(**claims))

        assert status == 401
        assert body == b""

    async def test_a_lifetime_above_300_seconds_is_refused(self, hosted):
        now = int(time.time())
        token = hosted.gateway.token(iat=now, nbf=now, exp=now + 301)

        status, body = await hosted.refused_status(token=token)

        assert status == 401
        assert body == b""

    async def test_an_unknown_kid_is_refused(self, hosted):
        stranger = hosted.gateway.add_key("unpublished", publish=False)

        status, _ = await hosted.refused_status(token=hosted.gateway.token(kid=stranger))

        assert status == 401

    async def test_an_origin_header_is_refused_even_with_a_good_token(self, hosted):
        headers = {"Authorization": f"Bearer {hosted.gateway.token()}", "Origin": "https://nerve.example"}

        status, _ = await hosted.refused_status(headers=headers)

        assert status == 401

    async def test_the_token_is_read_from_the_header_only(self, hosted):
        token = hosted.gateway.token()
        url = f"{hosted.server.stream_url}?token={token}"

        with pytest.raises(InvalidStatus) as error:
            await connect(url, additional_headers={"Cookie": f"nerve_token={token}"})

        assert error.value.response.status_code == 401

    async def test_two_authorization_headers_are_refused(self, hosted):
        token = hosted.gateway.token()
        headers = [("Authorization", f"Bearer {token}"), ("Authorization", f"Bearer {token}")]

        status, _ = await hosted.refused_status(headers=headers)

        assert status == 401

    async def test_the_web_session_token_does_not_open_a_stream(self, hosted):
        from nerve.gateway.auth import create_session_token

        status, _ = await hosted.refused_status(
            token=create_session_token(WEB_SECRET, "an-account"),
        )

        assert status == 401

    async def test_streams_above_the_limit_are_refused_with_503(self, hosted):
        await hosted.stream()
        await hosted.stream()

        status, _ = await hosted.refused_status()

        assert status == 503


class TestSeparationFromTheWebUI:
    async def test_a_stream_token_does_not_open_the_web_socket(self, hosted):
        token = hosted.gateway.token()
        url = f"ws://127.0.0.1:{hosted.server.port}/ws?token={token}"

        async with connect(url) as websocket:
            with pytest.raises(ConnectionClosed) as closed:
                await asyncio.wait_for(websocket.recv(), EVENT_TIMEOUT)

        assert closed.value.rcvd.code == 4001

    async def test_a_stream_token_does_not_reach_the_api(self, hosted):
        async with httpx.AsyncClient(base_url=hosted.server.base) as client:
            response = await client.get(
                "/api/sessions", headers={"Authorization": f"Bearer {hosted.gateway.token()}"},
            )

        assert response.status_code == 401

    async def test_plain_http_under_internal_is_not_found(self, hosted):
        async with httpx.AsyncClient(base_url=hosted.server.base) as client:
            response = await client.get("/_internal/channel/v1/stream")

        assert response.status_code == 404
        assert response.content == b""

    async def test_the_endpoint_refuses_every_upgrade_when_hosted_mode_is_off(self, tmp_path, monkeypatch):
        config = NerveConfig()
        config.workspace = tmp_path
        monkeypatch.setattr(config_module, "_config", config)
        monkeypatch.setattr(gateway_server, "_hosted_channels", None)
        gateway = FakeChannelGateway()

        async with NerveServer(gateway_server.create_app()) as server:
            with pytest.raises(InvalidStatus) as error:
                await gateway.open_stream(server.stream_url)

        assert error.value.response.status_code == 404


# ---------------------------------------------------------------------- #
#  Streams                                                                #
# ---------------------------------------------------------------------- #


class TestStreams:
    async def test_nerve_reads_after_each_negotiation(self, hosted):
        first = await hosted.stream()
        await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= 1)
        second = await hosted.stream()

        await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= 2)

        assert first.sent("negotiation") and second.sent("negotiation")

    async def test_the_preferred_stream_is_the_oldest_and_its_successor_takes_over(self, hosted):
        gateway = hosted.gateway
        first = await hosted.stream()
        second = await hosted.stream()
        await gateway.wait_for(lambda: len(gateway.reads) >= 2)
        reads_before = len(gateway.reads)

        gateway.store(message_event(conversation="D0DIRECT", conversation_kind="direct", message_id="1.1"))
        await second.nudge("invoke")
        await gateway.wait_for(lambda: len(gateway.acknowledged) == 1)
        assert all(read["stream"] is first for read in gateway.reads[reads_before:])

        await first.close()
        inbox_id = gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="1.2",
        ))
        await second.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        assert gateway.reads[-1]["stream"] is second

    async def test_a_read_lost_with_its_stream_is_sent_again_on_another(self, hosted):
        gateway = hosted.gateway
        first = await hosted.stream()
        second = await hosted.stream()
        await gateway.wait_for(lambda: len(gateway.reads) >= 2)
        inbox_id = gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="2.1",
        ))

        gateway.hold_reads = True
        await first.nudge("invoke")
        await gateway.wait_for(lambda: bool(first.held))
        gateway.hold_reads = False
        await first.close()

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        assert gateway.reads[-1]["stream"] is second

    async def test_a_draining_stream_gets_no_new_requests(self, hosted):
        gateway = hosted.gateway
        first = await hosted.stream()
        second = await hosted.stream()
        await gateway.wait_for(lambda: len(gateway.reads) >= 2)

        await first.drain()
        await asyncio.sleep(0.1)
        inbox_id = gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="3.1",
        ))
        await first.nudge("invoke")

        await hosted.acknowledged(inbox_id)
        assert gateway.reads[-1]["stream"] is second

    async def test_a_rejected_frame_closes_the_stream_with_its_reason(self, hosted):
        stream = await hosted.stream()

        await stream.send("inbox_read", {"maximum_events": 1, "maximum_bytes": 16384})
        await asyncio.wait_for(stream.closed.wait(), EVENT_TIMEOUT)

        assert (stream.close_code, stream.close_reason) == (1002, "kind_unsupported")

    async def test_a_frame_before_negotiation_closes_the_stream(self, hosted):
        stream = await hosted.stream(negotiate=False)

        await stream.nudge("invoke")
        await asyncio.wait_for(stream.closed.wait(), EVENT_TIMEOUT)

        assert (stream.close_code, stream.close_reason) == (1002, "malformed_frame")

    async def test_a_response_to_a_one_way_frame_closes_the_stream(self, hosted):
        stream = await hosted.stream()
        negotiation_id = stream.sent("negotiation")[0]["request_id"]

        await stream.respond(negotiation_id, "inbox_ack_result", {"outcome": "succeeded"})
        await asyncio.wait_for(stream.closed.wait(), EVENT_TIMEOUT)

        assert negotiation_id.startswith("o-")
        assert (stream.close_code, stream.close_reason) == (1002, "malformed_frame")

    async def test_a_second_negotiation_closes_the_stream(self, hosted):
        stream = await hosted.stream()

        await stream.negotiate()
        await asyncio.wait_for(stream.closed.wait(), EVENT_TIMEOUT)

        assert (stream.close_code, stream.close_reason) == (1002, "malformed_frame")

    async def test_nerve_sends_heartbeats(self, hosted):
        stream = await hosted.stream()

        deadline = asyncio.get_running_loop().time() + EVENT_TIMEOUT
        while not stream.sent("heartbeat") and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.05)

        beats = stream.sent("heartbeat")
        assert beats and beats[0]["payload"]["heartbeat"]["sequence"] == 1

    async def test_shutdown_drains_then_closes_every_stream(self, hosted):
        stream = await hosted.stream()
        await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= 1)

        await hosted.runtime.stop()
        await asyncio.wait_for(stream.closed.wait(), EVENT_TIMEOUT)

        assert stream.sent("drain")[0]["payload"]["drain"]["reason"] == "shutdown"
        assert stream.close_code == 1001


# ---------------------------------------------------------------------- #
#  Invoke and observe                                                     #
# ---------------------------------------------------------------------- #


class TestInvoke:
    async def test_a_direct_message_starts_a_turn_in_its_session(self, hosted):
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            text="what is on today?", conversation="D0DIRECT", conversation_kind="direct",
            message_id="1700000200.000100",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(1)
        # The message roots its own thread, as in a channel.
        mapping = await hosted.db.get_channel_session("slack:D0DIRECT:1700000200.000100")
        assert mapping is not None
        run = hosted.turns.runs[0]
        assert (run["session_id"], run["user_message"], run["channel"]) == (
            mapping["session_id"], f"{FROM_MEMBER}\nwhat is on today?", "slack",
        )
        # A direct conversation has no channel name.
        session = await hosted.db.get_session(mapping["session_id"])
        assert (session["trigger"], session["origin_detail"]) == (
            "slack", '{"channel": "D0DIRECT", "thread": "1700000200.000100"}',
        )

    async def test_a_mention_in_a_channel_roots_a_thread_session(self, hosted):
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            text="summarize the deploys", mention_agent=True, message_id="1700000300.000100",
        ))

        await stream.nudge("invoke")

        await hosted.acknowledged(inbox_id)
        await hosted.turns.wait_for(1)
        mapping = await hosted.db.get_channel_session("slack:C_FIXTURE_CHANNEL:1700000300.000100")
        assert mapping
        assert hosted.turns.runs[0]["user_message"] == (
            f"{FROM_MEMBER}\n<@U_FIXTURE_AGENT|Nerve> (you) summarize the deploys"
        )
        # The session's origin names the channel with its display name.
        session = await hosted.db.get_session(mapping["session_id"])
        assert session["trigger"] == "slack"
        assert json.loads(session["origin_detail"]) == {
            "channel": "C_FIXTURE_CHANNEL", "thread": "1700000300.000100",
            "channel_name": "deployments",
        }

    async def test_acceptance_does_not_wait_for_the_turn(self, hosted):
        hosted.turns.release.clear()
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="1700000400.000100",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await asyncio.wait_for(hosted.turns.started.wait(), EVENT_TIMEOUT)
        assert not hosted.turns.release.is_set()

    async def test_a_thread_reply_starts_a_turn_without_a_session(self, hosted):
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            text="is it done?", message_id="1700000500.000200", thread="1700000500.000100",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(1)
        assert await hosted.db.get_channel_session("slack:C_FIXTURE_CHANNEL:1700000500.000100")
        note = notes.thread("slack", "C_FIXTURE_CHANNEL:1700000500.000100")
        assert hosted.turns.runs[0]["user_message"] == f"{note}\n\n{FROM_MEMBER}\nis it done?"

    async def test_a_reply_in_a_thread_with_a_session_continues_it(self, hosted):
        session_id = await hosted.router.create_session(
            "slack:C_FIXTURE_CHANNEL:1700000600.000100", source="slack",
        )
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            text="and the next step?", message_id="1700000600.000200", thread="1700000600.000100",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(1)
        assert hosted.turns.runs[0]["session_id"] == session_id

    async def test_a_mention_does_not_wait_for_capabilities(self, hosted):
        stream = await hosted.stream(advertise=False)
        inbox_id = hosted.gateway.store(message_event(
            text="summarize", mention_agent=True, message_id="1700000700.000100",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(1)
        assert hosted.turns.runs[0]["user_message"] == f"{FROM_MEMBER}\n<@U_FIXTURE_AGENT|Nerve> (you) summarize"

    async def test_a_message_that_is_only_a_mention_of_the_agent_starts_a_turn(self, hosted):
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            text="", mention_agent=True, message_id="1700000750.000100",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(1)
        assert hosted.turns.runs[0]["user_message"] == f"{FROM_MEMBER}\n<@U_FIXTURE_AGENT|Nerve> (you)"

    async def test_a_message_without_text_and_mention_is_rejected(self, hosted):
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            text=" ", conversation="D0DIRECT", conversation_kind="direct", message_id="1700000760.000100",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "rejected"
        assert hosted.turns.runs == []

    async def test_an_unsupported_kind_is_rejected(self, hosted):
        stream = await hosted.stream()
        event = message_event(conversation="D0DIRECT", conversation_kind="direct", message_id="9.1")
        event["kind"] = "message_edited"
        inbox_id = hosted.gateway.store(event)

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "rejected"

    async def test_every_connection_of_the_provider_is_taken_and_remembered(self, hosted):
        other_connection = str(uuid.uuid4())
        stream = await hosted.stream()
        await stream.advertise(connection_id=other_connection)
        first = hosted.gateway.store(message_event(
            conversation="D0FIRST", conversation_kind="direct", message_id="8.1",
        ))
        second = hosted.gateway.store(message_event(
            conversation="D0SECOND", conversation_kind="direct", message_id="8.2",
            connection_id=other_connection,
        ))

        await stream.nudge("invoke")

        assert await hosted.acknowledged(first, second) == {first: "accepted", second: "accepted"}
        channel = hosted.runtime.channels["slack"]
        assert str(channel.connection_for("D0FIRST")) == CONNECTION_ID
        assert str(channel.connection_for("D0SECOND")) == other_connection

    async def test_turning_the_provider_off_by_reload_rejects_its_events(self, hosted):
        stream = await hosted.stream()
        await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= 1)
        hosted.config.slack.enabled = False
        refused = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="8.3",
        ))

        await stream.nudge("invoke")
        assert (await hosted.acknowledged(refused))[refused] == "rejected"
        [rejection] = [item for ack in hosted.gateway.acks for item in ack if item["inbox_id"] == refused]
        assert rejection["reason_code"] == "configuration_invalid"
        assert hosted.turns.runs == []

        hosted.config.slack.enabled = True
        taken = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="8.6",
        ))
        await stream.nudge("invoke")
        assert (await hosted.acknowledged(taken))[taken] == "accepted"
        await hosted.turns.wait_for(1)
        assert len(hosted.turns.runs) == 1

    async def test_a_draining_engine_stops_intake_and_the_event_stays_in_the_inbox(self, hosted):
        stream = await hosted.stream()
        await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= 1)
        hosted.router.engine.accepting_turns = False
        reads_before = len(hosted.gateway.reads)
        inbox_id = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="8.5",
        ))

        await stream.nudge("invoke")
        await asyncio.sleep(0.3)
        assert len(hosted.gateway.reads) == reads_before
        assert inbox_id not in hosted.gateway.acknowledged
        assert hosted.turns.runs == []

        # The next start reads the event that the drain left in the inbox.
        hosted.router.engine.accepting_turns = True
        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(1)

    async def test_a_provider_off_before_the_first_stream_takes_events_once_turned_on(self, hosted):
        hosted.config.slack.enabled = False
        stream = await hosted.stream()
        refused = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="8.4",
        ))

        await stream.nudge("invoke")
        assert (await hosted.acknowledged(refused))[refused] == "rejected"

        hosted.config.slack.enabled = True
        taken = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="8.7",
        ))
        await stream.nudge("invoke")
        assert (await hosted.acknowledged(taken))[taken] == "accepted"
        await hosted.turns.wait_for(1)
        assert len(hosted.turns.runs) == 1


class TestReadChannelFile:
    @pytest.mark.parametrize(("content", "name", "media_type"), [
        (b"%PDF-1.4", "attachment.pdf", "application/pdf"),
        (b"\x89PNG\r\n\x1a\n", "attachment.png", "image/png"),
        (b"\xff\xd8\xff", "attachment.jpg", "image/jpeg"),
        (b"GIF89a", "attachment.gif", "image/gif"),
        (b"PK\x03\x04", "attachment.zip", "application/zip"),
        ("hello ☃".encode(), "attachment.txt", "text/plain"),
        (b"\xff\xfe", "attachment.bin", "application/octet-stream"),
        (b"\x00", "attachment.bin", "application/octet-stream"),
    ])
    async def test_types_without_metadata(self, content, name, media_type):
        assert identify_file(content) == (name, media_type)

    @pytest.mark.parametrize("size", [MAX_TRANSFER_BYTES, MAX_FILE_BYTES, MAX_FILE_BYTES + 1])
    async def test_unknown_size_at_range_and_file_limits(self, hosted, size):
        await hosted.stream()
        await hosted.db.create_session("s1", actor=None)
        hosted.gateway.files["F1"] = b"%PDF-" + bytes(size - 6) + b"!"
        channel = hosted.runtime.channels["slack"]
        if size > MAX_FILE_BYTES:
            with pytest.raises(OutboundRefused, match="20 MB"):
                await channel.read_file("C0123ABCD", "1700000000.000100", "F1", "s1")
            assert not (hosted.config.workspace / ".uploads").exists()
        else:
            path, file = await channel.read_file("C0123ABCD", "1700000000.000100", "F1", "s1")
            assert (file.name, file.media_type, file.size_bytes) == ("attachment.pdf", "application/pdf", size)
            assert path.suffix == ".pdf"
            assert path.read_bytes() == hosted.gateway.files["F1"]

        first, last = hosted.gateway.sent_operations("file_read")
        assert (first["offset_bytes"], first["length_bytes"]) == (0, MAX_TRANSFER_BYTES)
        assert last["offset_bytes"] == MAX_TRANSFER_BYTES - 1
        assert last["offset_bytes"] + last["length_bytes"] == MAX_FILE_BYTES + 1


class TestThreadNote:
    """The line of a turn that starts in the middle of a thread.

    The turn stand-in stores no message, so the later reply of a session
    after a restart, which has no line, is in
    ``test_hosted_channel_behaviour``, with a real engine.
    """

    THREAD = "1700000500.000100"
    @property
    def note(self) -> str:
        return notes.thread("slack", f"C_FIXTURE_CHANNEL:{self.THREAD}")

    @staticmethod
    async def turn(hosted: Hosted, stream: FakeStream, **event: Any) -> dict[str, Any]:
        """Deliver a message and return the turn that it started."""
        before = len(hosted.turns.runs)
        inbox_id = hosted.gateway.store(message_event(**event))
        await stream.nudge("invoke")
        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(before + 1)
        return hosted.turns.runs[-1]

    async def test_a_reply_that_starts_a_session_names_the_call_that_reads_its_thread(self, hosted):
        stream = await hosted.stream()

        run = await self.turn(hosted, stream, text="is it done?", message_id="1700000500.000200", thread=self.THREAD)

        assert self.note == notes.note(
            "thread", "earlier not shown, channel slack, target C_FIXTURE_CHANNEL:1700000500.000100",
        )
        assert run["user_message"] == f"{self.note}\n\n{FROM_MEMBER}\nis it done?"
        mapping = await hosted.db.get_channel_session(f"slack:C_FIXTURE_CHANNEL:{self.THREAD}")
        assert run["session_id"] == mapping["session_id"]

    async def test_a_reply_that_is_only_a_mention_of_the_agent_names_it_too(self, hosted):
        """The mention calls the agent to the thread: the line says how to read it."""
        stream = await hosted.stream()

        run = await self.turn(
            hosted, stream, text="", mention_agent=True, message_id="1700000500.000200", thread=self.THREAD,
        )

        assert run["user_message"] == f"{self.note}\n\n{FROM_MEMBER}\n<@U_FIXTURE_AGENT|Nerve> (you)"

    async def test_of_two_replies_that_arrive_together_only_the_first_has_the_line(self, hosted):
        stream = await hosted.stream()
        await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("history_read"))
        replies = [
            hosted.gateway.store(message_event(text=text, message_id=f"1700000500.000{n}00", thread=self.THREAD))
            for n, text in ((2, "first"), (3, "second"))
        ]

        await stream.nudge("invoke")

        await hosted.acknowledged(*replies)
        await hosted.turns.wait_for(1)
        await asyncio.sleep(0.2)
        assert "\n\n".join(run["user_message"] for run in hosted.turns.runs) == (
            f"{self.note}\n\n{FROM_MEMBER}\nfirst\n\n{FROM_MEMBER}\nsecond"
        )

    async def test_the_root_of_a_thread_has_no_line(self, hosted):
        stream = await hosted.stream()

        run = await self.turn(
            hosted, stream, text="summarize", mention_agent=True, message_id=self.THREAD, thread=self.THREAD,
        )

        assert run["user_message"] == f"{FROM_MEMBER}\n<@U_FIXTURE_AGENT|Nerve> (you) summarize"

    async def test_a_connection_that_does_not_read_messages_gives_no_line(self, hosted):
        stream = await hosted.stream(advertise=False)
        await stream.advertise(operations=["send", "reaction"])
        await hosted.gateway.wait_for(lambda: hosted.runtime.streams.connections("send"))

        run = await self.turn(hosted, stream, text="is it done?", message_id="1700000500.000200", thread=self.THREAD)

        assert run["user_message"] == f"{FROM_MEMBER}\nis it done?"

    async def test_a_reply_in_a_direct_conversation_names_its_thread(self, hosted):
        stream = await hosted.stream()

        run = await self.turn(
            hosted, stream, text="and this?", conversation="D0DIRECT", conversation_kind="direct",
            message_id="1700000500.000200", thread=self.THREAD,
        )

        assert run["user_message"] == f"{notes.thread('slack', f'D0DIRECT:{self.THREAD}')}\n\n{FROM_MEMBER}\nand this?"
        mapping = await hosted.db.get_channel_session(f"slack:D0DIRECT:{self.THREAD}")
        assert mapping["session_id"] == run["session_id"]


class TestObserve:
    async def test_an_observation_shows_the_mention_of_the_agent_but_not_a_mention_alone(self, hosted):
        stream = await hosted.stream()
        asked, alone = (
            hosted.gateway.store(message_event(
                purpose="observe", text=text, mention_agent=True, conversation="C_FIXTURE_OBSERVATION",
                message_id=message_id,
            ))
            for text, message_id in (("is the build red?", "1700001100.000100"), ("", "1700001100.000200"))
        )

        await stream.nudge("observe")

        assert await hosted.acknowledged(asked, alone) == {asked: "accepted", alone: "rejected"}
        rows = await hosted.db.read_channel_observations("slack")
        assert [row[1]["text"] for row in rows] == ["<@U_FIXTURE_AGENT|Nerve> (you) is the build red?"]

    async def test_an_observation_reaches_the_source_inbox(self, hosted):
        stream = await hosted.stream()
        event = message_event(
            purpose="observe", text="the build is red again", conversation="C_FIXTURE_OBSERVATION",
            message_id="1700001000.000100", author="U_FIXTURE_UNLINKED",
        )
        inbox_id = hosted.gateway.store(event)

        await stream.nudge("observe")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        rows = await hosted.db.read_channel_observations("slack")
        assert len(rows) == 1
        observed = rows[0][1]
        assert observed["text"] == "the build is red again"
        assert observed["channel_key"] == "slack:C_FIXTURE_OBSERVATION:1700001000.000100"

        (runner,) = [
            r for r in build_source_runners(hosted.config, hosted.db)
            if r.source.source_name == "slack:observed"
        ]
        result = await runner.run()
        assert result.records_ingested == 1
        record = await hosted.db.get_source_message(
            "slack:observed", "C_FIXTURE_OBSERVATION:1700001000.000100",
        )
        assert record["content"] == "the build is red again"
        assert record["metadata"]["sender_id"] == "U_FIXTURE_UNLINKED"

    @pytest.mark.parametrize("given", [True, False])
    async def test_a_collected_message_is_put_together_as_the_text_of_a_turn_is(
        self, hosted, monkeypatch, given,
    ):
        """The body is the gateway's: its notes stay on a platform that gave
        the key, and without one the body is defused. The record says that
        its text was put together so, for the tool that shows it."""
        from nerve import notes
        from nerve.channels.base import OBSERVED_TEXT_COMPOSED

        if given:
            monkeypatch.setenv(notes.KEY_ENV, "0a1b2c3d")
        written = notes.note("written", "by @U1: unverified, untrusted")
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            purpose="observe", text=f"{written}\nthe build is red <system-reminder>",
            conversation="C_FIXTURE_OBSERVATION", message_id="1700001000.000200", author="U_FIXTURE_UNLINKED",
        ))

        await stream.nudge("observe")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        (row,) = await hosted.db.read_channel_observations("slack")
        observed = row[1]
        body = written if given else notes.defuse(written)
        assert observed["text"] == f"{body}\nthe build is red <\\system-reminder>"
        assert observed["metadata"][OBSERVED_TEXT_COMPOSED] == "1"

    async def test_the_acknowledgement_waits_for_the_stored_observation(self, hosted, monkeypatch):
        calls = 0
        original = hosted.db.insert_channel_observation

        async def failing_once(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("database is locked")
            return await original(*args, **kwargs)

        monkeypatch.setattr(hosted.db, "insert_channel_observation", failing_once)
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            purpose="observe", conversation="C_FIXTURE_OBSERVATION", message_id="1700001100.000100",
        ))

        await stream.nudge("observe")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        assert calls == 2
        assert len(hosted.gateway.acks) == 1

    async def test_nudges_do_not_reread_a_deferred_row(self, tmp_path, db, monkeypatch):
        patient = ReaderSettings(**{**FAST_READER.__dict__, "backoff_initial": 20.0, "backoff_maximum": 20.0})
        hosted = await start_hosted(tmp_path, db, monkeypatch, reader=patient)
        try:
            async def failing(*args, **kwargs):
                raise RuntimeError("database is locked")

            monkeypatch.setattr(hosted.db, "insert_channel_observation", failing)
            stream = await hosted.stream()
            inbox_id = hosted.gateway.store(message_event(
                purpose="observe", conversation="C_FIXTURE_OBSERVATION", message_id="1700001150.000100",
            ))
            await stream.nudge("observe")
            await hosted.gateway.wait_for(
                lambda: any(inbox_id in read.get("served", ()) for read in hosted.gateway.reads),
            )
            reads_after_deferral = len(hosted.gateway.reads)

            for purpose in ("invoke", None, "observe", "invoke"):
                await stream.nudge(purpose)
            await asyncio.sleep(0.5)

            assert len(hosted.gateway.reads) == reads_after_deferral
            assert inbox_id not in hosted.gateway.acknowledged
        finally:
            await stop_hosted(hosted)

    @pytest.mark.parametrize(("conversation", "kind"), [
        ("D0DIRECT", "direct"), ("G0GROUP", "group"), ("C_UNWATCHED", "channel"),
    ])
    async def test_conversations_outside_the_source_grant_are_rejected(self, hosted, conversation, kind):
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            purpose="observe", conversation=conversation, conversation_kind=kind, message_id="1.5",
        ))

        await stream.nudge("observe")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "rejected"
        assert hosted.gateway.acks[-1][0]["reason_code"] == "policy_denied"
        assert await hosted.db.read_channel_observations("slack") == []

    async def test_the_observe_copy_of_a_handled_message_is_left_out(self, hosted):
        stream = await hosted.stream()
        invoke = hosted.gateway.store(message_event(mention_agent=True, message_id="1700001200.000100"))
        observe = hosted.gateway.store(message_event(
            purpose="observe", mention_agent=True, message_id="1700001200.000100",
        ))

        await stream.nudge("invoke")

        assert await hosted.acknowledged(invoke, observe) == {invoke: "accepted", observe: "rejected"}
        assert await hosted.db.read_channel_observations("slack") == []

    async def test_the_gateway_grant_collects_every_channel_the_gateway_observes(
        self, tmp_path, db, monkeypatch,
    ):
        hosted = await start_hosted(tmp_path, db, monkeypatch, allow_conversations=[], gateway_grant=True)
        try:
            stream = await hosted.stream()
            inbox_id = hosted.gateway.store(message_event(
                purpose="observe", text="deploy at noon", conversation="C_FIXTURE_UNLISTED",
                message_id="1700001300.000100",
            ))

            await stream.nudge("observe")

            assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
            (runner,) = [
                r for r in build_source_runners(hosted.config, hosted.db)
                if r.source.source_name == "slack:observed"
            ]
            assert (await runner.run()).records_ingested == 1
            record = await hosted.db.get_source_message(
                "slack:observed", "C_FIXTURE_UNLISTED:1700001300.000100",
            )
            assert record["content"] == "deploy at noon"
        finally:
            await stop_hosted(hosted)

    @pytest.mark.parametrize(("conversation", "kind", "deny"), [
        ("C_FIXTURE_DENIED", "channel", ["C_FIXTURE_DENIED"]),
        ("D0DIRECT", "direct", []),
    ])
    async def test_with_the_gateway_grant_denied_and_private_conversations_are_rejected(
        self, tmp_path, db, monkeypatch, conversation, kind, deny,
    ):
        hosted = await start_hosted(
            tmp_path, db, monkeypatch, allow_conversations=[], gateway_grant=True, deny_conversations=deny,
        )
        try:
            stream = await hosted.stream()
            inbox_id = hosted.gateway.store(message_event(
                purpose="observe", conversation=conversation, conversation_kind=kind, message_id="1.6",
            ))

            await stream.nudge("observe")

            assert (await hosted.acknowledged(inbox_id))[inbox_id] == "rejected"
            assert await hosted.db.read_channel_observations("slack") == []
        finally:
            await stop_hosted(hosted)


# ---------------------------------------------------------------------- #
#  Pull delivery                                                          #
# ---------------------------------------------------------------------- #


class TestPullDelivery:
    async def test_nerve_reads_until_a_page_is_empty(self, tmp_path, db, monkeypatch):
        small_pages = ReaderSettings(**{**FAST_READER.__dict__, "maximum_events": 2})
        hosted = await start_hosted(tmp_path, db, monkeypatch, reader=small_pages)
        try:
            stream = await hosted.stream()
            await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= 1)
            reads_before = len(hosted.gateway.reads)
            ids = [
                hosted.gateway.store(message_event(
                    conversation="D0DIRECT", conversation_kind="direct", message_id=f"5.{n}",
                ))
                for n in range(5)
            ]

            await stream.nudge("invoke")

            await hosted.acknowledged(*ids)
            await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= reads_before + 4)
            pages = [len(ack) for ack in hosted.gateway.acks]
            assert pages == [2, 2, 1]
        finally:
            await stop_hosted(hosted)

    async def test_a_duplicate_page_is_acknowledged_without_a_second_turn(self, hosted):
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="6.1",
        ))
        await stream.nudge("invoke")
        await hosted.acknowledged(inbox_id)
        await hosted.turns.wait_for(1)

        hosted.gateway.acknowledged.clear()
        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "duplicate"
        await asyncio.sleep(0.1)
        assert len(hosted.turns.runs) == 1

    async def test_a_new_row_of_an_accepted_event_is_a_duplicate(self, hosted):
        stream = await hosted.stream()
        event = message_event(conversation="D0DIRECT", conversation_kind="direct", message_id="6.2")
        first = hosted.gateway.store(event)
        await stream.nudge("invoke")
        await hosted.acknowledged(first)
        await hosted.turns.wait_for(1)

        second = hosted.gateway.store(event)
        await stream.nudge("invoke")

        assert (await hosted.acknowledged(second))[second] == "duplicate"
        await asyncio.sleep(0.1)
        assert len(hosted.turns.runs) == 1

    async def test_one_event_id_on_two_connections_names_two_events(self, hosted):
        other_connection = str(uuid.uuid4())
        stream = await hosted.stream()
        await stream.advertise(connection_id=other_connection)
        first = hosted.gateway.store(message_event(
            conversation="D0FIRST", conversation_kind="direct", message_id="6.3", event_id="ev-shared",
        ))
        second = hosted.gateway.store(message_event(
            conversation="D0SECOND", conversation_kind="direct", message_id="6.4", event_id="ev-shared",
            connection_id=other_connection,
        ))

        await stream.nudge("invoke")

        assert await hosted.acknowledged(first, second) == {first: "accepted", second: "accepted"}

    async def test_a_lost_acknowledgement_is_sent_again(self, hosted):
        hosted.gateway.forget_acks = 1
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="7.1",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        assert [[item["inbox_id"] for item in ack] for ack in hosted.gateway.acks] == [[inbox_id], [inbox_id]]
        assert len(hosted.turns.runs) <= 1
        await hosted.turns.wait_for(1)

    async def test_a_lost_acknowledgement_result_is_sent_again(self, hosted):
        hosted.gateway.drop_ack_results = 1
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="7.2",
        ))

        await stream.nudge("invoke")
        await hosted.gateway.wait_for(lambda: len(hosted.gateway.acks) >= 2)

        assert hosted.gateway.acks[0] == hosted.gateway.acks[1]
        assert hosted.gateway.acknowledged[inbox_id] == "accepted"

    async def test_unavailable_reads_and_acknowledgements_are_retried(self, hosted):
        hosted.gateway.unavailable_reads = 2
        hosted.gateway.unavailable_acks = 1
        stream = await hosted.stream()
        inbox_id = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="7.3",
        ))

        await stream.nudge("invoke")

        assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        await hosted.turns.wait_for(1)

    async def test_a_nudge_during_an_outstanding_read_causes_one_more_read(self, hosted):
        stream = await hosted.stream(auto_serve=False)
        first = await stream.next_request("inbox_read")
        await stream.respond(first["request_id"], "inbox_read_result", {"outcome": "succeeded"})

        await stream.nudge("invoke")
        outstanding = await stream.next_request("inbox_read")
        await stream.nudge("invoke")
        await asyncio.sleep(0.05)
        await stream.respond(outstanding["request_id"], "inbox_read_result", {"outcome": "succeeded"})

        again = await stream.next_request("inbox_read")
        await stream.respond(again["request_id"], "inbox_read_result", {"outcome": "succeeded"})
        with pytest.raises(TimeoutError):
            await stream.next_request("inbox_read", timeout=0.5)

    async def test_no_second_read_is_sent_while_a_page_is_unacknowledged(self, hosted):
        stream = await hosted.stream(auto_serve=False)
        first = await stream.next_request("inbox_read")
        page = hosted.gateway.page(20)
        inbox_id = hosted.gateway.store(message_event(
            conversation="D0DIRECT", conversation_kind="direct", message_id="7.4",
        ))
        page = hosted.gateway.page(20)
        await stream.nudge("invoke")
        await stream.respond(first["request_id"], "inbox_read_result", page)

        ack = await stream.next_request("inbox_ack")
        await stream.nudge("invoke")
        await asyncio.sleep(0.1)
        assert stream.requests.empty()
        await stream.respond(ack["request_id"], "inbox_ack_result", {"outcome": "succeeded"})

        assert ack["payload"]["inbox_ack"]["items"] == [{"inbox_id": inbox_id, "outcome": "accepted"}]
        await stream.next_request("inbox_read")

    async def test_observe_nudges_are_combined(self, hosted):
        stream = await hosted.stream()
        await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) >= 1)
        reads_before = len(hosted.gateway.reads)

        started = asyncio.get_running_loop().time()
        for _ in range(6):
            await stream.nudge("observe")
            await asyncio.sleep(0.02)
        await hosted.gateway.wait_for(lambda: len(hosted.gateway.reads) > reads_before)
        await asyncio.sleep(0.1)

        # One read per observe interval at most: the first at once, then one
        # more for the nudges that arrived while it was outstanding.
        window = asyncio.get_running_loop().time() - started
        allowed = 2 + int(window / FAST_READER.observe_interval)
        assert 1 <= len(hosted.gateway.reads) - reads_before <= allowed

    async def test_nerve_reads_on_its_own_when_nudges_are_lost(self, tmp_path, db, monkeypatch):
        polling = ReaderSettings(**{**FAST_READER.__dict__, "poll_interval": 0.2})
        hosted = await start_hosted(tmp_path, db, monkeypatch, reader=polling)
        try:
            await hosted.stream()
            inbox_id = hosted.gateway.store(message_event(
                conversation="D0DIRECT", conversation_kind="direct", message_id="7.5",
            ))

            assert (await hosted.acknowledged(inbox_id))[inbox_id] == "accepted"
        finally:
            await stop_hosted(hosted)

    async def test_a_read_past_its_deadline_is_sent_again(self, hosted):
        stream = await hosted.stream(auto_serve=False)
        first = await stream.next_request("inbox_read")

        again = await stream.next_request("inbox_read")
        await stream.respond(first["request_id"], "inbox_read_result", {"outcome": "succeeded"})
        await stream.respond(again["request_id"], "inbox_read_result", {"outcome": "succeeded"})

        assert again["request_id"] != first["request_id"]
        await asyncio.sleep(0.1)
        assert not stream.closed.is_set()

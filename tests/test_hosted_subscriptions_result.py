"""The channel gateway's answer to the subscriptions of generic sources.

A ``subscriptions`` frame with a generic subscription ends with the
``subscriptions_result`` entry, and the gateway answers it with a
``subscriptions_result`` frame: for each generic source, whether it took the
subscription, refused it, or does not serve the provider. The runtime keeps
the newest answer, and ``nerve doctor``, ``GET /api/sources/health`` and the
``sync_status`` tool show it. ``fixtures/channel_contract`` holds byte-exact
copies of the contract's samples of the entry and of the answer.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from nerve import cli
from nerve.agent.tools.handlers.sources import sync_status_handler
from nerve.channels.hosted.contract import (
    SUBSCRIPTIONS_RESULT_PROVIDER,
    Envelope,
    Payload,
    Rejected,
    SourceSubscription,
    Subscriptions,
    SubscriptionsResult,
    decode_envelope,
)
from nerve.channels.hosted.contract.model import MAX_SUBSCRIPTION_DETAIL_BYTES, RECORDLESS_PROVIDERS
from nerve.channels.hosted.contract.wire import decode_record, encode_record
from nerve.channels.hosted.runtime import published_subscriptions
from nerve.channels.hosted.sources import subscriptions_for
from nerve.cli import doctor_report
from nerve.config import HostedSourceConfig, NerveConfig
from nerve.gateway import server as gateway_server
from nerve.gateway.routes.sources import get_source_health
from tests.fake_channel_gateway import NON_MEMBER_ENTRY
from tests.test_hosted_generic_sources import EXAMPLE, start
from tests.test_hosted_generic_sources import doctor_config as hosted_doctor_config
from tests.test_hosted_linear_source import doctor_config as linear_doctor_config
from tests.test_hosted_linear_source import stop
from tests.test_hosted_sources import eventually

FIXTURES = Path(__file__).parent / "fixtures" / "channel_contract"
RESULT_ENTRY = {"provider": "subscriptions_result", "filters": {}}

# The SHA-256 of the contract's samples, which the copies must match byte for byte.
SAMPLE_SHA256 = {
    "subscriptions_result.json": "6b9e6a0e9d70a604499896ba77a8867dcf53b57fba6084ab16aa8a093125ac38",
    "subscriptions_result_entry.json": "f437e5eaadded7eeb6712e83ee9e9f9ba51c76a6fddb51c3364d791bd79f34e4",
}


async def sent_subscriptions(stream, count: int) -> list[dict[str, Any]]:
    """The subscriptions frames that the gateway's end of *stream* has read,
    once there are *count* of them. A frame that Nerve has sent is on its way:
    the gateway's end reads it a moment later."""
    await eventually(lambda: len(stream.sent("subscriptions")) >= count)
    return stream.sent("subscriptions")


def fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def result(*sources: dict[str, Any], version: str = "1") -> dict[str, Any]:
    return {"version": version, "sources": list(sources)}


def rejection(body: dict[str, Any]) -> str:
    """The rejection reason of a ``subscriptions_result`` frame with *body*, or ``""``."""
    frame = {"version": "1", "kind": "subscriptions_result", "correlation_id": "o-1",
             "payload": {"subscriptions_result": body}}
    try:
        decode_envelope(json.dumps(frame))
    except Rejected as error:
        return error.reason
    return ""


# ---------------------------------------------------------------------- #
#  The contract                                                           #
# ---------------------------------------------------------------------- #


class TestContract:
    @pytest.mark.parametrize("name", sorted(SAMPLE_SHA256))
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self, name):
        assert hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() == SAMPLE_SHA256[name]

    def test_the_answer_decodes_to_its_three_entries(self):
        envelope = decode_envelope((FIXTURES / "subscriptions_result.json").read_text(encoding="utf-8"))

        assert (envelope.kind, envelope.correlation_id, envelope.request_id) == ("subscriptions_result", "n-28", "")
        answer = envelope.body
        assert [(s.provider, s.status, s.reason, s.detail) for s in answer.sources] == [
            ("example", "subscribed", "", ""),
            ("example_tasks", "refused", "settings", "settings.events[1]: an event name of the source"),
            ("example_notes", "unserved", "", ""),
        ]

    def test_the_entry_sample_is_the_frame_that_nerve_sends(self):
        config = NerveConfig.from_dict({"sync": {"hosted_sources": {
            "example": {"enabled": True, "schemas": ["example.note/1"]},
        }}})
        # The sample is older than the non_member_messages entry, which every frame has.
        body = subscriptions_for(config, ["example"]).asking_for_result()
        body.validate()
        envelope = Envelope(
            version="1", kind="subscriptions", request_id="n-28", payload=Payload(subscriptions=body),
        )

        assert encode_record(envelope) == fixture("subscriptions_result_entry.json")
        assert SUBSCRIPTIONS_RESULT_PROVIDER in RECORDLESS_PROVIDERS

    @pytest.mark.parametrize("body, reason", [
        (result({"provider": "example", "status": "subscribed"}), ""),
        (result(), ""),
        (result({"provider": "example", "status": "subscribed"}, version="2"), "version_unsupported"),
        (result(*({"provider": f"example{n}", "status": "subscribed"} for n in range(17))), "limit_exceeded"),
        (result({"provider": "example", "status": "subscribed"},
                {"provider": "example", "status": "refused"}), "malformed_frame"),
        (result({"provider": "example", "status": "Subscribed"}), "malformed_frame"),
        (result({"provider": "example", "status": ""}), "malformed_frame"),
        (result({"provider": "example", "status": "s" * 33}), "malformed_frame"),
        (result({"provider": "example", "status": "paused_for_now"}), ""),
        (result({"provider": "example", "status": "refused", "reason": "Not-a-token"}), "malformed_frame"),
        (result({"provider": "Example", "status": "subscribed"}), "malformed_frame"),
        (result({"provider": "example", "status": "refused",
                 "detail": "d" * MAX_SUBSCRIPTION_DETAIL_BYTES}), ""),
        (result({"provider": "example", "status": "refused",
                 "detail": "d" * (MAX_SUBSCRIPTION_DETAIL_BYTES + 1)}), "limit_exceeded"),
        (result({"provider": "example", "status": "refused", "detail": "line\none"}), "malformed_frame"),
    ])
    def test_the_answer_is_checked(self, body, reason):
        assert rejection(body) == reason

    @pytest.mark.parametrize("member", [
        {"schemas": ["example.note/1"]},
        {"filters": {"allow_repos": ["acme/widgets"]}},
        {"repos": [{"name": "acme/widgets", "types": ["issue"]}]},
        {"pr_watch": True},
        {"settings": {}},
    ])
    @pytest.mark.parametrize("bare", [RESULT_ENTRY, NON_MEMBER_ENTRY], ids=["result", "non_members"])
    def test_the_entry_with_another_member_is_refused(self, bare, member):
        entry = decode_record(SourceSubscription, {**bare, **member})

        with pytest.raises(Rejected) as error:
            Subscriptions(version="1", sources=(entry,)).validate()

        assert error.value.reason == "malformed_frame"


# ---------------------------------------------------------------------- #
#  The frame                                                              #
# ---------------------------------------------------------------------- #


class TestFrame:
    """Which subscriptions get the entry. The stream adds it to the frame
    that goes out anyway, and only where the frame still fits with it
    (``TestFrameLimit`` in ``test_hosted_linear_source.py``)."""

    def test_a_generic_source_puts_the_entry_last(self):
        config = NerveConfig.from_dict({"sync": {
            "linear": {"enabled": True},
            "hosted_sources": {"example": EXAMPLE},
        }})
        body = published_subscriptions(config, ["linear", "example"], ())
        assert [source.provider for source in body.sources] == ["linear", "example", "non_member_messages"]

        asking = body.asking_for_result()

        assert [source.provider for source in asking.sources] == [
            "linear", "example", "non_member_messages", "subscriptions_result",
        ]
        assert encode_record(asking.sources[-1]) == RESULT_ENTRY
        assert asking.asking_for_result() is asking

    def test_settings_without_a_generic_source_get_no_entry(self):
        config = NerveConfig.from_dict({"sync": {"github": {"mode": "hosted"}}})

        body = published_subscriptions(config, ["github", "github_repos"], ())

        assert body.sources and body.asking_for_result() is body

    def test_subscriptions_with_16_sources_get_no_entry(self):
        full = Subscriptions(version="1", sources=tuple(
            SourceSubscription(provider=f"example{n}", schemas=(f"example{n}.note/1",)) for n in range(16)
        ))
        assert full.asking_for_result() is full

        fifteen = dataclasses.replace(full, sources=full.sources[:15])
        asking = fifteen.asking_for_result()
        assert len(asking.sources) == 16 and asking.sources[-1].provider == SUBSCRIPTIONS_RESULT_PROVIDER
        asking.validate()


# ---------------------------------------------------------------------- #
#  The stream and the runtime                                             #
# ---------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestStream:
    async def test_the_answer_to_the_newest_frame_reaches_the_runtime(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            stream = await harness.stream()
            await harness.subscriptions()
            [frame] = stream.sent("subscriptions")
            assert frame["payload"]["subscriptions"]["sources"][-1] == RESULT_ENTRY

            await stream.respond(frame["request_id"], "subscriptions_result", result(
                {"provider": "example", "status": "subscribed"},
            ))

            await eventually(lambda: harness.runtime.subscription_report())
            [(provider, entry)] = harness.runtime.subscription_report().items()
            assert provider == "example"
            assert (entry["status"], entry["reason"], entry["detail"]) == ("subscribed", "", "")
            assert entry["reported_at"].endswith("Z")
        finally:
            await stop(harness)

    async def test_an_answer_for_the_entry_for_non_members_changes_nothing(self, tmp_path, db, monkeypatch, caplog):
        """A gateway that does not know the entry can answer it as a provider that it does not serve."""
        caplog.set_level(logging.INFO, logger="nerve.channels.hosted.runtime")
        harness = await start(tmp_path, db, monkeypatch)
        try:
            stream = await harness.stream()
            await harness.subscriptions()
            [frame] = stream.sent("subscriptions")

            await stream.respond(frame["request_id"], "subscriptions_result", result(
                {"provider": "non_member_messages", "status": "refused"},
                {"provider": "example", "status": "subscribed"},
            ))

            await eventually(lambda: harness.runtime.subscription_report())
            assert list(harness.runtime.subscription_report()) == ["example"]
            assert "non_member_messages" not in caplog.text
            assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
            assert stream.close_code is None
        finally:
            await stop(harness)

    async def test_the_answer_to_an_older_frame_is_discarded(self, tmp_path, db, monkeypatch, caplog):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            stream = await harness.stream()
            await harness.subscriptions()
            assert await harness.runtime.republish_subscriptions() == "published on 1 stream(s)"
            older, newer = await sent_subscriptions(stream, 2)

            with caplog.at_level(logging.INFO, logger="nerve.channels.hosted.runtime"):
                await stream.respond(older["request_id"], "subscriptions_result", result(
                    {"provider": "example", "status": "refused", "reason": "schemas"},
                ))
                await stream.respond(newer["request_id"], "subscriptions_result", result(
                    {"provider": "example", "status": "subscribed"},
                ))
                await eventually(lambda: harness.runtime.subscription_report())

            assert harness.runtime.subscription_report()["example"]["status"] == "subscribed"
            # The stream reads its frames in order, so the older answer was
            # read first: had the runtime taken it, it would have logged it.
            assert not [r for r in caplog.records if "refused the subscription" in r.getMessage()]
            assert stream.close_code is None
        finally:
            await stop(harness)

    async def test_a_newest_frame_that_does_not_ask_clears_the_answer(self, tmp_path, db, monkeypatch):
        """No answer comes for a frame without the entry, and the answer to
        an older frame says nothing about it."""
        harness = await start(tmp_path, db, monkeypatch)
        try:
            stream = await harness.stream()
            await harness.subscriptions()
            [frame] = stream.sent("subscriptions")
            await stream.respond(frame["request_id"], "subscriptions_result", result(
                {"provider": "example", "status": "refused", "reason": "settings"},
            ))
            await eventually(lambda: harness.runtime.subscription_report())

            # The next frame has no room for the entry.
            monkeypatch.setattr(Subscriptions, "asking_for_result", lambda self: self)
            assert await harness.runtime.republish_subscriptions() == "published on 1 stream(s)"

            _, newest = await sent_subscriptions(stream, 2)
            assert RESULT_ENTRY not in newest["payload"]["subscriptions"]["sources"]
            assert harness.runtime.subscription_report() == {}
        finally:
            await stop(harness)

    async def test_an_answer_that_names_no_subscriptions_frame_closes_the_stream(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            stream = await harness.stream()
            await harness.subscriptions()

            await stream.respond("o-999", "subscriptions_result", result(
                {"provider": "example", "status": "subscribed"},
            ))

            await eventually(lambda: stream.closed.is_set())
            assert (stream.close_code, stream.close_reason) == (1002, "malformed_frame")
            assert harness.runtime.subscription_report() == {}
        finally:
            await stop(harness)


def answer(*sources: dict[str, Any]) -> SubscriptionsResult:
    return decode_record(SubscriptionsResult, result(*sources))


@pytest.mark.asyncio
class TestRuntime:
    async def test_the_newest_answer_replaces_the_previous_one(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            runtime = harness.runtime
            assert runtime.subscription_report() == {}

            runtime._subscriptions_result(None, answer({"provider": "example", "status": "unserved"}))
            runtime._subscriptions_result(None, answer({"provider": "example", "status": "subscribed"}))

            assert runtime.subscription_report()["example"]["status"] == "subscribed"
            runtime._subscriptions_result(None, answer())
            assert runtime.subscription_report() == {}
        finally:
            await stop(harness)

    async def test_the_report_holds_only_the_providers_subscribed_now(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            harness.runtime._subscriptions_result(None, answer(
                {"provider": "example", "status": "subscribed"},
                {"provider": "example_tasks", "status": "unserved"},
            ))
            assert set(harness.runtime.subscription_report()) == {"example"}

            harness.config.sync.hosted_sources = {
                "example": HostedSourceConfig.from_dict("example", {**EXAMPLE, "enabled": False}),
            }
            assert harness.runtime.subscription_report() == {}
        finally:
            await stop(harness)

    async def test_the_report_does_not_build_the_frame(self, tmp_path, db, monkeypatch):
        """The health route reads the report at every poll of a page, and
        building the frame warns again about each GitHub filter list that the
        gateway cannot take."""
        harness = await start(tmp_path, db, monkeypatch)
        try:
            harness.runtime._subscriptions_result(None, answer({"provider": "example", "status": "subscribed"}))
            monkeypatch.setattr(
                "nerve.channels.hosted.runtime.subscriptions_for",
                lambda config, providers: pytest.fail("the report built the frame"),
            )

            assert set(harness.runtime.subscription_report()) == {"example"}
        finally:
            await stop(harness)

    async def test_a_changed_status_is_logged_once(self, tmp_path, db, monkeypatch, caplog):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            refused = answer({"provider": "example", "status": "refused", "reason": "settings",
                              "detail": "settings.projects: a list of project keys"})
            with caplog.at_level(logging.INFO, logger="nerve.channels.hosted.runtime"):
                harness.runtime._subscriptions_result(None, refused)
                harness.runtime._subscriptions_result(None, refused)
                harness.runtime._subscriptions_result(None, answer({"provider": "example", "status": "subscribed"}))

            messages = [
                (r.levelno, r.getMessage()) for r in caplog.records if "Hosted source example" in r.getMessage()
            ]
            assert messages == [
                (logging.WARNING, "Hosted source example: the channel gateway refused the subscription "
                                  "(settings): settings.projects: a list of project keys; no records arrive"),
                (logging.INFO, "Hosted source example: the channel gateway reports the subscription as subscribed"),
            ]
        finally:
            await stop(harness)


# ---------------------------------------------------------------------- #
#  Where the agent sees it                                                #
# ---------------------------------------------------------------------- #


HOSTED_OK = (
    "[OK] Hosted source example: records come from the channel gateway; 1 schema (example.note/1); "
    "settings sent; 1 rule"
)
LINEAR_OK = "[OK] Linear records come from the channel gateway (the agent's Linear connector): "


def doctor(monkeypatch, config: NerveConfig, report: dict[str, dict] | None) -> str:
    monkeypatch.setattr(cli, "_subscription_report", lambda config, check_api: report)
    return doctor_report(config)


def entry(status: str, reason: str = "", detail: str = "") -> dict[str, str]:
    return {"status": status, "reason": reason, "detail": detail, "reported_at": "2026-12-01T10:00:00Z"}


class TestDoctor:
    @pytest.fixture
    def hosted(self, tmp_path):
        return hosted_doctor_config(tmp_path, example=EXAMPLE)

    @pytest.fixture
    def linear(self, tmp_path):
        return linear_doctor_config(tmp_path)

    def test_subscribed(self, monkeypatch, hosted):
        report = doctor(monkeypatch, hosted, {"example": entry("subscribed")})

        assert f"{HOSTED_OK}; the channel gateway took the subscription\n" in report

    @pytest.mark.parametrize("reason, detail, why", [
        ("settings", "settings.projects: a list of project keys",
         "its settings are not valid: settings.projects: a list of project keys"),
        ("schemas", "", "it produces none of the record schemas that the entry names"),
        ("quota", "", "quota"),
        ("", "", "no reason given"),
    ])
    def test_refused(self, monkeypatch, hosted, reason, detail, why):
        report = doctor(monkeypatch, hosted, {"example": entry("refused", reason, detail)})

        assert (
            "[ERR] Hosted source example: the channel gateway refused the subscription, so no records "
            f"arrive: {why}. Correct sync.hosted_sources.example and run 'nerve reload'"
        ) in report
        assert "[OK] Hosted source example" not in report

    def test_unserved(self, monkeypatch, hosted):
        report = doctor(monkeypatch, hosted, {"example": entry("unserved")})

        assert (
            "[WARN] Hosted source example: the channel gateway serves no source of this name, so no "
            "records arrive. Check the name of the entry"
        ) in report
        assert "[OK] Hosted source example" not in report

    def test_another_status(self, monkeypatch, hosted):
        report = doctor(monkeypatch, hosted, {"example": entry("paused", detail="the provider is paused")})

        assert (
            "[WARN] Hosted source example: the channel gateway reports the status paused, so records "
            "may not arrive: the provider is paused"
        ) in report
        assert "[OK] Hosted source example" not in report

    def test_no_report(self, monkeypatch, hosted):
        report = doctor(monkeypatch, hosted, {})

        assert f"{HOSTED_OK}; the channel gateway has not reported on the subscription\n" in report

    def test_not_known(self, monkeypatch, hosted):
        report = doctor(monkeypatch, hosted, None)

        assert f"{HOSTED_OK}\n" in report

    def test_linear_subscribed(self, monkeypatch, linear):
        report = doctor(monkeypatch, linear, {"linear": entry("subscribed")})

        [line] = [line for line in report.splitlines() if line.startswith(LINEAR_OK)]
        assert line.endswith("; 0 rules; the channel gateway took the subscription")

    def test_linear_refused(self, monkeypatch, linear):
        report = doctor(monkeypatch, linear, {"linear": entry("refused", "settings")})

        assert (
            "[ERR] Linear: the channel gateway refused the subscription, so no records arrive: its "
            "settings are not valid. Correct sync.linear and run 'nerve reload'"
        ) in report
        assert LINEAR_OK not in report

    def test_linear_unserved(self, monkeypatch, linear):
        report = doctor(monkeypatch, linear, {"linear": entry("unserved")})

        assert (
            "[--] Linear: the channel gateway does not serve the Linear source here, so no Linear "
            "records arrive\n"
        ) in report
        assert LINEAR_OK not in report and "[WARN] Linear" not in report

    def test_linear_another_status(self, monkeypatch, linear):
        report = doctor(monkeypatch, linear, {"linear": entry("paused")})

        assert "[WARN] Linear: the channel gateway reports the status paused, so records may not arrive" in report

    def test_linear_no_report_and_not_known(self, monkeypatch, linear):
        waiting = doctor(monkeypatch, linear, {})
        unknown = doctor(monkeypatch, linear, None)

        [line] = [line for line in waiting.splitlines() if line.startswith(LINEAR_OK)]
        assert line.endswith("; 0 rules; the channel gateway has not reported on the subscription")
        [line] = [line for line in unknown.splitlines() if line.startswith(LINEAR_OK)]
        assert line.endswith("; 0 rules")


class TestLookup:
    def test_the_runtime_of_this_process_is_read(self, monkeypatch, tmp_path):
        runtime = SimpleNamespace(subscription_report=lambda: {"example": entry("subscribed")})
        monkeypatch.setattr(gateway_server, "_hosted_channels", runtime)

        config = hosted_doctor_config(tmp_path, example=EXAMPLE)
        assert cli._subscription_report(config, False) == {"example": entry("subscribed")}

    def test_the_command_line_asks_the_daemon(self, monkeypatch, tmp_path):
        monkeypatch.setattr(gateway_server, "_hosted_channels", None)
        monkeypatch.setattr(cli, "_get_daemon_status", lambda: (True, 4242))
        monkeypatch.setattr(cli, "_signing_secret", lambda config: "s" * 32)
        response = MagicMock()
        response.json.return_value = {"health": {
            "example": {"state": "closed", "subscription": entry("refused", "schemas")},
            "telegram": {"state": "closed"},
        }}
        get = MagicMock(return_value=response)
        monkeypatch.setattr("httpx.get", get)
        config = hosted_doctor_config(tmp_path, example=EXAMPLE)

        assert cli._subscription_report(config, True) == {"example": entry("refused", "schemas")}
        assert get.call_args.args[0].endswith("/api/sources/health")
        assert get.call_args.kwargs["timeout"] == 3.0
        assert get.call_args.kwargs["headers"]["Authorization"].startswith("Bearer ")
        assert cli._subscription_report(config, False) is None

        get.side_effect = OSError("no daemon")
        assert cli._subscription_report(config, True) is None


@pytest.mark.asyncio
class TestHealthAndTool:
    async def test_the_health_route_gives_the_subscription(self, monkeypatch):
        runners = [
            SimpleNamespace(source=SimpleNamespace(source_name=name), health=SimpleNamespace(
                state="closed", consecutive_failures=0, last_error=None,
                last_error_at=None, last_success_at=None, backoff_until=None,
            ))
            for name in ("example", "telegram")
        ]
        monkeypatch.setattr(gateway_server, "_cron_service", SimpleNamespace(_source_runners=runners))
        monkeypatch.setattr(gateway_server, "_hosted_channels", SimpleNamespace(
            subscription_report=lambda: {"example": entry("unserved")},
        ))

        health = (await get_source_health())["health"]

        assert health["example"]["subscription"] == entry("unserved")
        assert "subscription" not in health["telegram"]

    async def test_the_tool_shows_a_subscription_that_was_not_taken(self, monkeypatch):
        monkeypatch.setattr(gateway_server, "_hosted_channels", SimpleNamespace(subscription_report=lambda: {
            "example": entry("refused", "settings", "settings.projects: a list of project keys"),
            "example_notes": entry("subscribed"),
        }))
        db = SimpleNamespace(
            get_known_source_names=AsyncMock(return_value=[]),
            get_sync_cursor=AsyncMock(return_value=None),
            get_last_source_run=AsyncMock(return_value=None),
        )

        text = (await sync_status_handler(SimpleNamespace(db=db), {"source": "all"})).content[0]["text"]

        assert (
            "- **example**: no cursor yet | never run | channel gateway: refused (settings): "
            "settings.projects: a list of project keys"
        ) in text
        assert "- **example_notes**: no cursor yet | never run\n" in text + "\n"

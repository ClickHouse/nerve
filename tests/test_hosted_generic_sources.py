"""Generic hosted sources configured by ``sync.hosted_sources``.

An entry subscribes the agent to a generic source that the deployment's
channel gateway serves, named by its provider, with nothing of that provider
in the runtime. These tests use the contract's test provider ``example`` and
its schema ``example.note/1`` (see ``fixtures/channel_contract``).
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from zoneinfo import ZoneInfo

import pytest
import yaml

import nerve.config as config_module
from nerve import config_reload
from nerve.agent.sessions import SessionManager
from nerve.agent.tools.handlers.sources import _format_source_batch
from nerve.channels.hosted.contract import MAX_FRAME_BYTES, SourceRule, Subscriptions
from nerve.channels.hosted.contract.model import MAX_SOURCE_SETTINGS_BYTES, MAX_SUBSCRIPTION_SCHEMAS
from nerve.channels.hosted.contract.wire import dumps
from nerve.channels.hosted.runtime import HostedChannelRuntime
from nerve.channels.hosted.sources import (
    hosted_source_subscription,
    hosted_sources,
    subscriptions_for,
    subscriptions_frame_bytes,
)
from nerve.channels.router import ChannelRouter
from nerve.cli import doctor_report
from nerve.config import (
    HOSTED_SOURCE_SCHEMAS_MAX,
    HOSTED_SOURCE_SETTINGS_MAX_BYTES,
    HOSTED_SOURCES_MAX,
    HostedSourceConfig,
    NerveConfig,
    SlackConfig,
    SourceRuleConfig,
    _hosted_source_name_problem,
    validate_config_keys,
)
from nerve.cron.service import CronService
from nerve.gateway import server as gateway_server
from nerve.sources.filters import DataRule
from nerve.sources.registry import build_source_runners
from tests.fake_channel_gateway import FakeChannelGateway, NerveServer
from tests.test_hosted_channel import FAST_READER, FAST_STREAM
from tests.test_hosted_channel import hosted_config as slack_hosted_config
from tests.test_hosted_channel_config import HOSTED
from tests.test_hosted_linear_source import FRAME_LIMIT, Harness, stop
from tests.test_hosted_sources import eventually, hosted_github, write_jobs

FIXTURES = Path(__file__).parent / "fixtures" / "channel_contract"
SCHEMA = "example.note/1"
EXAMPLE = {
    "enabled": True,
    "schemas": [SCHEMA],
    "settings": {"projects": ["alpha"]},
    "rules": [{"path": "/event", "allow": ["created"]}],
}


def entries(**by_provider: Any) -> NerveConfig:
    return NerveConfig.from_dict({"sync": {"hosted_sources": by_provider}})


def example_event(*, record_id: str = "note:1", event: str = "created") -> dict[str, Any]:
    """The contract's example record, delivered by the gateway, with *event* in its data."""
    sample = json.loads((FIXTURES / "example_note.json").read_text(encoding="utf-8"))
    sample.pop("delivery", None)
    sample["event_id"] = f"example:{record_id}:{event}"
    sample["record"]["id"] = record_id
    sample["record"]["data"]["event"] = event
    return sample


# ---------------------------------------------------------------------- #
#  Settings                                                               #
# ---------------------------------------------------------------------- #


class TestSettings:
    def test_the_example_is_read(self):
        entry = entries(example={**EXAMPLE, "schedule": "*/5 * * * *", "batch_size": "20", "condense": "true"})

        example = entry.sync.hosted_sources["example"]
        assert example == HostedSourceConfig(
            enabled=True, schemas=[SCHEMA], settings={"projects": ["alpha"]},
            rules=[SourceRuleConfig(path="/event", allow=["created"])],
            schedule="*/5 * * * *", condense=True, batch_size=20,
        )

    def test_the_defaults(self):
        assert NerveConfig().sync.hosted_sources == {} == NerveConfig.from_dict({}).sync.hosted_sources
        entry = HostedSourceConfig.from_dict("example", {})
        assert (entry.enabled, entry.schemas, entry.settings, entry.rules) == (False, [], None, [])
        assert (entry.schedule, entry.condense, entry.batch_size) == ("*/15 * * * *", False, 50)

    def test_the_bounds_are_the_contracts(self):
        assert HOSTED_SOURCE_SETTINGS_MAX_BYTES == MAX_SOURCE_SETTINGS_BYTES
        assert HOSTED_SOURCE_SCHEMAS_MAX == MAX_SUBSCRIPTION_SCHEMAS

    @pytest.mark.parametrize("name, reason", [
        ("github", "is a closed provider of the channel contract"),
        ("github_repos", "is a closed provider"),
        ("email", "is a closed provider"),
        ("github_thread_items", "is a closed provider"),
        ("platform", "is a closed provider"),
        ("linear", "has its own block: use sync.linear"),
        ("slack", "is a hosted chat provider"),
        ("telegram", "one of Nerve's own sources"),
        ("gmail", "one of Nerve's own sources"),
        ("imap", "one of Nerve's own sources"),
        ("github_events", "one of Nerve's own sources"),
        ("Example", "is not a provider name"),
        ("slack:observed", "is not a provider name"),
    ])
    def test_a_name_that_cannot_be_a_generic_source_refuses_to_load(self, name, reason):
        for enabled in (True, False):
            with pytest.raises(ValueError, match=reason):
                entries(**{name: {"enabled": enabled, "schemas": [f"{name}.note/1"]}})

    def test_every_source_that_the_registry_builds_is_a_refused_name(self, db):
        """A source added to the registry later must join the refused names, or
        an entry could take its name and share its messages and cursors."""
        config = NerveConfig.from_dict({
            "telegram": {"source": {"enabled": True, "allow_chats": ["123"]}},
            "slack": {"source": {"enabled": True, "allow_channels": ["C0123456789"]}},
            "sync": {
                "telegram": {"enabled": True, "api_id": 1, "api_hash": "hash"},
                "gmail": {"enabled": True, "accounts": ["alice@example.test"]},
                "imap": {
                    "enabled": True, "passwords": {"alice": "secret"},
                    "accounts": [{"host": "mail.example.test", "username": "alice", "label": "work"}],
                },
                "github": {"enabled": True},
                "github_events": {"enabled": True},
                "github_repos": {"enabled": True, "repos": ["acme/widgets"]},
                "linear": {"enabled": True},
                "codex": {"enabled": True},
                "hosted_sources": {"example": EXAMPLE},
            },
        })
        switchable = {
            f.name for f in dataclasses.fields(config.sync)
            if hasattr(getattr(config.sync, f.name), "enabled")
        }
        assert all(getattr(config.sync, name).enabled for name in switchable), "switch every source on"

        names = {runner.source.source_name.split(":")[0] for runner in build_source_runners(config, db)}

        assert {"telegram", "gmail", "imap", "github", "github_events", "github_repos", "linear", "slack"} <= names
        assert [name for name in sorted(names - {"example"}) if _hosted_source_name_problem(name) is None] == []

    def test_at_most_eight_entries(self):
        many = {f"example{n}": {} for n in range(HOSTED_SOURCES_MAX + 1)}

        assert len(entries(**dict(list(many.items())[:HOSTED_SOURCES_MAX])).sync.hosted_sources) == 8
        with pytest.raises(ValueError, match="at most 8 entries"):
            entries(**many)

    def test_the_block_and_an_entry_are_mappings(self):
        with pytest.raises(ValueError, match="sync.hosted_sources must map provider names"):
            NerveConfig.from_dict({"sync": {"hosted_sources": ["example"]}})
        with pytest.raises(ValueError, match="sync.hosted_sources.example must be a mapping"):
            entries(example="on")

    @pytest.mark.parametrize("change, message", [
        ({"schemas": []}, r"schemas must name at least one schema"),
        ({"schemas": None}, r"schemas must name at least one schema"),
        ({"schemas": ["other.note/1"]}, r"schemas must each be a record schema of example.*'other.note/1'"),
        ({"schemas": ["example.note/0"]}, r"schemas must each be"),
        ({"schemas": ["example.Note/1"]}, r"schemas must each be"),
        ({"schemas": [SCHEMA, SCHEMA]}, r"schemas name a schema twice"),
        ({"schemas": [f"example.n{n}/1" for n in range(17)]}, r"at most 16 schemas"),
        ({"settings": ["alpha"]}, r"settings must be a mapping"),
        ({"settings": {"score": float("nan")}}, r"settings must be a JSON object .*binary64"),
        ({"settings": {1: "one"}}, r"settings must be a JSON object .*member name that is not a string"),
        ({"settings": {"day": datetime(2026, 1, 2)}}, r"settings must be a JSON object .*not a JSON value"),
        ({"settings": {"a": "x" * HOSTED_SOURCE_SETTINGS_MAX_BYTES}}, r"byte limit"),
        ({"settings": {"a": {"b": {"c": {"d": {"e": {"f": {"g": {"h": {}}}}}}}}}}, r"depth limit"),
        ({"rules": [{"path": "event", "allow": ["x"]}]}, r"sync.hosted_sources.example.rules\[0\].path"),
        ({"rules": [{"path": "/event"}]}, r"sync.hosted_sources.example.rules\[0\] needs exactly one"),
    ])
    def test_an_entry_that_is_on_refuses_what_the_gateway_would_refuse(self, change, message):
        with pytest.raises(ValueError, match=message):
            entries(example={**EXAMPLE, **change})

    def test_an_entry_that_is_off_only_warns(self, caplog):
        with caplog.at_level(logging.WARNING, logger="nerve.config"):
            entry = entries(example={
                "enabled": False, "schemas": ["other.note/1"], "settings": ["x"],
                "rules": [{"path": "event", "allow": ["x"]}],
            }).sync.hosted_sources["example"]

        assert (entry.enabled, entry.schemas, entry.settings, entry.rules) == (False, ["other.note/1"], None, [])
        [record] = [r for r in caplog.records if "sync.hosted_sources.example is off" in r.getMessage()]
        assert "schemas must each be" in record.getMessage()
        assert "settings must be a mapping" in record.getMessage()
        assert "rules[0].path" in record.getMessage()

    def test_settings_become_a_plain_json_object(self):
        entry = entries(example={**EXAMPLE, "settings": {"ids": (1, 2), "nested": {"on": True, "none": None}}})

        assert entry.sync.hosted_sources["example"].settings == {"ids": [1, 2], "nested": {"on": True, "none": None}}

    def test_the_keys_are_known_and_a_typo_in_an_entry_is_named(self):
        known = {"sync": {"hosted_sources": {"example": {
            **EXAMPLE, "schedule": "*/5 * * * *", "condense": False, "batch_size": 10,
        }}}}

        assert validate_config_keys(known) == []
        assert validate_config_keys({"sync": {"hosted_sources": {"example": {"schemaz": []}}}}) == [
            "unknown key 'sync.hosted_sources.example.schemaz' — it is ignored (typo or removed option?)",
        ]

    def test_turning_an_entry_on_is_documented_as_a_restart(self):
        assert config_reload.restart_required(NerveConfig.from_dict({}), entries(example=EXAMPLE)) == []
        text = (Path(__file__).parent.parent / "docs" / "config.md").read_text(encoding="utf-8")
        assert "Turning `sync.hosted_sources.<provider>.enabled` **on**" in text


def test_the_commented_example_of_config_example_yaml_loads():
    text = (Path(__file__).parent.parent / "config.example.yaml").read_text(encoding="utf-8")
    block = text.split("  # hosted_sources:\n", 1)[1].split("\n\n", 1)[0]
    section = yaml.safe_load("hosted_sources:\n" + "\n".join(line.replace("  #", "", 1) for line in block.splitlines()))

    entry = NerveConfig.from_dict({"sync": section}).sync.hosted_sources["example"]

    assert entry.schemas == [SCHEMA] and entry.rules


# ---------------------------------------------------------------------- #
#  The subscriptions frame                                                #
# ---------------------------------------------------------------------- #


class TestSubscription:
    def test_an_entry_is_a_hosted_source_while_it_is_on(self):
        assert hosted_sources(entries(example=EXAMPLE)) == ["example"]
        assert hosted_sources(entries(example={**EXAMPLE, "enabled": False})) == []

    def test_an_entry_sends_the_contracts_generic_subscription(self):
        """The shape of the generic sample frame: settings, schemas in the order
        given, and rules; empty filters."""
        sample = json.loads((FIXTURES / "subscriptions_generic.json").read_text(encoding="utf-8"))
        [expected] = [s for s in sample["payload"]["subscriptions"]["sources"] if s["provider"] == "example"]
        config = entries(example={
            "enabled": True, "schemas": [SCHEMA], "settings": expected["settings"], "rules": expected["rules"],
        })

        body = subscriptions_for(config, hosted_sources(config))

        body.validate()
        assert json.loads(dumps(body)) == {"version": "1", "sources": [expected]}

    def test_absent_settings_send_no_settings_member(self):
        source = hosted_source_subscription("example", entries(example={
            "enabled": True, "schemas": ["example.note/2", SCHEMA],
        }).sync.hosted_sources["example"])

        assert json.loads(dumps(source)) == {
            "provider": "example", "filters": {}, "schemas": ["example.note/2", SCHEMA],
        }
        assert source.rules == ()

    def test_without_entries_the_frame_is_unchanged(self):
        config = NerveConfig.from_dict({"sync": {"linear": {"enabled": True}}})
        config.sync.github = hosted_github()
        with_off_entry = dataclasses.replace(config, sync=dataclasses.replace(
            config.sync, hosted_sources={"example": HostedSourceConfig(schemas=[SCHEMA])},
        ))

        assert dumps(subscriptions_for(with_off_entry, hosted_sources(with_off_entry))) == dumps(
            subscriptions_for(config, hosted_sources(config))
        )

    def test_the_order_is_github_then_linear_then_the_entries_by_name(self):
        config = NerveConfig.from_dict({"sync": {
            "linear": {"enabled": True},
            "hosted_sources": {
                "zeta": {"enabled": True, "schemas": ["zeta.note/1"]},
                "example": EXAMPLE,
                "beta": {"enabled": True, "schemas": ["beta.item/3"]},
            },
        }})
        config.sync.github = hosted_github()

        body = subscriptions_for(config, hosted_sources(config))

        assert hosted_sources(config) == ["github", "github_repos", "linear", "beta", "example", "zeta"]
        assert [s.provider for s in body.sources] == [
            "github", "github_thread_items", "linear", "beta", "example", "zeta",
        ]
        body.validate()

    def test_an_entry_switched_on_after_startup_waits_for_a_restart(self):
        config = entries(example=EXAMPLE)

        assert subscriptions_for(config, []).sources == ()


# ---------------------------------------------------------------------- #
#  The runner and the guardrail                                           #
# ---------------------------------------------------------------------- #


class TestRunner:
    def test_an_entry_gets_a_hosted_runner_with_its_rules_and_schedule(self, db):
        config = entries(example={**EXAMPLE, "schedule": "*/5 * * * *", "batch_size": 20, "condense": True})

        [runner] = [r for r in build_source_runners(config, db) if r.job_id == "source:example"]

        assert runner.source.source_name == "example" and runner.source.push_fed
        assert runner.schedule == "*/5 * * * *"
        assert (runner.batch_size, runner.condense) == (20, True)
        assert runner.inbox_filter.rules == [DataRule("/event", allow=("created",))]

    def test_an_entry_that_is_off_gets_no_runner(self, db):
        config = entries(example={**EXAMPLE, "enabled": False})

        assert not [r for r in build_source_runners(config, db) if r.job_id == "source:example"]


async def start(tmp_path, db, monkeypatch, **entry: Any) -> Harness:
    config = slack_hosted_config(tmp_path)
    config.slack = SlackConfig()
    config.sync.hosted_sources = {"example": HostedSourceConfig.from_dict("example", {**EXAMPLE, **entry})}
    monkeypatch.setattr(config_module, "_config", config)
    engine = MagicMock()
    engine.db = db
    engine.sessions = SessionManager(db)
    router = ChannelRouter(engine)
    engine.router = router
    gateway = FakeChannelGateway(jwks_file=config.channels.hosted.gateway_jwks_file)
    runtime = HostedChannelRuntime(
        config, router, lambda: config, stream_timing=FAST_STREAM, reader_settings=FAST_READER, db=db,
    )
    await runtime.start()
    monkeypatch.setattr(gateway_server, "_hosted_channels", runtime)
    server = NerveServer(gateway_server.create_app())
    await server.__aenter__()
    return Harness(config, db, gateway, runtime, server)


def example_runner(harness: Harness):
    [runner] = [r for r in build_source_runners(harness.config, harness.db) if r.job_id == "source:example"]
    return runner


async def reload_to(
    monkeypatch, tmp_path, new: NerveConfig, runtime, *, old: NerveConfig | None = None,
) -> dict[str, Any]:
    """Run a whole reload to *new*, with *runtime* as the hosted runtime of
    this process. *old* is the config that the process holds, the current one
    by default."""
    if old is not None:
        monkeypatch.setattr(config_module, "_config", old)
    monkeypatch.setattr(config_module, "load_config", lambda config_dir=None: new)
    engine = SimpleNamespace(
        get_channel_runtime={"hosted": runtime}.get if runtime is not None else {}.get,
        reload_mcp_config=AsyncMock(return_value=[]),
    )
    return await config_reload.reload_all(engine, None, tmp_path)


@pytest.mark.asyncio
class TestStreams:
    async def test_a_record_is_stored_with_its_schema_and_data_and_shown_to_the_agent(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            stream = await harness.stream()
            [subscriptions] = await harness.subscriptions()
            assert set(harness.runtime.sources) == {"example"}
            assert subscriptions["sources"][0]["provider"] == "example"
            kept = harness.gateway.store(example_event())
            dropped = harness.gateway.store(example_event(record_id="note:2", event="deleted"))

            await stream.nudge("observe")

            assert await harness.acknowledged(kept, dropped) == {kept: "accepted", dropped: "accepted"}
            result = await example_runner(harness).run()
            assert (result.records_ingested, result.records_dropped) == (1, 1)
            stored = await db.get_source_message("example", "note:1")
            assert stored["metadata"]["schema"] == SCHEMA
            assert stored["metadata"]["data"] == example_event()["record"]["data"]
            assert await db.get_source_message("example", "note:2") is None
            text = _format_source_batch(await db.read_source_messages_by_rowid("example", 0, limit=10), "example")
            assert f"**Schema:** {SCHEMA}\n" in text
            data_line = next(line for line in text.splitlines() if line.startswith("**Data:** "))
            assert json.loads(data_line.removeprefix("**Data:** ")) == example_event()["record"]["data"]
        finally:
            await stop(harness)

    async def test_a_delivery_runs_the_job_gated_on_the_provider(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        cron_dir = tmp_path / "cron"
        harness.config.cron.jobs_file = cron_dir / "jobs.yaml"
        harness.config.cron.system_file = cron_dir / "system.yaml"
        harness.config.cron.gate_plugins_dir = cron_dir / "gates"
        harness.config.cron.delivery_debounce_seconds = 1
        never = "0 0 1 1 *"
        soon = datetime.now(ZoneInfo(harness.config.timezone)) + timedelta(minutes=10)
        write_jobs(harness.config.cron.jobs_file, [
            {"id": "note-triage", "schedule": f"{soon.minute} * * * *", "prompt": "Look at the notes",
             "run_if": [{"type": "messages", "sources": ["example"]}]},
            {"id": "mail-triage", "schedule": never, "prompt": "Look at the mail",
             "run_if": [{"type": "messages", "sources": ["gmail"]}]},
        ])
        turns: list[str] = []

        async def run_cron(**kwargs: Any):
            turns.append(kwargs["job_id"])
            return SimpleNamespace(text="done", outcome=SimpleNamespace(ok=True, describe=lambda: ""))

        engine = MagicMock()
        engine.run_cron = run_cron
        cron = CronService(harness.config, engine, db)
        await cron.start()
        harness.runtime.set_delivery_listener(cron.on_source_delivered)
        try:
            await db.get_consumer_cursor("inbox", "example")
            stream = await harness.stream()
            inbox_id = harness.gateway.store(example_event())

            await stream.nudge("observe")

            await harness.acknowledged(inbox_id)
            await eventually(lambda: turns == ["note-triage"])
            assert await db.get_source_message("example", "note:1") is not None
            await asyncio.sleep(1.5)
            assert turns == ["note-triage"]
        finally:
            await cron.stop()
            await stop(harness)

    async def test_switching_an_entry_off_follows_a_reload(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            await harness.stream()
            await harness.subscriptions()

            harness.config.sync.hosted_sources = {
                "example": dataclasses.replace(harness.config.sync.hosted_sources["example"], enabled=False),
            }
            await harness.runtime.republish_subscriptions()

            assert (await harness.subscriptions(2))[-1] == {"version": "1"}
        finally:
            await stop(harness)

    async def test_a_reload_that_switches_a_source_on_says_that_it_needs_a_restart(self, tmp_path, db, monkeypatch):
        """The consumer of a provider's records is built at startup: a source
        that a reload switches on or adds has none, and the reload says so."""
        harness = await start(tmp_path, db, monkeypatch)
        try:
            reloaded = copy.deepcopy(harness.config)
            reloaded.sync.linear.enabled = True
            reloaded.sync.hosted_sources["beta"] = HostedSourceConfig.from_dict(
                "beta", {"enabled": True, "schemas": ["beta.note/1"]},
            )
            reloaded.sync.hosted_sources["zeta"] = HostedSourceConfig.from_dict("zeta", {"schemas": ["zeta.note/1"]})
            summary = await reload_to(monkeypatch, tmp_path, reloaded, harness.runtime)

            assert summary["restart_required"] == (
                "sync.linear.enabled: the linear source starts at the next restart; "
                "sync.hosted_sources.beta.enabled: the beta source starts at the next restart"
            )
            assert config_reload.reload_failures(summary) == {}
        finally:
            await stop(harness)

    async def test_a_reload_says_nothing_for_a_source_whose_consumer_runs(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            summary = await reload_to(monkeypatch, tmp_path, copy.deepcopy(harness.config), harness.runtime)

            assert "restart_required" not in summary
        finally:
            await stop(harness)

    async def test_a_reload_without_the_hosted_runtime_names_every_source_that_is_on(self, tmp_path, monkeypatch):
        """The hosted settings are usable, and this process built no consumer:
        they became usable, or the first source was switched on, after startup."""
        new = doctor_config(tmp_path, example=EXAMPLE)
        old = copy.deepcopy(new)
        old.sync.hosted_sources = {}

        summary = await reload_to(monkeypatch, tmp_path, new, None, old=old)

        assert summary["restart_required"] == (
            "sync.hosted_sources.example.enabled: the example source starts at the next restart"
        )

    async def test_a_reload_without_usable_hosted_settings_names_no_restart(self, tmp_path, monkeypatch):
        """A restart would not help: nerve doctor names the settings that are missing."""
        new = doctor_config(tmp_path, hosted=False, example=EXAMPLE)
        old = copy.deepcopy(new)
        old.sync.hosted_sources = {}

        summary = await reload_to(monkeypatch, tmp_path, new, None, old=old)

        assert "restart_required" not in summary

    async def test_rules_that_do_not_fit_leave_the_entry_out_and_name_its_setting(
        self, tmp_path, db, monkeypatch, caplog,
    ):
        rules = [{"path": "/event", "deny": [f"{n}-" + "p" * 90 for n in range(64)]}] * 4
        harness = await start(tmp_path, db, monkeypatch, rules=rules)
        try:
            with caplog.at_level(logging.ERROR, logger="nerve.channels.hosted.stream"):
                stream = await harness.gateway.open_stream(harness.server.stream_url, negotiate=False)
                await stream.negotiate(frame_bytes=FRAME_LIMIT)
                await harness.subscriptions()

            assert harness.gateway.subscriptions == [
                {"version": "1", "sources": [{"provider": "subscriptions_result", "filters": {}}]},
            ]
            assert any(
                "sync.hosted_sources.example.rules are shorter" in record.getMessage() for record in caplog.records
            )
            assert not any("sync.example.rules" in record.getMessage() for record in caplog.records)
        finally:
            await stop(harness)


# ---------------------------------------------------------------------- #
#  Doctor                                                                 #
# ---------------------------------------------------------------------- #


def doctor_config(tmp_path: Path, hosted: bool = True, **by_provider: Any) -> NerveConfig:
    gateway = FakeChannelGateway(jwks_file=tmp_path / "gateway-jwks.json")
    return NerveConfig.from_dict({
        "sync": {"hosted_sources": by_provider},
        **({"channels": {"hosted": {**HOSTED, "gateway_jwks_file": str(gateway.jwks_file)}}} if hosted else {}),
    })


class TestDoctor:
    def test_an_entry_that_is_on_is_reported_with_its_counts(self, tmp_path):
        report = doctor_report(doctor_config(tmp_path, example=EXAMPLE, beta={"enabled": False}))

        assert (
            "[OK] Hosted source example: records come from the channel gateway; 1 schema "
            "(example.note/1); settings sent; 1 rule\n"
        ) in report
        assert "[--] Hosted source beta off (sync.hosted_sources.beta.enabled is false)\n" in report
        assert report.index("Hosted source beta") < report.index("Hosted source example")

    def test_an_entry_without_hosted_settings_is_an_error(self, tmp_path):
        report = doctor_report(doctor_config(tmp_path, hosted=False, example=EXAMPLE))

        assert "[ERR] Hosted source example is on but channels.hosted." in report
        assert "[OK] Hosted source example" not in report

    def test_rules_that_do_not_fit_are_an_error_that_names_the_setting(self, tmp_path):
        rules = [{"path": "/event", "deny": ["é" * 128] * 64}] * 16
        config = doctor_config(tmp_path, example={**EXAMPLE, "rules": rules})

        report = doctor_report(config)

        assert subscriptions_frame_bytes(subscriptions_for(config, hosted_sources(config))) > MAX_FRAME_BYTES
        assert "[ERR] Hosted sources: the subscriptions with rules do not fit the subscriptions frame" in report
        assert "The rules, largest first: sync.hosted_sources.example.rules (" in report
        assert "[OK] Hosted source example" not in report

    def test_a_check_with_linear_and_an_entry_names_both_settings(self, tmp_path):
        rules = [{"path": "/event", "deny": ["é" * 128] * 64}] * 16
        config = doctor_config(tmp_path, example={**EXAMPLE, "rules": rules})
        config.sync.linear = dataclasses.replace(
            config.sync.linear, enabled=True, rules=[SourceRuleConfig(path="/actor/kind", deny=["bot"])],
        )

        report = doctor_report(config)

        assert "so Nerve leaves all of them out and the gateway stores no records of linear, example." in report
        [line] = [line for line in report.splitlines() if "The rules, largest first" in line]
        listed = line.split("largest first: ", 1)[1]
        example_bytes = int(listed.split("sync.hosted_sources.example.rules (", 1)[1].split(" bytes")[0])
        linear_bytes = int(listed.split("sync.linear.rules (", 1)[1].split(" bytes")[0])
        assert listed.index("sync.hosted_sources.example.rules") < listed.index("sync.linear.rules")
        assert example_bytes > 200_000 and linear_bytes == len('"rules":[{"path":"/actor/kind","deny":["bot"]}]') + 1
        assert "[OK] Linear records" not in report and "[OK] Hosted source example" not in report


def test_a_subscription_of_an_entry_is_one_the_contract_takes():
    entry = entries(example=EXAMPLE).sync.hosted_sources["example"]

    Subscriptions(version="1", sources=(hosted_source_subscription("example", entry),)).validate()
    assert hosted_source_subscription("example", entry).rules == (SourceRule(path="/event", allow=("created",)),)

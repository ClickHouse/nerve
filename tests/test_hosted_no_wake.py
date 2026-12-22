"""Records of a hosted source that no job waits for need not wake the machine.

While no enabled job on the schedule has a ``messages`` gate that covers a
hosted source, nothing here starts when one of its records arrives. A
``subscriptions`` frame then carries the source's no-wake entry
(``<source>_no_wake``), and the channel gateway keeps the records until the
agent runs. The entries follow the jobs: the runtime sends its subscriptions
again when the scheduler has started, after a reload, and after a job is
switched on or off. ``fixtures/channel_contract`` holds a byte-exact copy of
the contract's sample of a frame with the entry of ``github``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from nerve.channels.hosted.contract import (
    Envelope,
    Payload,
    Rejected,
    SourceSubscription,
    Subscriptions,
    encode_envelope,
)
from nerve.channels.hosted.contract.model import (
    CLOSED_PROVIDERS,
    MAX_PROVIDER_BYTES,
    MAX_SUBSCRIPTION_PATTERN_BYTES,
    SourceRecordPayload,
    generic_provider,
    no_wake_entry,
    no_wake_of,
)
from nerve.channels.hosted.contract.wire import decode_record
from nerve.channels.hosted.runtime import published_subscriptions
from nerve.channels.hosted.sources import subscribed_sources, subscriptions_for, subscriptions_frame_bytes
from nerve.cli import doctor_report
from nerve.config import NerveConfig
from nerve.cron.gates import build_gates, runs_on_delivery
from nerve.cron.service import CronService
from tests.test_hosted_github_thread_items import hosted_config
from tests.test_hosted_linear_source import doctor_config as linear_doctor_config
from tests.test_hosted_linear_source import start as start_with_linear
from tests.test_hosted_sources import Harness, doctor_config, start, stop, write_jobs

FIXTURES = Path(__file__).parent / "fixtures" / "channel_contract"
SAMPLE = "subscriptions_github_no_wake.json"
# The SHA-256 of the contract's sample, which the copy must match byte for byte.
SAMPLE_SHA256 = "871d48bb1a0a51cf8767968d5064da44103603dd23bf8ee933e4def4955af228"

GITHUB = {"provider": "github", "filters": {}, "pr_watch": True}
THREAD_ITEMS = {"provider": "github_thread_items", "filters": {}}
NO_WAKE = {"provider": "github_no_wake", "filters": {}}
# What the entry of github adds to a frame that holds other sources.
ENTRY_BYTES = len("," + json.dumps(NO_WAKE, separators=(",", ":")))
FRAME_LIMIT = 16384

NEVER = "0 0 1 1 *"
BRIEFING = {"id": "daily-briefing", "schedule": NEVER, "prompt": "Brief me"}
MAIL = {
    "id": "mail-triage", "schedule": NEVER, "prompt": "Look at the mail",
    "run_if": [{"type": "messages", "sources": ["gmail"]}],
}
MONITOR = {
    "id": "pr-monitor", "schedule": NEVER, "prompt": "Look at the PRs",
    "run_if": [{"type": "messages", "sources": ["github"]}],
}
ISSUES = {
    "id": "issue-intake", "schedule": NEVER, "prompt": "Look at the issues",
    "run_if": [{"type": "messages", "sources": ["linear"]}],
}
TRIAGE = {"id": "triage", "schedule": NEVER, "prompt": "Process the inbox", "run_if": [{"type": "messages"}]}


def cron_files(config: NerveConfig, tmp_path: Path, jobs: list[dict[str, Any]]) -> None:
    """Point *config* at cron files under *tmp_path* that hold *jobs*."""
    cron_dir = tmp_path / "cron"
    config.cron.jobs_file = cron_dir / "jobs.yaml"
    config.cron.system_file = cron_dir / "system.yaml"
    config.cron.gate_plugins_dir = cron_dir / "gates"
    write_jobs(config.cron.jobs_file, jobs)


async def scheduler(harness: Any, tmp_path: Path, db, jobs: list[dict[str, Any]]) -> CronService:
    """A started cron service of the harness with *jobs*, none of which is due."""
    cron_files(harness.config, tmp_path, jobs)
    cron = CronService(harness.config, MagicMock(), db)
    await cron.start()
    return cron


async def follow(harness: Any, cron: CronService) -> None:
    """Wire the runtime to the cron service as the server does at startup."""
    harness.runtime.follow_delivery_jobs(cron.delivery_starts_job)
    cron.add_schedule_listener(harness.runtime.delivery_jobs_changed)
    await harness.runtime.delivery_jobs_changed()


def providers(frame: dict[str, Any]) -> list[str]:
    return [source["provider"] for source in frame.get("sources", [])]


# ---------------------------------------------------------------------- #
#  The contract sample and the entry                                      #
# ---------------------------------------------------------------------- #


class TestContract:
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self):
        assert hashlib.sha256((FIXTURES / SAMPLE).read_bytes()).hexdigest() == SAMPLE_SHA256

    def test_the_sample_is_the_frame_that_nerve_sends(self):
        sample = json.loads((FIXTURES / SAMPLE).read_text(encoding="utf-8"))
        body = subscriptions_for(hosted_config(), ["github"]).without_wake("github")
        body.validate()
        envelope = Envelope(
            version="1", kind="subscriptions", request_id=sample["request_id"],
            payload=Payload(subscriptions=body),
        )

        assert json.loads(encode_envelope(envelope)) == sample

    @pytest.mark.parametrize("source", ["github", "github_repos", "linear", "example"])
    def test_every_source_has_an_entry_that_is_closed_and_has_no_records(self, source):
        entry = no_wake_entry(source)

        assert entry == f"{source}_no_wake" and no_wake_of(entry) == source
        assert not generic_provider(entry) and entry not in CLOSED_PROVIDERS
        with pytest.raises(Rejected) as error:
            SourceRecordPayload(id="1", record_type="note", summary="A note").validate(entry)
        assert error.value.reason == "kind_unsupported"

    @pytest.mark.parametrize("provider", ["github", "example", "_no_wake", "no_wake", "github_no_wakes"])
    def test_another_provider_is_no_entry(self, provider):
        assert no_wake_of(provider) is None

    @pytest.mark.parametrize("entry", [
        {"provider": "example_no_wake", "filters": {}, "schemas": ["example_no_wake.note/1"]},
        {"provider": "example_no_wake", "filters": {}, "settings": {}},
        {"provider": "github_no_wake", "filters": {"deny_repos": ["acme/widgets"]}},
        {"provider": "github_repos_no_wake", "filters": {}, "repos": [{"name": "acme/widgets", "types": ["issue"]}]},
        {"provider": "github_no_wake", "filters": {}, "pr_watch": True},
        {"provider": "github_no_wake", "filters": {}, "inbox": "all"},
    ])
    def test_an_entry_with_another_member_is_refused(self, entry):
        with pytest.raises(Rejected) as error:
            Subscriptions(version="1", sources=(
                SourceSubscription(provider="github"), decode_record(SourceSubscription, entry),
            )).validate()

        assert error.value.reason == "malformed_frame"

    def test_the_entry_follows_its_source_once(self):
        body = subscriptions_for(hosted_config(), ["github"])

        quiet = body.without_wake("github")

        assert [source.provider for source in quiet.sources] == ["github", "github_thread_items", "github_no_wake"]
        assert quiet.without_wake("github") is quiet

    def test_subscriptions_without_the_source_get_no_entry(self):
        off = subscriptions_for(hosted_config(enabled=False), ["github"])
        other = Subscriptions(version="1", sources=(
            SourceSubscription(provider="example", schemas=("example.note/1",)),
        ))

        assert off.without_wake("github") is off
        assert other.without_wake("github") is other
        # An entry is no source: it gets no entry of its own.
        quiet = other.without_wake("example")
        assert quiet.without_wake("example_no_wake") is quiet

    def test_sixteen_sources_have_no_place_for_an_entry(self):
        full = Subscriptions(version="1", sources=(SourceSubscription(provider="github"),) + tuple(
            SourceSubscription(provider=f"example{n}", schemas=(f"example{n}.note/1",)) for n in range(15)
        ))
        assert full.without_wake("github") is full

        fifteen = dataclasses.replace(full, sources=full.sources[:15])
        quiet = fifteen.without_wake("github")
        assert len(quiet.sources) == 16 and quiet.sources[-1].provider == "github_no_wake"
        quiet.validate()

    def test_a_name_too_long_for_its_entry_gets_none(self):
        longest = "e" * (MAX_PROVIDER_BYTES - len("_no_wake"))
        fits = Subscriptions(version="1", sources=(SourceSubscription(provider=longest, schemas=(f"{longest}.note/1",)),))
        longer = Subscriptions(version="1", sources=(
            SourceSubscription(provider=longest + "e", schemas=(f"{longest}e.note/1",)),
        ))

        assert len(fits.without_wake(longest).sources) == 2
        assert longer.without_wake(longest + "e") is longer


# ---------------------------------------------------------------------- #
#  Which jobs a delivery starts                                           #
# ---------------------------------------------------------------------- #


class TestRunsOnDelivery:
    @pytest.mark.parametrize("gates, runs", [
        ([{"type": "messages", "sources": ["github"]}], True),
        ([{"type": "messages"}], True),
        ([{"type": "tasks", "status": "pending"}, {"type": "messages", "sources": ["gmail", "github"]}], True),
        ([{"type": "messages", "sources": ["gmail"]}], False),
        ([{"type": "tasks", "status": "pending"}], False),
        ([], False),
    ])
    def test_a_messages_gate_that_covers_the_source_runs_the_job(self, gates, runs):
        assert runs_on_delivery(build_gates(gates), "github") is runs


@pytest.mark.asyncio
class TestScheduler:
    async def test_it_says_whether_a_delivery_starts_a_job(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        cron_files(harness.config, tmp_path, [BRIEFING, MAIL])
        cron = CronService(harness.config, MagicMock(), db)
        # A scheduler that does not run cannot tell, and says yes.
        assert cron.delivery_starts_job("github")
        await cron.start()
        try:
            assert not cron.delivery_starts_job("github")
            assert cron.delivery_starts_job("gmail")

            write_jobs(harness.config.cron.jobs_file, [BRIEFING, MAIL, MONITOR])
            await cron.reload()
            assert cron.delivery_starts_job("github")

            await cron.set_job_enabled("pr-monitor", False)
            assert not cron.delivery_starts_job("github")

            # A gate that names no source covers every source.
            write_jobs(harness.config.cron.jobs_file, [BRIEFING, TRIAGE])
            await cron.reload()
            assert cron.delivery_starts_job("github") and cron.delivery_starts_job("linear")
        finally:
            await cron.stop()
            await stop(harness)
        assert cron.delivery_starts_job("github")


# ---------------------------------------------------------------------- #
#  The frames of the runtime                                              #
# ---------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestRuntime:
    async def test_the_frames_follow_the_jobs(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        cron = await scheduler(harness, tmp_path, db, [BRIEFING])
        try:
            await harness.stream()
            # Until the runtime is told about the jobs, the records wake the agent.
            [first] = await harness.subscriptions()
            assert first["sources"] == [GITHUB, THREAD_ITEMS]

            await follow(harness, cron)
            assert (await harness.subscriptions(2))[-1]["sources"] == [GITHUB, THREAD_ITEMS, NO_WAKE]

            # A job that a github record starts comes with a reload.
            write_jobs(harness.config.cron.jobs_file, [BRIEFING, MONITOR])
            await cron.reload()
            assert (await harness.subscriptions(3))[-1]["sources"] == [GITHUB, THREAD_ITEMS]

            # It is switched off.
            await cron.set_job_enabled("pr-monitor", False)
            assert (await harness.subscriptions(4))[-1]["sources"] == [GITHUB, THREAD_ITEMS, NO_WAKE]

            # A stream that connects now says the same.
            await harness.stream()
            assert (await harness.subscriptions(5))[-1]["sources"] == [GITHUB, THREAD_ITEMS, NO_WAKE]

            # A change of the jobs that changes nothing for a hosted source sends no frame.
            write_jobs(harness.config.cron.jobs_file, [BRIEFING, MAIL])
            await cron.reload()
            await asyncio.sleep(0.3)
            assert len(harness.gateway.subscriptions) == 5
        finally:
            await cron.stop()
            await stop(harness)

    async def test_each_source_has_its_own_entry(self, tmp_path, db, monkeypatch):
        harness = await start_with_linear(tmp_path, db, monkeypatch, github=True)
        cron = await scheduler(harness, tmp_path, db, [BRIEFING])
        subscribed = ["github", "github_thread_items", "linear", "subscriptions_result"]
        try:
            await harness.stream()
            assert providers((await harness.subscriptions())[-1]) == subscribed

            # No job waits for either source: one entry each, in the order of the frame.
            await follow(harness, cron)
            assert providers((await harness.subscriptions(2))[-1]) == [*subscribed, "github_no_wake", "linear_no_wake"]

            # A job waits for one of them.
            write_jobs(harness.config.cron.jobs_file, [BRIEFING, ISSUES])
            await cron.reload()
            assert providers((await harness.subscriptions(3))[-1]) == [*subscribed, "github_no_wake"]

            # A job whose gate names no source waits for both.
            write_jobs(harness.config.cron.jobs_file, [BRIEFING, ISSUES, TRIAGE])
            await cron.reload()
            assert providers((await harness.subscriptions(4))[-1]) == subscribed
        finally:
            await cron.stop()
            await stop(harness)

    async def test_a_runtime_that_is_told_nothing_sends_no_entry(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch)
        try:
            await harness.stream()
            await harness.subscriptions()
            await harness.runtime.delivery_jobs_changed()
            await harness.runtime.republish_subscriptions()

            frames = await harness.subscriptions(2)
            assert [frame["sources"] for frame in frames] == [[GITHUB, THREAD_ITEMS]] * 2
        finally:
            await stop(harness)

    async def test_a_switched_off_source_sends_no_entry(self, tmp_path, db, monkeypatch):
        harness = await start(tmp_path, db, monkeypatch, enabled=False)
        try:
            harness.runtime.follow_delivery_jobs(lambda source: False)
            await harness.runtime.delivery_jobs_changed()
            await harness.stream()

            [frame] = await harness.subscriptions()
            assert frame == {"version": "1"}
        finally:
            await stop(harness)


def deny_repos_of_frame(config: NerveConfig, target: int, measure) -> list[str]:
    """Patterns of ``sync.github.deny_repos`` with which the frame that
    *measure* builds from *config* has exactly *target* bytes."""
    patterns: list[str] = []

    def gap() -> int:
        config.sync.github.deny_repos = list(patterns)
        return target - subscriptions_frame_bytes(measure(config))

    while gap() > 200:
        patterns.append("o/" + "r" * 98)
    patterns.append("o/r")
    patterns[-1] += "r" * gap()
    assert gap() == 0 and len(patterns[-1]) <= MAX_SUBSCRIPTION_PATTERN_BYTES
    return patterns


@pytest.mark.asyncio
class TestFrameLimit:
    async def nerve_side(self, harness: Any):
        stream = await harness.gateway.open_stream(harness.server.stream_url, negotiate=False)
        await stream.negotiate(frame_bytes=FRAME_LIMIT)
        await harness.subscriptions()
        [nerve_side] = harness.runtime.streams.streams
        harness.runtime.follow_delivery_jobs(lambda source: False)
        await harness.runtime.delivery_jobs_changed()
        return nerve_side

    @pytest.mark.parametrize("room, quiet", [(ENTRY_BYTES, True), (ENTRY_BYTES - 1, False)])
    async def test_the_entry_goes_onto_the_frame_only_where_it_fits(self, tmp_path, db, monkeypatch, room, quiet):
        """The entry never takes the place of a filter pattern: a frame that
        fits without it goes whole, and with the entry only when both fit."""
        harness: Harness = await start(tmp_path, db, monkeypatch)
        try:
            nerve_side = await self.nerve_side(harness)
            patterns = deny_repos_of_frame(
                harness.config, FRAME_LIMIT - room, lambda config: subscriptions_for(config, ["github"]),
            )

            text = nerve_side._subscriptions_frame("o-9")

            sources = json.loads(text)["payload"]["subscriptions"]["sources"]
            assert sources[0] == {**GITHUB, "filters": {"deny_repos": patterns}}
            assert sources[1:] == ([THREAD_ITEMS, NO_WAKE] if quiet else [THREAD_ITEMS])
            assert len(text.encode("utf-8")) == (FRAME_LIMIT if quiet else FRAME_LIMIT - room)
        finally:
            await stop(harness)

    async def test_with_room_for_one_entry_the_first_source_gets_it(self, tmp_path, db, monkeypatch):
        """Two sources need no wake and the frame has room for one entry: the
        first source of the frame gets it, the other one's records wake the
        agent as before, and the entry that asks for the gateway's answer,
        which comes first, stays."""
        harness = await start_with_linear(tmp_path, db, monkeypatch, github=True)
        try:
            nerve_side = await self.nerve_side(harness)
            patterns = deny_repos_of_frame(
                harness.config, FRAME_LIMIT - ENTRY_BYTES,
                lambda config: published_subscriptions(config, ["github", "linear"], ()).asking_for_result(),
            )

            text = nerve_side._subscriptions_frame("o-9")

            frame = json.loads(text)["payload"]["subscriptions"]
            assert frame["sources"][0]["filters"] == {"deny_repos": patterns}
            assert providers(frame) == [
                "github", "github_thread_items", "linear", "subscriptions_result", "github_no_wake",
            ]
            assert len(text.encode("utf-8")) == FRAME_LIMIT
        finally:
            await stop(harness)


# ---------------------------------------------------------------------- #
#  nerve doctor                                                           #
# ---------------------------------------------------------------------- #


class TestDoctor:
    LINE = "[--] Hosted sources whose records need not wake this machine: "

    def report(self, config: NerveConfig, tmp_path, jobs: list[dict[str, Any]]) -> str:
        cron_files(config, tmp_path, jobs)
        return doctor_report(config)

    def test_it_names_the_sources_that_no_job_waits_for(self, tmp_path):
        assert self.LINE + "github. " in self.report(doctor_config(tmp_path), tmp_path, [BRIEFING, MAIL])
        assert self.LINE + "github. " in self.report(
            doctor_config(tmp_path), tmp_path, [{**MONITOR, "enabled": False}],
        )
        assert self.LINE + "linear. " in self.report(linear_doctor_config(tmp_path), tmp_path, [MONITOR])

    @pytest.mark.parametrize("job", [MONITOR, TRIAGE], ids=["names github", "names no source"])
    def test_it_says_nothing_while_a_job_waits_for_them(self, tmp_path, job):
        assert self.LINE not in self.report(doctor_config(tmp_path), tmp_path, [BRIEFING, job])

    def test_it_says_nothing_about_a_switched_off_source(self, tmp_path):
        config = doctor_config(tmp_path, enabled=False)

        assert subscribed_sources(config) == []
        assert self.LINE not in self.report(config, tmp_path, [BRIEFING])

    def test_the_sources_are_those_that_the_settings_subscribe_to(self, tmp_path):
        config = doctor_config(tmp_path)
        assert subscribed_sources(config) == ["github"]

        config.sync.github_repos.enabled = True
        config.sync.github_repos.repos = ["acme/widgets"]
        assert subscribed_sources(config) == ["github", "github_repos"]
        assert subscribed_sources(linear_doctor_config(tmp_path)) == ["linear"]

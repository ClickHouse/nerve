"""Hosted GitHub records that no job waits for need not wake the machine.

While no enabled job on the schedule has a ``messages`` gate that covers
``github``, nothing here starts when a record arrives. A ``subscriptions``
frame with the GitHub source then ends with the ``github_no_wake`` entry, and
the channel gateway keeps the records until the agent runs. The entry follows
the jobs: the runtime sends its subscriptions again when the scheduler has
started, after a reload, and after a job is switched on or off.
``fixtures/channel_contract`` holds a byte-exact copy of the contract's sample
of the frame.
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
    GITHUB_NO_WAKE_PROVIDER,
    Envelope,
    Payload,
    Rejected,
    SourceSubscription,
    Subscriptions,
    encode_envelope,
)
from nerve.channels.hosted.contract.model import (
    CLOSED_PROVIDERS,
    MAX_SUBSCRIPTION_PATTERN_BYTES,
    RECORDLESS_PROVIDERS,
)
from nerve.channels.hosted.contract.wire import decode_record
from nerve.channels.hosted.sources import subscriptions_for, subscriptions_frame_bytes
from nerve.cli import doctor_report
from nerve.config import NerveConfig
from nerve.cron.gates import build_gates, runs_on_delivery
from nerve.cron.service import CronService
from tests.test_hosted_github_thread_items import hosted_config
from tests.test_hosted_sources import Harness, doctor_config, start, stop, write_jobs

FIXTURES = Path(__file__).parent / "fixtures" / "channel_contract"
SAMPLE = "subscriptions_github_no_wake.json"
# The SHA-256 of the contract's sample, which the copy must match byte for byte.
SAMPLE_SHA256 = "871d48bb1a0a51cf8767968d5064da44103603dd23bf8ee933e4def4955af228"

GITHUB = {"provider": "github", "filters": {}, "pr_watch": True}
THREAD_ITEMS = {"provider": "github_thread_items", "filters": {}}
NO_WAKE = {"provider": "github_no_wake", "filters": {}}
# What the entry adds to a frame that holds other sources.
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
TRIAGE = {"id": "triage", "schedule": NEVER, "prompt": "Process the inbox", "run_if": [{"type": "messages"}]}


def cron_files(config: NerveConfig, tmp_path: Path, jobs: list[dict[str, Any]]) -> None:
    """Point *config* at cron files under *tmp_path* that hold *jobs*."""
    cron_dir = tmp_path / "cron"
    config.cron.jobs_file = cron_dir / "jobs.yaml"
    config.cron.system_file = cron_dir / "system.yaml"
    config.cron.gate_plugins_dir = cron_dir / "gates"
    write_jobs(config.cron.jobs_file, jobs)


async def scheduler(harness: Harness, tmp_path: Path, db, jobs: list[dict[str, Any]]) -> CronService:
    """A started cron service of the harness with *jobs*, none of which is due."""
    cron_files(harness.config, tmp_path, jobs)
    cron = CronService(harness.config, MagicMock(), db)
    await cron.start()
    return cron


# ---------------------------------------------------------------------- #
#  The contract sample and the entry                                      #
# ---------------------------------------------------------------------- #


class TestContract:
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self):
        assert hashlib.sha256((FIXTURES / SAMPLE).read_bytes()).hexdigest() == SAMPLE_SHA256

    def test_the_sample_is_the_frame_that_nerve_sends(self):
        sample = json.loads((FIXTURES / SAMPLE).read_text(encoding="utf-8"))
        body = subscriptions_for(hosted_config(), ["github"]).without_github_wake()
        body.validate()
        envelope = Envelope(
            version="1", kind="subscriptions", request_id=sample["request_id"],
            payload=Payload(subscriptions=body),
        )

        assert json.loads(encode_envelope(envelope)) == sample
        assert GITHUB_NO_WAKE_PROVIDER in RECORDLESS_PROVIDERS <= CLOSED_PROVIDERS

    @pytest.mark.parametrize("member", [
        {"schemas": ["github_no_wake.note/1"]},
        {"filters": {"deny_repos": ["acme/widgets"]}},
        {"repos": [{"name": "acme/widgets", "types": ["issue"]}]},
        {"pr_watch": True},
        {"inbox": "all"},
    ])
    def test_the_entry_with_another_member_is_refused(self, member):
        entry = decode_record(SourceSubscription, {**NO_WAKE, **member})

        with pytest.raises(Rejected) as error:
            Subscriptions(version="1", sources=(SourceSubscription(provider="github"), entry)).validate()

        assert error.value.reason == "malformed_frame"

    def test_the_entry_follows_the_github_subscription_once(self):
        body = subscriptions_for(hosted_config(), ["github"])

        quiet = body.without_github_wake()

        assert [source.provider for source in quiet.sources] == ["github", "github_thread_items", "github_no_wake"]
        assert quiet.without_github_wake() is quiet

    def test_subscriptions_without_github_get_no_entry(self):
        off = subscriptions_for(hosted_config(enabled=False), ["github"])
        other = Subscriptions(version="1", sources=(
            SourceSubscription(provider="example", schemas=("example.note/1",)),
        ))

        assert off.without_github_wake() is off
        assert other.without_github_wake() is other

    def test_sixteen_sources_have_no_place_for_the_entry(self):
        full = Subscriptions(version="1", sources=(SourceSubscription(provider="github"),) + tuple(
            SourceSubscription(provider=f"example{n}", schemas=(f"example{n}.note/1",)) for n in range(15)
        ))
        assert full.without_github_wake() is full

        fifteen = dataclasses.replace(full, sources=full.sources[:15])
        quiet = fifteen.without_github_wake()
        assert len(quiet.sources) == 16 and quiet.sources[-1].provider == GITHUB_NO_WAKE_PROVIDER
        quiet.validate()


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
            assert cron.delivery_starts_job("github")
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

            harness.runtime.follow_delivery_jobs(cron.delivery_starts_job)
            cron.add_schedule_listener(harness.runtime.delivery_jobs_changed)
            await harness.runtime.delivery_jobs_changed()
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

            # A change of the jobs that changes nothing for github sends no frame.
            write_jobs(harness.config.cron.jobs_file, [BRIEFING, MAIL])
            await cron.reload()
            await asyncio.sleep(0.3)
            assert len(harness.gateway.subscriptions) == 5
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


def deny_repos_of_frame(config: NerveConfig, target: int) -> list[str]:
    """Patterns of ``sync.github.deny_repos`` with which the subscriptions
    frame of the GitHub source has exactly *target* bytes."""
    patterns: list[str] = []

    def gap() -> int:
        config.sync.github.deny_repos = list(patterns)
        return target - subscriptions_frame_bytes(subscriptions_for(config, ["github"]))

    while gap() > 200:
        patterns.append("o/" + "r" * 98)
    patterns.append("o/r")
    patterns[-1] += "r" * gap()
    assert gap() == 0 and len(patterns[-1]) <= MAX_SUBSCRIPTION_PATTERN_BYTES
    return patterns


@pytest.mark.asyncio
class TestFrameLimit:
    @pytest.mark.parametrize("room, quiet", [(ENTRY_BYTES, True), (ENTRY_BYTES - 1, False)])
    async def test_the_entry_goes_onto_the_frame_only_where_it_fits(self, tmp_path, db, monkeypatch, room, quiet):
        """The entry never takes the place of a filter pattern: a frame that
        fits without it goes whole, and with the entry only when both fit."""
        harness = await start(tmp_path, db, monkeypatch)
        try:
            stream = await harness.gateway.open_stream(harness.server.stream_url, negotiate=False)
            await stream.negotiate(frame_bytes=FRAME_LIMIT)
            await harness.subscriptions()
            [nerve_side] = harness.runtime.streams.streams
            harness.runtime.follow_delivery_jobs(lambda source: False)
            await harness.runtime.delivery_jobs_changed()
            patterns = deny_repos_of_frame(harness.config, FRAME_LIMIT - room)

            text = nerve_side._subscriptions_frame("o-9")

            sources = json.loads(text)["payload"]["subscriptions"]["sources"]
            assert sources[0] == {**GITHUB, "filters": {"deny_repos": patterns}}
            assert sources[1:] == ([THREAD_ITEMS, NO_WAKE] if quiet else [THREAD_ITEMS])
            assert len(text.encode("utf-8")) == (FRAME_LIMIT if quiet else FRAME_LIMIT - room)
        finally:
            await stop(harness)


# ---------------------------------------------------------------------- #
#  nerve doctor                                                           #
# ---------------------------------------------------------------------- #


class TestDoctor:
    LINE = "[--] GitHub records need not wake this machine: no enabled cron job has a messages gate"

    def report(self, tmp_path, jobs: list[dict[str, Any]], **github: Any) -> str:
        config = doctor_config(tmp_path, **github)
        cron_files(config, tmp_path, jobs)
        return doctor_report(config)

    def test_it_says_when_no_job_waits_for_the_records(self, tmp_path):
        assert self.LINE in self.report(tmp_path, [BRIEFING, MAIL])
        assert self.LINE in self.report(tmp_path, [{**MONITOR, "enabled": False}])

    @pytest.mark.parametrize("job", [MONITOR, TRIAGE], ids=["names github", "names no source"])
    def test_it_says_nothing_while_a_job_waits_for_them(self, tmp_path, job):
        assert self.LINE not in self.report(tmp_path, [BRIEFING, job])

    def test_it_says_nothing_about_a_switched_off_source(self, tmp_path):
        assert self.LINE not in self.report(tmp_path, [BRIEFING], enabled=False)

"""The report of the library skills (nerve.skills.library_report).

The gateway is the fake of ``tests/test_skill_library.py`` with the report
route ``POST /library/applied``. Each report that it takes is checked against
the rules of the report of schema version 2 (``_check_contract``).
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import re
from contextlib import asynccontextmanager
from datetime import date, timedelta
from types import SimpleNamespace

import httpx
import pytest
import pytest_asyncio

from nerve.skills import library_report as report_module
from nerve.skills.library import SOURCE_LIBRARY, LibrarySource
from nerve.skills.library_report import (
    MAX_REASON_BYTES,
    MIN_REPORT_INTERVAL_SECONDS,
    REPORT_INTERVAL_SECONDS,
    LibraryReporter,
    reportable,
    retry_after,
)
from nerve.skills.manager import SessionSkill, SessionSkillSet, SkillManager
from tests.test_skill_library import (
    BASE,
    CONSOLE_URL,
    DECK,
    EXAMPLE,
    FIXTURES,
    FakeLibraryGateway,
    _engine,
    _initialize,
    _session,
)

EXAMPLE_REPORT = FIXTURES / "report.json"
APPLIED = "/library/applied"
NOTES = "@nerve/notes"
DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64
DIGEST_RE = re.compile(r"sha256:[0-9a-f]{64}")
ITEM_ID_RE = re.compile(r"@(nerve|org)/[a-z0-9]+(-[a-z0-9]+)*")


def _is_version(value) -> bool:
    return type(value) is int and 1 <= value <= 2**31 - 1


def _check_contract(report: dict) -> None:
    """The rules of the report of schema version 2: the members, their
    types and their bounds."""
    assert list(report) == [
        "schemaVersion", "revision", "status", "reason", "nerveVersion", "items",
        "inUse", "usageSince", "usageTruncated", "usage",
    ]
    assert report["schemaVersion"] == 2
    assert report["revision"] == "" or DIGEST_RE.fullmatch(report["revision"])
    assert report["status"] in ("accepted", "refused")
    assert len(report["reason"].encode()) <= 512
    assert report["status"] == "refused" or report["reason"] == ""
    assert 1 <= len(report["nerveVersion"].encode()) <= 64
    assert len(report["items"]) <= 200
    assert len({item["id"] for item in report["items"]}) == len(report["items"])
    for item in report["items"]:
        assert list(item) == ["id", "installedBy", "state", "version", "digest", "pinned"]
        assert ITEM_ID_RE.fullmatch(item["id"])
        assert item["installedBy"] in ("required", "default", "console", "agent")
        assert isinstance(item["pinned"], bool)
        assert item["state"] in ("on", "off", "failed")
        assert _is_version(item["version"])
        assert DIGEST_RE.fullmatch(item["digest"])
    for key, bound in (("inUse", 400), ("usage", 400)):
        pairs = [(entry["id"], entry["digest"], entry["version"]) for entry in report[key]]
        assert len(pairs) <= bound and len(set(pairs)) == len(pairs)
        for item_id, digest, version in pairs:
            assert _is_version(version)
            assert ITEM_ID_RE.fullmatch(item_id) and DIGEST_RE.fullmatch(digest)
    for entry in report["inUse"]:
        assert list(entry) == ["id", "digest", "version"]
    for entry in report["usage"]:
        assert list(entry) == ["id", "digest", "version", "calls"]
        assert type(entry["calls"]) is int and 1 <= entry["calls"] <= 2**63 - 1
    assert date.fromisoformat(report["usageSince"]).isoformat() == report["usageSince"]
    assert isinstance(report["usageTruncated"], bool)
    assert len(json.dumps(report).encode()) <= 256 * 1024


class ReportingGateway(FakeLibraryGateway):
    """The fake gateway with ``POST /library/applied``. ``answers`` are the
    statuses of the next reports (then 202)."""

    def __init__(self):
        super().__init__()
        self.reports: list[dict] = []
        self.report_requests: list[httpx.Request] = []
        self.answers: list[int] = []
        self.report_headers: dict[str, str] = {}
        self.report_error: Exception | None = None
        self.report_delay = 0.0
        # Called with each report request, before the answer.
        self.during_report = None

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path != APPLIED:
            return await super().__call__(request)
        assert request.method == "POST"
        self.report_requests.append(request)
        if self.during_report is not None:
            self.during_report()
        if self.report_delay:
            await asyncio.sleep(self.report_delay)
        if self.report_error is not None:
            raise self.report_error
        report = json.loads(request.content)
        _check_contract(report)
        self.reports.append(report)
        status = self.answers.pop(0) if self.answers else 202
        if status == 202:
            return httpx.Response(202)
        return httpx.Response(
            status, json={"error": "report_rate_limited"}, headers=self.report_headers,
        )


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def gateway():
    return ReportingGateway()


@pytest_asyncio.fixture
async def env(gateway, tmp_path, db, unlocked):
    """A library, a manager, and a reporter with a clock of its own.
    ``in_use`` holds the pairs that the live sessions hold."""
    library = gateway.library(tmp_path / "library")
    (tmp_path / "ws" / "skills").mkdir(parents=True)
    mgr = SkillManager(tmp_path / "ws", db, sources=[LibrarySource(library)])
    library._on_change = mgr.discover
    in_use: set[tuple[str, str, str]] = set()
    clock = Clock()
    reporter = LibraryReporter(
        library, db, in_use=lambda: in_use, nerve_version="0.42.0", clock=clock,
    )
    yield SimpleNamespace(
        gateway=gateway, library=library, mgr=mgr, db=db, reporter=reporter,
        clock=clock, in_use=in_use,
    )
    await reporter.stop()
    await library.close()


@pytest.fixture
def unlocked(monkeypatch):
    import nerve.config as cfg
    from nerve.config import NerveConfig

    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))


async def _use(db, skill_id: str, digest: str, times: int = 1, **fields) -> None:
    """``times`` skill_get calls of a library version."""
    for _ in range(times):
        await db.record_skill_usage(
            skill_id=skill_id, source=fields.get("source", SOURCE_LIBRARY),
            version=fields.get("version", "1"), digest=digest, action=fields.get("action", "get"),
        )


async def _due(env, seconds: float = 0.0) -> float:
    env.clock.now += seconds
    return await env.reporter.report_if_due()


# --- The body ------------------------------------------------------------------


class TestBody:
    @pytest.mark.asyncio
    async def test_the_contract_example(self, env, monkeypatch):
        """The example of the protocol contract, from the same document."""
        env.library.catalog_file.parent.mkdir(parents=True)
        env.library.catalog_file.write_text(EXAMPLE.read_text(encoding="utf-8"), encoding="utf-8")
        env.library.load()
        example = json.loads(EXAMPLE_REPORT.read_text(encoding="utf-8"))
        for item in env.library.catalog.items:
            env.library.folder(item.digest).mkdir(parents=True)
            (env.library.folder(item.digest) / "SKILL.md").write_text("Use it.\n")
        # A session skill and a recorded read hold the text form of the
        # version.
        env.in_use.update((ref["id"], ref["digest"], str(ref["version"])) for ref in example["inUse"])
        for entry in example["usage"]:
            await _use(env.db, entry["id"], entry["digest"], entry["calls"], version=str(entry["version"]))
        for item in example["items"]:
            if item["state"] == "off":
                await env.db.update_skill_enabled(item["id"], False)
        since = date.fromisoformat(example["usageSince"])
        await env.db._write("UPDATE skill_usage SET created_at = ?", (since.isoformat(),))
        monkeypatch.setattr(report_module, "_utc_today", lambda: since + timedelta(days=6))

        await _due(env)

        [report] = env.gateway.reports

        # inUse is a set; usage has a canonical sort order. pinned is the
        # inEffect of the pin: true for the pin in effect, false for the
        # pins that are not in effect and for an item without a pin.
        assert [item["pinned"] for item in report["items"]] == [True, False, False, False, False]
        assert report == {
            **example,
            "inUse": sorted(example["inUse"], key=lambda e: (e["id"], e["digest"], e["version"])),
        }

    @pytest.mark.asyncio
    async def test_the_request(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()

        await _due(env)

        [request] = env.gateway.report_requests
        assert str(request.url) == BASE + APPLIED
        assert request.headers["Content-Type"] == "application/json"
        # Compact JSON, ASCII only.
        assert request.content == json.dumps(env.gateway.reports[0], separators=(",", ":")).encode()
        assert "authorization" not in request.headers and "cookie" not in request.headers

    @pytest.mark.asyncio
    async def test_the_state_of_each_item(self, env):
        on = env.gateway.publish("on")
        off = env.gateway.publish("off")
        required = env.gateway.publish("required", installed_by="required")
        yanked = env.gateway.publish("yanked")
        await env.library.refresh()
        # A withdrawn skill can still have cached files.
        del env.gateway.items["@nerve/yanked"]
        missing = env.gateway.publish("missing")
        env.gateway.blob_status[missing.removeprefix("sha256:")] = 404
        # An install from the console and one from Nerve are served and
        # reported.
        env.gateway.publish("console", installed_by="available")
        env.gateway.installs["@nerve/console"] = "console"
        env.gateway.publish("added", installed_by="available")
        env.gateway.installs["@nerve/added"] = "agent"
        # Items that Nerve does not serve: not in the report.
        env.gateway.publish("prompt", kind="prompt")
        env.gateway.publish("future")
        env.gateway.items["@nerve/future"]["installedBy"] = "future"
        env.gateway.publish("available", installed_by="available")
        await env.library.refresh()
        assert env.library.cached(yanked) and not env.library.cached(missing)
        await env.mgr.toggle_skill("@nerve/off", False)
        await env.db.update_skill_enabled("@nerve/required", False)

        await _due(env)

        items = {item["id"]: item for item in env.gateway.reports[0]["items"]}
        assert {key: item["state"] for key, item in items.items()} == {
            "@nerve/added": "on", "@nerve/console": "on",
            "@nerve/missing": "failed", "@nerve/off": "off", "@nerve/on": "on",
            "@nerve/required": "on",
        }
        assert items["@nerve/on"] == {
            "id": "@nerve/on", "installedBy": "default", "state": "on",
            "version": 1, "digest": on, "pinned": False,
        }
        assert items["@nerve/console"]["installedBy"] == "console"
        assert items["@nerve/added"]["installedBy"] == "agent"
        assert all(item["pinned"] is False for item in items.values())
        assert items["@nerve/required"]["installedBy"] == "required"
        assert items["@nerve/required"]["digest"] == required
        assert items["@nerve/off"]["digest"] == off
        assert list(items) == sorted(items)

    @pytest.mark.asyncio
    async def test_releases_of_another_scope_are_left_out(self, env):
        """A document with an item of a third scope is refused, so only a
        release in use can have such an id."""
        env.gateway.publish("deck")
        await env.library.refresh()
        env.in_use.update({
            ("@acme/other", DIGEST_A, "1"), (DECK, "sha256:short", "1"), (DECK, DIGEST_A, "1.0.0"),
        })

        await _due(env)

        [report] = env.gateway.reports
        assert [item["id"] for item in report["items"]] == [DECK]
        assert report["inUse"] == []

    @pytest.mark.asyncio
    async def test_in_use(self, env, monkeypatch):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.in_use.update({(NOTES, DIGEST_B, "1"), (DECK, DIGEST_B, "1"), (DECK, DIGEST_A, "1")})

        await _due(env)

        assert env.gateway.reports[0]["inUse"] == [
            {"id": DECK, "version": 1, "digest": DIGEST_A}, {"id": DECK, "version": 1, "digest": DIGEST_B},
            {"id": NOTES, "version": 1, "digest": DIGEST_B},
        ]

    @pytest.mark.asyncio
    async def test_in_use_is_bounded(self, env, monkeypatch):
        monkeypatch.setattr(report_module, "MAX_IN_USE", 2)
        env.gateway.publish("deck")
        await env.library.refresh()
        env.in_use.update({(NOTES, DIGEST_B, "1"), (DECK, DIGEST_B, "1"), (DECK, DIGEST_A, "1")})

        await _due(env)

        assert [e["digest"] for e in env.gateway.reports[0]["inUse"]] == [DIGEST_A, DIGEST_B]

    @pytest.mark.asyncio
    async def test_items_are_bounded(self, env, monkeypatch):
        monkeypatch.setattr(report_module, "MAX_REPORT_ITEMS", 1)
        env.gateway.publish("deck")
        env.gateway.publish("notes")
        await env.library.refresh()

        await _due(env)

        assert [item["id"] for item in env.gateway.reports[0]["items"]] == [DECK]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("change", "word"), [
        (lambda item: item.update(version="1"), "version"),
        # Only the scopes nerve and org, and never a suspended item in items.
        (lambda item: item.update(id="@acme/deck"), "id"),
        (lambda item: item.update(availability="suspended"), "suspended"),
    ])
    async def test_a_refused_document(self, env, change, word):
        env.gateway.publish("deck")
        await env.library.refresh()
        good = env.library.catalog.revision
        document = env.gateway.document()
        change(document["items"][0])
        document["revision"] = DIGEST_A
        env.gateway.body = json.dumps(document).encode()
        await env.library.refresh()

        await _due(env)

        [report] = env.gateway.reports
        assert report["status"] == "refused"
        assert report["revision"] == DIGEST_A != good
        assert report["reason"] == env.library.refusal
        assert word in report["reason"]
        # The last good document is what Nerve applies.
        assert [item["id"] for item in report["items"]] == [DECK]

    @pytest.mark.asyncio
    async def test_refresh_during_report_keeps_items_and_revision_together(self, env, monkeypatch):
        env.gateway.publish("deck")
        await env.library.refresh()
        first_revision = env.library.read_revision
        preferences = env.db.get_skill_preferences

        async def refresh_before_preferences():
            monkeypatch.setattr(env.db, "get_skill_preferences", preferences)
            env.gateway.publish("notes")
            await env.library.refresh()
            return await preferences()

        monkeypatch.setattr(env.db, "get_skill_preferences", refresh_before_preferences)
        await _due(env)
        await _due(env, MIN_REPORT_INTERVAL_SECONDS)

        first, second = env.gateway.reports
        assert (first["revision"], [item["id"] for item in first["items"]]) == (first_revision, [DECK])
        assert (second["revision"], [item["id"] for item in second["items"]]) == (
            env.library.read_revision, [DECK, NOTES],
        )
        assert first_revision != second["revision"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("availability", "installed_by"), [
        ("available", "required"), ("not_available", "required"), ("not_available", "agent"),
    ])
    async def test_a_document_whose_installed_by_and_availability_disagree(
        self, env, availability, installed_by,
    ):
        """Two known values that do not go together, or the level
        not_available, which a document never has, refuse the whole
        document: the skills of the last good one stay, and the report says
        refused with the new revision."""
        env.gateway.publish("deck", installed_by="required")
        env.gateway.publish("notes")
        await env.library.refresh()
        good = env.library.catalog
        assert [e.id for e in env.mgr.session_skill_set().skills.values()] == [DECK, NOTES]
        document = env.gateway.document()
        document["items"][0].update(availability=availability, installedBy=installed_by)
        document["items"][1]["description"] = "Changed in the same document."
        document["revision"] = DIGEST_A
        env.gateway.body = json.dumps(document).encode()
        await env.library.refresh()
        assert env.library.catalog is good
        assert env.library.catalog.item(DECK).required
        assert "installedBy" in env.library.refusal or "not_available" in env.library.refusal

        await _due(env)

        [report] = env.gateway.reports
        assert (report["status"], report["revision"]) == ("refused", DIGEST_A)
        assert [(i["id"], i["installedBy"]) for i in report["items"]] == [
            (DECK, "required"), (NOTES, "default"),
        ]

    @pytest.mark.asyncio
    async def test_a_refused_document_before_any_good_one(self, env):
        env.gateway.body = b'{"schemaVersion": 1, "revision": "x"}'
        await env.library.refresh()
        assert env.library.catalog is None

        await _due(env)

        [report] = env.gateway.reports
        assert (report["status"], report["revision"], report["items"]) == ("refused", "", [])
        assert "schemaVersion" in report["reason"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("body", [
        b"not json",
        # A repeated member, and five levels.
        b'{"schemaVersion": 2, "schemaVersion": 2, "revision": "sha256:x"}',
        b'{"revision": "sha256:x", "items": [{"pin": {"x": []}}]}',
    ])
    async def test_a_body_that_is_not_valid_json_is_refused(self, env, body):
        """The report says refused, with an empty revision: the revision of
        such a body is not known. The good document stays."""
        env.gateway.publish("deck")
        await env.library.refresh()
        good = env.library.catalog
        await _due(env)
        env.gateway.body = body
        await env.library.refresh()
        assert env.library.catalog is good

        await _due(env, MIN_REPORT_INTERVAL_SECONDS)

        assert [r["status"] for r in env.gateway.reports] == ["accepted", "refused"]
        report = env.gateway.reports[-1]
        assert (report["status"], report["revision"]) == ("refused", "")
        assert [item["id"] for item in report["items"]] == [DECK]

    @pytest.mark.asyncio
    async def test_a_long_reason_is_cut_at_a_character(self, env):
        env.gateway.body = b"[]"
        await env.library.refresh()
        # Three bytes each: the last whole character ends at byte 510.
        env.library.refusal = "€" * MAX_REASON_BYTES

        await _due(env)

        reason = env.gateway.reports[0]["reason"]
        assert reason == "€" * (MAX_REASON_BYTES // 3)

    @pytest.mark.asyncio
    async def test_an_empty_library(self, env):
        env.gateway.managed_by = None
        await env.library.refresh()

        await _due(env)

        [report] = env.gateway.reports
        assert (report["status"], report["items"], report["usage"]) == ("accepted", [], [])
        assert report["revision"] == env.library.catalog.revision

    @pytest.mark.asyncio
    async def test_no_library_no_report(self, env):
        env.gateway.status = 404
        await env.library.refresh()

        assert await _due(env) == REPORT_INTERVAL_SECONDS
        await _due(env, REPORT_INTERVAL_SECONDS)

        assert env.gateway.report_requests == []

    @pytest.mark.parametrize(("item_id", "digest", "ok"), [
        (DECK, DIGEST_A, True),
        ("@nerve/" + "a" * 64, DIGEST_A, True),
        ("@nerve/" + "a" * 65, DIGEST_A, False),
        ("@org/deck", DIGEST_A, True),
        ("@org/" + "a" * 65, DIGEST_A, False),
        ("@acme/deck", DIGEST_A, False),
        ("deck", DIGEST_A, False),
        ("@nerve/Deck", DIGEST_A, False),
        (DECK, "sha256:" + "A" * 64, False),
        (DECK, DIGEST_A + "0", False),
    ])
    def test_reportable(self, item_id, digest, ok):
        assert reportable(item_id, digest, "1") is ok

    @pytest.mark.parametrize(("version", "ok"), [
        ("1", True), ("10", True), ("2147483647", True),
        # A version of a library of schema version 1, and other text.
        ("1.0.0", False), ("0", False), ("01", False), ("+1", False), ("2147483648", False),
        ("\uff11", False), ("1\n", False), ("", False), (None, False), (1, False),
    ])
    def test_a_reportable_version_is_the_text_of_a_number(self, version, ok):
        assert reportable(DECK, DIGEST_A, version) is ok

    def test_the_nerve_version_is_bounded(self, env):
        reporter = LibraryReporter(
            env.library, env.db, in_use=set, nerve_version="é" * 64,
        )
        assert reporter._nerve_version == "é" * 32


# --- When Nerve sends it -----------------------------------------------------------


class TestWhen:
    @pytest.mark.asyncio
    async def test_at_once_then_every_15_minutes(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()

        assert await _due(env) == REPORT_INTERVAL_SECONDS
        assert await _due(env, REPORT_INTERVAL_SECONDS - 1) == 1
        assert len(env.gateway.reports) == 1

        await _due(env, 1)

        assert len(env.gateway.reports) == 2

    @pytest.mark.asyncio
    async def test_a_change_of_the_applied_set_sends_at_once(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env, 0)

        env.gateway.publish("deck", version=2)
        await env.library.refresh()
        await _due(env, MIN_REPORT_INTERVAL_SECONDS)

        assert [r["items"][0]["version"] for r in env.gateway.reports] == [1, 2]

    @pytest.mark.asyncio
    async def test_a_toggle_sends_at_once(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env)

        await env.mgr.toggle_skill(DECK, False)
        await _due(env, MIN_REPORT_INTERVAL_SECONDS)

        assert [r["items"][0]["state"] for r in env.gateway.reports] == ["on", "off"]

    @pytest.mark.asyncio
    async def test_at_most_one_in_10_seconds(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env)

        await env.mgr.toggle_skill(DECK, False)
        assert await _due(env, 4) == MIN_REPORT_INTERVAL_SECONDS - 4
        assert len(env.gateway.reports) == 1

        await _due(env, MIN_REPORT_INTERVAL_SECONDS - 4)
        assert len(env.gateway.reports) == 2

    @pytest.mark.asyncio
    async def test_no_change_no_report(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env)
        env.in_use.add((DECK, DIGEST_A, "1"))
        await env.library.refresh()
        await env.mgr.toggle_skill(DECK, True)

        await _due(env, 60)

        assert len(env.gateway.reports) == 1

    @pytest.mark.asyncio
    async def test_a_refusal_is_a_change(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env)
        env.gateway.body = b"[]"
        await env.library.refresh()

        await _due(env, MIN_REPORT_INTERVAL_SECONDS)

        assert [r["status"] for r in env.gateway.reports] == ["accepted", "refused"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [429, 503])
    async def test_retry_after(self, env, status):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [status]
        env.gateway.report_headers = {"Retry-After": "30"}

        assert await _due(env) == 30
        assert await _due(env, 29) == 1
        assert len(env.gateway.reports) == 1

        await _due(env, 1)

        first, second = env.gateway.reports
        assert first == second
        assert await _due(env) == REPORT_INTERVAL_SECONDS

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("status", "header", "wait"), [
        (429, "30", 30), (503, "30", 30),
        # The 10-second floor counts from the send.
        (503, "1", MIN_REPORT_INTERVAL_SECONDS - 4),
    ])
    async def test_retry_after_counts_from_the_answer(self, env, status, header, wait):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [status]
        env.gateway.report_headers = {"Retry-After": header}

        def slow_answer():
            env.clock.now += 4

        env.gateway.during_report = slow_answer
        assert await _due(env) == wait
        env.gateway.during_report = None
        assert await _due(env, wait - 1) == 1
        assert len(env.gateway.reports) == 1

        await _due(env, 1)

        assert len(env.gateway.reports) == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("status", "header", "wait"), [
        (429, "20", 20), (503, "20", 20),
        # The 10-second floor counts from the send.
        (503, "1", MIN_REPORT_INTERVAL_SECONDS),
    ])
    async def test_a_retry_of_a_change_before_the_periodic_report(self, env, status, header, wait):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env)
        # A change 60 s after a 2xx: the next periodic report is 14 minutes away.
        await env.mgr.toggle_skill(DECK, False)
        env.gateway.answers = [status]
        env.gateway.report_headers = {"Retry-After": header}

        assert await _due(env, 60) == wait
        await _due(env, wait)

        assert [r["items"][0]["state"] for r in env.gateway.reports] == ["on", "off", "off"]
        assert await _due(env) == REPORT_INTERVAL_SECONDS

    @pytest.mark.asyncio
    async def test_a_retry_of_a_periodic_report(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env)
        env.gateway.answers = [503]
        env.gateway.report_headers = {"Retry-After": "20"}

        assert await _due(env, REPORT_INTERVAL_SECONDS) == 20
        await _due(env, 20)

        assert len(env.gateway.reports) == 3

    @pytest.mark.parametrize(("value", "seconds"), [
        (None, MIN_REPORT_INTERVAL_SECONDS), ("x", MIN_REPORT_INTERVAL_SECONDS),
        ("1", 1.0), ("0", 0.0), ("-5", 0.0),
        ("nan", MIN_REPORT_INTERVAL_SECONDS), ("inf", MIN_REPORT_INTERVAL_SECONDS),
        ("1e400", MIN_REPORT_INTERVAL_SECONDS), ("12.5", 12.5), ("60", 60.0),
        ("86400", REPORT_INTERVAL_SECONDS),
        ("Wed, 02 Dec 2026 23:00:00 GMT", MIN_REPORT_INTERVAL_SECONDS),
    ])
    def test_retry_after_values(self, value, seconds):
        assert retry_after(value) == seconds

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [400, 500, 502])
    async def test_another_answer_waits_for_a_change_or_the_interval(self, env, status):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [status]

        assert await _due(env) == REPORT_INTERVAL_SECONDS
        await env.library.refresh()
        await _due(env, 60)
        assert len(env.gateway.reports) == 1

        await env.mgr.toggle_skill(DECK, False)
        await _due(env)
        assert len(env.gateway.reports) == 2

    @pytest.mark.asyncio
    async def test_no_answer_waits_for_the_interval(self, env, caplog):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.report_error = httpx.ConnectError("refused")

        with caplog.at_level(logging.WARNING, logger=report_module.__name__):
            assert await _due(env) == REPORT_INTERVAL_SECONDS
            await _due(env, REPORT_INTERVAL_SECONDS)
        assert len(env.gateway.report_requests) == 2
        # One warning for the problem, not one for each try.
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert [r.getMessage() for r in warnings] == [
            "Library report not sent: request failed (ConnectError)",
        ]

        env.gateway.report_error = None
        with caplog.at_level(logging.INFO, logger=report_module.__name__):
            await _due(env, REPORT_INTERVAL_SECONDS)
        assert "Library report sent again" in caplog.text

    @pytest.mark.asyncio
    async def test_a_404_logs_no_warning(self, env, caplog):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [404]

        with caplog.at_level(logging.INFO, logger=report_module.__name__):
            await _due(env)

        assert [r for r in caplog.records if r.name == report_module.__name__] == []
        assert len(env.gateway.reports) == 1

    @pytest.mark.asyncio
    async def test_after_a_404_no_report_until_another_document(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [404]
        await _due(env)

        # The same document: no report, also not after the interval or a toggle.
        await env.library.refresh()
        await env.mgr.toggle_skill(DECK, False)
        assert await _due(env, REPORT_INTERVAL_SECONDS) == REPORT_INTERVAL_SECONDS
        assert len(env.gateway.reports) == 1

        env.gateway.publish("deck", version=2)
        await env.library.refresh()
        await _due(env)

        assert [r["items"][0]["version"] for r in env.gateway.reports] == [1, 2]

    @pytest.mark.asyncio
    async def test_after_a_404_another_revision_with_the_same_items(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [404]
        await _due(env)

        env.gateway.managed_by = {"name": "Example Corp 2", "url": CONSOLE_URL}
        await env.library.refresh()
        await _due(env, 30)

        first, second = env.gateway.reports
        assert first["items"] == second["items"] and first["revision"] != second["revision"]

    @pytest.mark.asyncio
    async def test_404_for_previous_revision_does_not_halt_new_revision(self, env, monkeypatch):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [404]
        post = env.reporter._post

        async def refresh_before_answer(body):
            answer = await post(body)
            env.gateway.publish("notes")
            await env.library.refresh()
            return answer

        with monkeypatch.context() as patch:
            patch.setattr(env.reporter, "_post", refresh_before_answer)
            await _due(env)
        await _due(env, MIN_REPORT_INTERVAL_SECONDS)

        first, second = env.gateway.reports
        assert first["revision"] != second["revision"] == env.library.read_revision
        assert [item["id"] for item in second["items"]] == [DECK, NOTES]

    @pytest.mark.asyncio
    async def test_after_a_404_the_library_comes_back(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.answers = [404]
        await _due(env)
        env.gateway.status = 404
        await env.library.refresh()
        await _due(env, 30)

        # The same document again: a report at once.
        env.gateway.status = 200
        await env.library.refresh()
        await _due(env, 30)

        first, second = env.gateway.reports
        assert first == second

    @pytest.mark.asyncio
    async def test_the_library_comes_back_after_a_404_of_its_own(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _due(env)
        env.gateway.status = 404
        await env.library.refresh()
        await _due(env, 30)
        env.gateway.status = 200
        await env.library.refresh()

        await _due(env, 30)

        assert len(env.gateway.reports) == 2

    @pytest.mark.asyncio
    async def test_a_slow_gateway_is_no_answer(self, env, monkeypatch):
        monkeypatch.setattr(report_module, "FETCH_TIMEOUT_SECONDS", 0.05)
        env.gateway.publish("deck")
        await env.library.refresh()
        env.gateway.report_delay = 1.0

        assert await _due(env) == REPORT_INTERVAL_SECONDS

        assert env.gateway.reports == []
        assert env.reporter._problem == "request failed (TimeoutError)"


# --- The usage ---------------------------------------------------------------------


class TestUsage:
    @pytest.mark.asyncio
    async def test_reads_and_held_sessions_distinguish_releases_of_one_archive(self, env):
        """In the order of the numbers, not of their text."""
        digest = env.gateway.publish("deck")
        await env.library.refresh()
        for version, count in [("10", 2), ("9", 3)]:
            env.in_use.add((DECK, digest, version))
            await _use(env.db, DECK, digest, count, version=version)
        await _due(env)
        [report] = env.gateway.reports
        assert [ref["version"] for ref in report["inUse"]] == [9, 10]
        assert [(u["version"], u["calls"]) for u in report["usage"]] == [(9, 3), (10, 2)]

    @pytest.mark.asyncio
    async def test_retries_replace_the_window_and_include_new_reads(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _use(env.db, DECK, DIGEST_A, 3)
        env.gateway.answers = [503, 202, 202]
        await _due(env)
        await _use(env.db, DECK, DIGEST_A)
        await _due(env, MIN_REPORT_INTERVAL_SECONDS)
        await _due(env, REPORT_INTERVAL_SECONDS)
        assert [r["usage"][0]["calls"] for r in env.gateway.reports] == [3, 4, 4]

    @pytest.mark.asyncio
    async def test_window_follows_read_dates_across_utc_midnight(self, env, monkeypatch):
        env.gateway.publish("deck")
        await env.library.refresh()
        for timestamp, count in [("2026-11-26 23:59:59", 4), ("2026-11-27 00:00:00", 2),
                                 ("2026-12-03 23:59:59", 1), ("2026-12-04 00:00:00", 3)]:
            for _ in range(count):
                await env.db._write("""INSERT INTO skill_usage
                    (skill_id, source, version, digest, invoked_by, created_at)
                    VALUES (?, 'library', '1', ?, 'model', ?)""", (DECK, DIGEST_A, timestamp))
        today = date(2026, 12, 3)
        monkeypatch.setattr(report_module, "_utc_today", lambda: today)
        await _due(env)
        today += timedelta(days=1)
        await _due(env, REPORT_INTERVAL_SECONDS)
        today += timedelta(days=7)
        await _due(env, REPORT_INTERVAL_SECONDS)
        first, second, empty = env.gateway.reports
        assert (first["usageSince"], first["usage"][0]["calls"]) == ("2026-11-27", 3)
        assert (second["usageSince"], second["usage"][0]["calls"]) == ("2026-11-28", 4)
        assert (empty["usageSince"], empty["usage"], empty["usageTruncated"]) == ("2026-12-05", [], False)

    @pytest.mark.asyncio
    async def test_only_library_get_rows_count(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        await _use(env.db, DECK, DIGEST_A, action="update")
        await _use(env.db, "deck", DIGEST_A, source="workspace")
        await env.db.record_skill_usage(skill_id=DECK, source=SOURCE_LIBRARY, digest=None)
        await env.db.record_skill_usage(skill_id=DECK, success=False, error="x")
        await _use(env.db, DECK, DIGEST_B)

        await _due(env)

        assert env.gateway.reports[0]["usage"] == [{"id": DECK, "version": 1, "digest": DIGEST_B, "calls": 1}]

    @pytest.mark.asyncio
    async def test_truncation_counts_only_distinct_reportable_releases(self, env, monkeypatch):
        monkeypatch.setattr(report_module, "MAX_USAGE_VERSIONS", 2)
        env.gateway.publish("deck")
        await env.library.refresh()
        # These sort before and after the valid entries. None fills a slot.
        await _use(env.db, "@acme/bad", DIGEST_A)
        await _use(env.db, "@nerve/z", DIGEST_A, version="unknown")
        # A read of a release of a library of schema version 1.
        await _use(env.db, "@nerve/z", DIGEST_B, version="1.0.0")
        await _use(env.db, NOTES, DIGEST_A)
        await _use(env.db, DECK, DIGEST_B, 3)
        await _due(env)
        await _use(env.db, DECK, DIGEST_A)
        await _due(env, REPORT_INTERVAL_SECONDS)
        exact, cut = env.gateway.reports
        assert [r["id"] for r in exact["usage"]] == [DECK, NOTES]
        assert not exact["usageTruncated"]
        assert [(r["digest"], r["calls"]) for r in cut["usage"]] == [(DIGEST_A, 1), (DIGEST_B, 3)]
        assert cut["usageTruncated"]


class TestTask:
    @pytest.mark.asyncio
    async def test_a_poke_wakes_it(self, env, monkeypatch):
        monkeypatch.setattr(report_module, "MIN_REPORT_INTERVAL_SECONDS", 0.0)
        env.reporter._clock = asyncio.get_running_loop().time
        env.gateway.publish("deck")
        await env.library.refresh()
        env.reporter.start()
        env.reporter.start()
        async with asyncio.timeout(2):
            while len(env.gateway.reports) < 1:
                await asyncio.sleep(0.005)

        await env.mgr.toggle_skill(DECK, False)
        env.reporter.poke()
        async with asyncio.timeout(2):
            while len(env.gateway.reports) < 2:
                await asyncio.sleep(0.005)

        await env.reporter.stop()
        assert env.reporter._task is None
        assert [r["items"][0]["state"] for r in env.gateway.reports] == ["on", "off"]

    @pytest.mark.asyncio
    async def test_a_failure_waits_for_the_interval(self, env, monkeypatch, caplog):
        calls = []

        async def broken():
            calls.append(1)
            raise RuntimeError("broken")

        monkeypatch.setattr(env.reporter, "report_if_due", broken)
        env.reporter._clock = asyncio.get_running_loop().time
        with caplog.at_level(logging.ERROR, logger=report_module.__name__):
            env.reporter.start()
            await asyncio.sleep(0.05)
        await env.reporter.stop()

        assert calls == [1]
        assert "Library report failed" in caplog.text
        assert env.reporter._not_before > asyncio.get_running_loop().time() + 60


# --- The engine ---------------------------------------------------------------------


@pytest.fixture
def external(monkeypatch):
    from nerve.gateway.auth import AUTH_MODE_ENV

    monkeypatch.setenv(AUTH_MODE_ENV, "external")


class TestEngine:
    @pytest.mark.asyncio
    async def test_the_gateway_process_reports(self, tmp_path, db, gateway, external, unlocked):
        gateway.publish("deck")
        engine, _ = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        try:
            reporter = engine._library_reporter
            assert reporter is not None and reporter._task is not None
            async with asyncio.timeout(2):
                while not gateway.reports:
                    await asyncio.sleep(0.005)
            assert gateway.reports[0]["items"][0]["id"] == DECK
            assert gateway.reports[0]["nerveVersion"] == engine_version()
        finally:
            await engine.shutdown()
        assert reporter._task is None and engine._library_reporter is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("gateway_running", [True, False], ids=["beside-gateway", "alone"])
    async def test_a_one_shot_command_does_not_report(
        self, tmp_path, db, gateway, external, unlocked, gateway_running,
    ):
        gateway.publish("deck")
        engine, _ = _engine(tmp_path, db, gateway)
        await _initialize(engine, reconcile_agents=not gateway_running, report_library=False)
        try:
            assert engine._library_reporter is None
            engine._library_report_due()
        finally:
            await engine.shutdown()
        assert gateway.report_requests == []

    @pytest.mark.asyncio
    async def test_a_read_and_a_toggle_wake_the_report(self, tmp_path, db, gateway, external, unlocked):
        gateway.publish("deck")
        engine, _ = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        try:
            pokes = []
            engine._library_reporter.poke = lambda: pokes.append(1)
            await engine._refresh_library()
            assert pokes == [1]
            await engine._skill_manager.toggle_skill(DECK, False)
            assert pokes == [1, 1]
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_in_use_drops_releases_when_their_client_closes(self, tmp_path, db, gateway, external, unlocked):
        old = gateway.publish("deck")
        engine, _ = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        try:
            assert engine._library_in_use() == set()
            await _session(engine, db, "s1")
            new = gateway.publish("deck", version=2)
            await _session(engine, db, "s2")
            assert engine._library_in_use() == {(DECK, old, "1"), (DECK, new, "2")}
            # Closing a client releases its snapshot without ending the chat.
            await engine._discard_client("s1")
            applied = await engine._library_reporter._applied()
            assert applied.report["inUse"] == [{"id": DECK, "version": 2, "digest": new}]
            # Another source's skill with a digest is not a library version.
            other = SessionSkill(
                id="@acme/other", source="acme", path=tmp_path, version="1",
                digest=DIGEST_A, name="other", description="", model_invocable=True,
            )
            current = engine.session_skill_set("s2").skills
            engine._session_skill_sets["s2"] = SessionSkillSet({**current, other.id: other})
            assert engine._library_in_use() == {(DECK, new, "2")}
        finally:
            await engine.shutdown()


def engine_version() -> str:
    from nerve import __version__

    return __version__


# --- The API of the Skills page --------------------------------------------------


@asynccontextmanager
async def _client(mgr, db, monkeypatch, bypass_auth):
    from nerve.gateway import server
    from nerve.gateway.routes import _deps as deps_module

    @asynccontextmanager
    async def no_lifespan(_app):
        yield

    monkeypatch.setattr(
        deps_module, "_deps",
        deps_module.RouteDeps(engine=SimpleNamespace(_skill_manager=mgr), db=db),
    )
    monkeypatch.setattr(server, "lifespan", no_lifespan)
    app = bypass_auth(server.create_app())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
    ) as http:
        yield http


class TestApi:
    @pytest.mark.asyncio
    async def test_library_skills_get_the_library_fields(self, env, monkeypatch, bypass_auth):
        env.gateway.publish("deck", installed_by="required", version=3)
        env.gateway.publish("notes")
        (env.mgr.skills_dir / "own").mkdir()
        (env.mgr.skills_dir / "own" / "SKILL.md").write_text("---\nname: own\n---\nBody.\n")
        await env.library.refresh()
        await env.mgr.discover()

        async with _client(env.mgr, env.db, monkeypatch, bypass_auth) as http:
            listed = {s["id"]: s for s in (await http.get("/api/skills")).json()["skills"]}
            detail = (await http.get(f"/api/skills/{DECK}")).json()
            own = (await http.get("/api/skills/own")).json()

        managed_by = {"name": "Example Corp", "url": CONSOLE_URL}
        deck = listed[DECK]
        assert (deck["installed_by"], deck["locked"], deck["managed_by"], deck["version"]) == (
            "required", True, managed_by, 3,
        )
        notes = listed[NOTES]
        assert (notes["installed_by"], notes["locked"], notes["managed_by"]) == (
            "default", False, managed_by,
        )
        for key in ("installed_by", "locked", "managed_by"):
            assert key not in listed["own"]
            assert key not in own
        assert (detail["installed_by"], detail["locked"], detail["managed_by"]) == (
            "required", True, managed_by,
        )
        assert detail["version"] == 3

    @pytest.mark.asyncio
    async def test_a_library_skill_that_left_the_catalog(self, env, monkeypatch, bypass_auth):
        env.gateway.publish("deck", version=3)
        (env.mgr.skills_dir / "own").mkdir()
        (env.mgr.skills_dir / "own" / "SKILL.md").write_text('---\nname: own\nversion: "2"\n---\nBody.\n')
        await env.library.refresh()
        await env.mgr.discover()
        env.library.catalog = None

        async with _client(env.mgr, env.db, monkeypatch, bypass_auth) as http:
            listed = {s["id"]: s for s in (await http.get("/api/skills")).json()["skills"]}

        assert set(listed) == {DECK, "own"}
        assert "locked" not in listed[DECK]
        # The version of the library skill is a JSON number; a workspace
        # skill keeps the text of its frontmatter.
        assert type(listed[DECK]["version"]) is int and listed[DECK]["version"] == 3
        assert listed["own"]["version"] == "2"

    @pytest.mark.asyncio
    async def test_an_item_that_nerve_leaves_out_gets_no_fields(self, env, monkeypatch, bypass_auth):
        env.gateway.publish("deck", installed_by="required")
        await env.library.refresh()
        catalog = env.library.catalog
        unsupported = dataclasses.replace(catalog.items[0], kind="unknown")
        env.library.catalog = dataclasses.replace(catalog, items=(unsupported,))

        async with _client(env.mgr, env.db, monkeypatch, bypass_auth) as http:
            listed = (await http.get("/api/skills")).json()["skills"]

        assert [s["id"] for s in listed] == [DECK]
        assert "locked" not in listed[0] and "installed_by" not in listed[0]
        assert type(listed[0]["version"]) is int and listed[0]["version"] == 1

    @pytest.mark.asyncio
    async def test_a_library_row_whose_version_is_not_a_number_is_left_out(
        self, env, monkeypatch, bypass_auth,
    ):
        env.gateway.publish("deck")
        await env.library.refresh()
        env.library.catalog = None
        await env.db.upsert_skill(DECK, "deck", "A deck.", version="1.2.0")

        async with _client(env.mgr, env.db, monkeypatch, bypass_auth) as http:
            listed = (await http.get("/api/skills")).json()["skills"]

        assert listed == []

    @pytest.mark.asyncio
    async def test_no_library_source(self, tmp_path, db, monkeypatch, bypass_auth, unlocked):
        (tmp_path / "ws" / "skills" / "own").mkdir(parents=True)
        (tmp_path / "ws" / "skills" / "own" / "SKILL.md").write_text("Body.\n")
        mgr = SkillManager(tmp_path / "ws", db)
        await mgr.discover()

        async with _client(mgr, db, monkeypatch, bypass_auth) as http:
            listed = (await http.get("/api/skills")).json()["skills"]

        assert [(s["id"], "locked" in s) for s in listed] == [("own", False)]

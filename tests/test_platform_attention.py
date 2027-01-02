"""The report of what waits for a person: the list, and when the platform gets it.

``fixtures/channel_contract`` holds copies of three samples of the channel
contract. The end-to-end tests run the fake gateway against the real stream
endpoint with a real database, and short times in place of minutes.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

import nerve.config
import nerve.gateway.routes.sessions as session_routes
import nerve.workflows
from nerve.agent.interactive import InteractiveToolHandler, register_handler, unregister_handler
from nerve.agent.sessions import SessionManager
from nerve.agent.streaming import broadcaster
from nerve.channels.hosted.contract import (
    PLATFORM_ATTENTION,
    PLATFORM_NOTIFY,
    Capabilities,
    Operation,
    OperationResult,
    PlatformAttentionItem,
    PlatformAttentionOperation,
    Rejected,
    validate_operation_result,
)
from nerve.channels.hosted.contract.model import MAX_ATTENTION_BYTES, MAX_ATTENTION_GENERATION
from nerve.channels.hosted.contract.wire import decode_record, dumps, encode_record
from nerve.config import NerveConfig, PlatformConfig
from nerve.platform import attention
from nerve.platform.activity import LEASE_ATTENTION, held_leases
from nerve.platform.attention import AttentionReporter, waiting_items
from tests.actor_rows import ensure_system_principal
from tests.test_hosted_channel import Hosted, start_hosted, stop_hosted
from tests.test_platform_activity import fake_socket, make_reporter, socket_path  # noqa: F401 - fixtures
from tests.test_review_loops import engine, services  # noqa: F401 - fixtures

FIXTURES = Path(__file__).parent / "fixtures" / "channel_contract"
SAMPLE_SHA256 = {
    "capabilities_platform_attention.json": "6e278897206fadf26b335c908fa29cc07c0c8a5330089315b1284727b145846d",
    "operation_platform_attention.json": "81fb72756cefe21676c25f0b125f8a45d51e163ea427a507664b1b5ae5a016b5",
    "operation_result_platform_attention.json": "0a4d0b5e95578d052fe4326c71e619d352ce45514c82e3273e6c7a05b2c9cbaa",
}
TITLE = "Release checklist"
MESSAGE = "My password is hunter2, can you"
LONG_AGO = datetime(2026, 1, 1, tzinfo=UTC)


def sample(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


ANNOUNCEMENT = sample("capabilities_platform_attention.json")
OPERATION = sample("operation_platform_attention.json")["payload"]["operation"]
RESULT = sample("operation_result_platform_attention.json")["payload"]["operation_result"]


# ---------------------------------------------------------------------- #
#  The contract                                                            #
# ---------------------------------------------------------------------- #


class TestContract:
    @pytest.mark.parametrize("name", sorted(SAMPLE_SHA256))
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self, name):
        assert hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() == SAMPLE_SHA256[name]

    def test_the_samples_decode_and_encode_to_the_same_json(self):
        capabilities = decode_record(Capabilities, ANNOUNCEMENT["payload"]["capabilities"])
        capabilities.validate()
        operation = decode_record(Operation, OPERATION)
        operation.platform_attention.validate()
        result = decode_record(OperationResult, RESULT)
        result.validate()
        validate_operation_result(operation, result)

        assert capabilities.operations == (PLATFORM_NOTIFY, PLATFORM_ATTENTION)
        assert encode_record(operation) == OPERATION
        assert encode_record(result) == RESULT

    def test_an_empty_list_keeps_its_members(self):
        empty = PlatformAttentionOperation(generation=1, reported_at=LONG_AGO)
        empty.validate()
        assert json.loads(dumps(empty)) == {
            "generation": 1, "reported_at": "2026-01-01T00:00:00Z", "more": False, "items": [],
        }

    @pytest.mark.parametrize("changes", [
        {"chat_id": ""}, {"chat_id": "c" * 129}, {"chat_id": "a\nb"},
        {"title": ""}, {"title": "é" * 121}, {"title": "a\x85b"}, {"title": "a\ud800"},
        {"kind": "notify"}, {"count": 0}, {"count": 1000},
        {"since": datetime(1, 1, 1, tzinfo=UTC)}, {"since": datetime(2026, 1, 1)},
        {"expires_at": datetime(1, 1, 1, tzinfo=UTC)},
    ], ids=str)
    def test_a_value_that_would_close_the_stream_is_refused(self, changes):
        item = {"chat_id": "c1", "title": TITLE, "kind": "plan", "count": 1, "since": LONG_AGO, **changes}
        with pytest.raises(Rejected) as error:
            PlatformAttentionOperation(1, LONG_AGO, False, (PlatformAttentionItem(**item),)).validate()
        assert TITLE not in str(error.value)

    def test_a_list_that_would_close_the_stream_is_refused(self):
        items = tuple(PlatformAttentionItem(f"c{n}", None, "plan", 1, LONG_AGO) for n in range(21))
        PlatformAttentionOperation(MAX_ATTENTION_GENERATION, LONG_AGO, True, items[:20]).validate()
        for operation in (
            PlatformAttentionOperation(1, LONG_AGO, False, items),
            PlatformAttentionOperation(1, LONG_AGO, False, items[:1] * 2),
            PlatformAttentionOperation(0, LONG_AGO),
            PlatformAttentionOperation(MAX_ATTENTION_GENERATION + 1, LONG_AGO),
            PlatformAttentionOperation(1),
        ):
            with pytest.raises(Rejected):
                operation.validate()

    @pytest.mark.parametrize(("kind", "members"), [
        (PLATFORM_ATTENTION, {"outcome": "succeeded"}),
        (PLATFORM_ATTENTION, {"outcome": "unsupported", "attention": RESULT["attention"]}),
        (PLATFORM_NOTIFY, {"outcome": "succeeded", "attention": RESULT["attention"]}),
        (PLATFORM_ATTENTION, {
            **RESULT, "target": {"conversation": {"id": "C1"}, "message": {"id": "1.2"}},
        }),
    ], ids=["no_output", "refusal_with_output", "other_kind", "target"])
    def test_an_answer_that_does_not_fit_is_refused(self, kind, members):
        with pytest.raises(Rejected):
            validate_operation_result(
                Operation(kind=kind), decode_record(OperationResult, {**members, "kind": kind}),
            )


# ---------------------------------------------------------------------- #
#  The list                                                                #
# ---------------------------------------------------------------------- #


async def chat(db, chat_id: str, title: str | None = TITLE, source: str | None = "generated") -> str:
    await db.create_session(chat_id, title=title, actor=None)
    await db.update_session_fields(chat_id, {"title_source": source})
    return chat_id


async def ask(db, chat_id: str, *, kind: str = "question", at: datetime = LONG_AGO, expires: str | None = None) -> str:
    """A pending question or approval, without an event."""
    ask_id = f"ask-{time.monotonic_ns()}"
    await db.create_notification(ask_id, chat_id, kind, "Deploy the release?", expires_at=expires)
    await db.update_notification(ask_id, created_at=at.isoformat())
    return ask_id


async def plan(db, chat_id: str, *, at: datetime) -> None:
    plan_id = f"plan-{time.monotonic_ns()}"
    await db.create_plan(plan_id, "task-1", "Do the thing.", session_id=chat_id)
    await db._write("UPDATE plans SET created_at = ? WHERE id = ?", (at.isoformat(), plan_id))


async def review_loop(db, chat_id: str, at: datetime, status: str = "awaiting_user") -> None:
    loop_id = f"rvl-{time.monotonic_ns()}"
    await db.create_review_loop(
        loop_id, title="t", session_id=chat_id, goal_prompt="g", verifier_prompt="- a", criteria_adoption="no",
        criteria=[], implementer={}, verifier={}, cwd=None, max_iterations=3, budget_usd=1.0,
    )
    await db._write(
        "UPDATE review_loops SET status = ?, updated_at = ? WHERE id = ?", (status, at.isoformat(), loop_id))


@pytest.fixture
def config(monkeypatch) -> NerveConfig:
    config = NerveConfig()
    monkeypatch.setattr(nerve.config, "_config", config)
    return config


@pytest_asyncio.fixture
async def turn_question():
    """Pause turns on a question each, as the form tool does."""
    tasks: list[asyncio.Task] = []
    chats: list[str] = []

    async def pause(chat_id: str, timeout: float) -> InteractiveToolHandler:
        handler = InteractiveToolHandler(chat_id, broadcaster.broadcast)
        register_handler(chat_id, handler)
        chats.append(chat_id)
        tasks.append(asyncio.create_task(handler.request_interaction("ask_form", {}, timeout)))
        while not handler.has_pending:
            await asyncio.sleep(0)
        return handler

    yield pause
    for chat_id in chats:
        unregister_handler(chat_id)
    await asyncio.gather(*tasks)


@pytest.mark.asyncio
class TestList:
    async def test_each_kind_with_its_times(self, db, config, turn_question):
        """Without a review loop service, as after a failed start of it."""
        now = datetime.now(UTC)
        for name in ("asked", "approve", "looped", "planned", "paused", "quiet"):
            await chat(db, name)
        await ask(db, "asked", at=LONG_AGO + timedelta(hours=2), expires="2100-01-02T16:15:00+03:00")
        await ask(db, "asked", at=LONG_AGO + timedelta(hours=1), expires="2100-01-02T15:15:00+00:00")
        await ask(db, "approve", kind="approval", at=LONG_AGO, expires="2100-01-02T00:00:00+00:00")
        await ask(db, "approve", kind="approval", at=LONG_AGO)  # never expires
        await ask(db, "quiet", kind="notify")
        await review_loop(db, "looped", LONG_AGO + timedelta(hours=3))
        await plan(db, "planned", at=now - timedelta(days=6))
        await plan(db, "planned", at=now - timedelta(days=1))
        await plan(db, "planned", at=now - timedelta(days=8))  # counts no more
        await turn_question("paused", 90.0)

        items, more = await waiting_items(db)

        assert not more
        assert {item.title for item in items} == {TITLE}
        *others, paused, planned = items
        assert [(item.chat_id, item.kind, item.count, item.since, item.expires_at) for item in others] == [
            ("approve", "approval", 2, LONG_AGO, None),
            ("asked", "question", 2, LONG_AGO + timedelta(hours=1), datetime(2100, 1, 2, 15, 15, tzinfo=UTC)),
            ("looped", "review", 1, LONG_AGO + timedelta(hours=3), None),
        ]
        assert (paused.chat_id, paused.kind, paused.count) == ("paused", "input", 1)
        assert now <= paused.since and paused.expires_at - paused.since == pytest.approx(
            timedelta(seconds=90), abs=timedelta(seconds=1))
        # A plan is older than the pause, but it blocks nothing.
        assert planned == PlatformAttentionItem(
            "planned", TITLE, "plan", 2, now - timedelta(days=6), now + timedelta(days=6),
        )

        config.sessions.plan_attention_days = 0
        assert (await waiting_items(db))[0][-1].count == 3
        assert (await waiting_items(db))[0][-1].expires_at is None
    async def test_it_names_what_the_session_list_shows(self, db, config, monkeypatch, turn_question):
        """The same chats, kinds and counts, without the archived and the deleted ones."""
        monkeypatch.setattr(nerve.workflows, "get_review_loop_service", lambda: object())
        for name in ("asked", "looped", "reworked", "planned", "stale", "paused", "archived", "quiet"):
            await chat(db, name)
        for name in ("asked", "asked", "archived", "deleted"):
            await ask(db, name)
        await ask(db, "asked", kind="approval")
        await plan(db, "planned", at=datetime.now(UTC))
        await plan(db, "archived", at=datetime.now(UTC))
        await plan(db, "stale", at=datetime.now(UTC) - timedelta(days=8))
        await review_loop(db, "looped", LONG_AGO, "passed")
        await review_loop(db, "looped", LONG_AGO)
        await review_loop(db, "reworked", LONG_AGO)
        await review_loop(db, "reworked", LONG_AGO, "implementing")
        await turn_question("paused", 90.0)
        await db.update_session_fields("archived", {"status": "archived"})
        deps = SimpleNamespace(db=db, engine=SimpleNamespace(
            config=config, sessions=SessionManager(db), has_live_background_tasks=lambda sid: False,
        ))

        rows = await session_routes._decorate(deps, [], add_needs_you=True)
        items, _ = await waiting_items(db)

        names = {"questions": "question", "approvals": "approval", "plans": "plan",
                 "awaiting_input": "input", "review": "review"}
        shown = {
            (row["id"], names[reason]): int(count)
            for row in rows for reason, count in row["attention"].items() if count
        }
        assert {kind for _, kind in shown} == set(names.values())
        assert {(item.chat_id, item.kind): item.count for item in items} == shown

    @pytest.mark.parametrize(("title", "source", "sent"), [
        *((TITLE, source, TITLE) for source in ("manual", "generated", "outcome")),
        (MESSAGE, "placeholder", None),
        (f"Fork of {MESSAGE}", "fork", None),
        (f"Fork of {MESSAGE}", None, None),  # of a fork from before the source was stored
        (TITLE, "a later source", None),
        (" \n ", "manual", None),
        ("a\x00b\nc\x9f ", "manual", "a b c"),
        ("é" * 121, "manual", "é" * 120),
        ("a" + "é" * 120, "manual", "a" + "é" * 119),
    ])
    async def test_only_a_title_that_was_made_as_one_is_sent(self, db, config, title, source, sent):
        await ask(db, await chat(db, "c1", title, source))

        [item], _ = await waiting_items(db)

        assert item.title == sent
        PlatformAttentionOperation(1, LONG_AGO, False, (item,)).validate()

    async def test_a_step_of_a_workflow_sends_no_words_of_a_message(self, db, config, services):  # noqa: F811
        """Its title has the one of its chat, and the start of the goal of a loop without a title."""
        runs, loops = services
        await ensure_system_principal(db)
        await chat(db, "new", MESSAGE, "placeholder")
        run = await runs.start_run("claude-workflow", {"prompt": "p"}, 1.0, title="audit", created_by="session:new")
        loop = await loops.create_loop(goal=MESSAGE, verifier="- works", session_id="new")
        while (await db.get_review_loop(loop["id"]))["status"] != "passed":
            await asyncio.sleep(0.01)
        steps = [f"workflow:{run['id']}"] + [
            f"workflow:{attempt['run_id']}" for attempt in await db.list_loop_attempts(loop["id"])]
        for step in steps:
            assert MESSAGE in (await db.get_session(step))["title"]
            await ask(db, step)

        items, _ = await waiting_items(db)

        assert len(steps) == 3 and {item.chat_id: item.title for item in items} == dict.fromkeys(steps)

    async def test_the_first_twenty_and_more(self, db, config):
        for n in range(20):
            await ask(db, await chat(db, f"c{n:02}"), at=LONG_AGO + timedelta(minutes=20 - n))
        assert [(await waiting_items(db))[1], len((await waiting_items(db))[0])] == [False, 20]
        await plan(db, "c00", at=datetime.now(UTC) - timedelta(days=5))

        items, more = await waiting_items(db)

        assert more
        assert [item.chat_id for item in items] == [f"c{n:02}" for n in reversed(range(20))]
        assert {item.kind for item in items} == {"question"}

    async def test_a_chat_that_cannot_be_named_is_more(self, db, config):
        await ask(db, await chat(db, "c" * 129))
        assert await waiting_items(db) == ((), True)

    async def test_values_outside_the_bounds_are_cut_or_left_out(self, db, config, monkeypatch):
        async def many():
            return [("c1", "question", LONG_AGO.isoformat(), None)] * 1000

        await chat(db, "c1")
        monkeypatch.setattr(db, "list_pending_asks", many)
        assert (await waiting_items(db))[0][0].count == 999

    async def test_what_has_expired_takes_no_place(self, db, config, turn_question):
        """Nerve closes such a row some minutes later."""
        for n in range(20):
            await ask(db, await chat(db, f"c{n:02}"), expires="2026-01-02T00:00:00+00:00")
        await ask(db, await chat(db, "live"), at=LONG_AGO + timedelta(days=1), expires="2100-01-02T00:00:00+00:00")
        await ask(db, "live", expires="2026-01-02T00:00:00+00:00")

        [item], more = await waiting_items(db)

        assert (item.chat_id, item.count, item.since, more) == ("live", 1, LONG_AGO + timedelta(days=1), False)

    async def test_a_snoozed_approval_waits_until_its_new_expiry(self, db, config):
        ask_id = await ask(db, await chat(db, "c1"), kind="approval", expires="2100-01-02T00:00:00+00:00")
        await db.snooze_notification(ask_id, "2100-01-02T00:00:00+00:00", "2100-01-04T00:00:00+00:00")

        [item], _ = await waiting_items(db)

        assert (item.kind, item.expires_at) == ("approval", datetime(2100, 1, 4, tzinfo=UTC))


def test_titles_go_from_the_end_until_the_list_fits():
    items = tuple(PlatformAttentionItem(f"c{n:02}" + '"' * 125, '"' * 240, "plan", 1, LONG_AGO) for n in range(20))
    fitted = attention._fitted(PlatformAttentionOperation(1, LONG_AGO, False, items))

    kept = sum(item.title is not None for item in fitted.items)
    assert 0 < kept < 20
    assert [item.title is not None for item in fitted.items] == [True] * kept + [False] * (20 - kept)
    assert len(dumps(fitted).encode()) <= MAX_ATTENTION_BYTES < len(dumps(fitted).encode()) + 480


# ---------------------------------------------------------------------- #
#  The report                                                              #
# ---------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def hosted(tmp_path, db, monkeypatch, caplog):
    """The stream endpoint and the fake gateway, with short times for the reporter."""
    caplog.set_level(logging.DEBUG)
    for name, seconds in {
        "COLLECT_SECONDS": 0.02, "COMPARE_SECONDS": 30.0, "HOLD_SECONDS": 5.0, "RETRY_SECONDS": 0.05,
    }.items():
        monkeypatch.setattr(attention, name, seconds)
    harness = await start_hosted(tmp_path, db, monkeypatch)
    try:
        yield harness
    finally:
        await stop_hosted(harness)
    # No line of Nerve has a title, also not in the text of an error.
    lines = [
        logging.Formatter().format(record) for phase in ("setup", "call", "teardown")
        for record in caplog.get_records(phase) if record.name.startswith("nerve")
    ]
    assert lines and not [line for line in lines if TITLE in line]


@pytest_asyncio.fixture
async def reporter(hosted):
    reporter = AttentionReporter(hosted.runtime.operations, hosted.db)
    await reporter.start()
    yield reporter
    await reporter.stop()
    assert LEASE_ATTENTION not in held_leases()


async def advertise(stream, *operations: str) -> None:
    """Say on *stream* that the platform connection takes *operations*, by default all."""
    capabilities = ANNOUNCEMENT["payload"]["capabilities"]
    await stream.send(
        "capabilities", {**capabilities, "operations": list(operations or capabilities["operations"])},
        connection_id=ANNOUNCEMENT["connection_id"],
    )


async def offer(hosted: Hosted, *operations: str):
    """A stream whose platform connection takes *operations*."""
    stream = await hosted.stream(advertise=False)
    await advertise(stream, *operations)
    return stream


def lists(hosted: Hosted) -> list[dict[str, Any]]:
    return hosted.gateway.sent_operations(PLATFORM_ATTENTION)


async def until(hosted: Hosted, count: int) -> list[dict[str, Any]]:
    """Wait until the gateway has got *count* lists."""
    await hosted.gateway.wait_for(lambda: len(lists(hosted)) >= count)
    return lists(hosted)


async def released(hosted: Hosted) -> None:
    await hosted.gateway.wait_for(lambda: LEASE_ATTENTION not in held_leases())


async def announce(kind: str = "notification") -> None:
    await broadcaster.broadcast("__global__", {"type": kind})


def ids(report: dict[str, Any]) -> list[str]:
    return [item["chat_id"] for item in report["items"]]


@pytest.mark.asyncio
class TestReporter:
    async def test_the_start_sends_the_list_also_when_nothing_waits(self, hosted, reporter):
        await offer(hosted)

        [report] = await until(hosted, 1)

        assert set(report) == {"generation", "reported_at", "more", "items"}
        assert (report["more"], report["items"]) == (False, [])
        await released(hosted)

    @pytest.mark.parametrize("event", [
        "notification", "notification_answered", "session_awaiting_input", "review_loop_update", "task_updated",
        "session_updated",
    ])
    async def test_an_event_sends_a_list_that_changed(self, hosted, reporter, event):
        stream = await offer(hosted)
        [first] = await until(hosted, 1)
        await announce(event)  # nothing changed
        await asyncio.sleep(0.1)
        await ask(hosted.db, await chat(hosted.db, "c1"), expires="2100-01-03T00:00:00+00:00")
        await announce("session_status")  # says nothing about the list
        await asyncio.sleep(0.1)
        assert len(lists(hosted)) == 1

        await announce(event)
        reports = await until(hosted, 2)
        await announce(event)
        await asyncio.sleep(0.1)

        assert len(lists(hosted)) == 2
        assert reports[1]["generation"] > first["generation"]
        assert reports[1]["items"] == [{
            "chat_id": "c1", "title": TITLE, "kind": "question", "count": 1,
            "since": "2026-01-01T00:00:00Z", "expires_at": "2100-01-03T00:00:00Z",
        }]
        assert not stream.closed.is_set()

    async def test_a_change_without_an_event_is_found_by_the_comparison(self, hosted, reporter, monkeypatch):
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.1)
        await offer(hosted)
        await until(hosted, 1)

        await ask(hosted.db, await chat(hosted.db, "c1"))

        assert ids((await until(hosted, 2))[1]) == ["c1"]
        await asyncio.sleep(0.3)
        assert len(lists(hosted)) == 2

    async def test_a_list_without_a_change_is_sent_again_as_the_same_one(self, hosted, reporter, monkeypatch):
        """The wall clock decides, which goes on while the machine is parked."""
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        await offer(hosted)
        await until(hosted, 1)
        await asyncio.sleep(0.2)
        assert len(lists(hosted)) == 1

        reporter._reported_at -= attention.REPORT_SECONDS
        first, second = await until(hosted, 2)

        assert (second["generation"], second["items"]) == (first["generation"], first["items"])
        assert second["reported_at"] > first["reported_at"]

    async def test_a_restart_sends_a_higher_generation(self, hosted, reporter):
        await offer(hosted)
        await until(hosted, 1)
        await reporter.stop()

        again = AttentionReporter(hosted.runtime.operations, hosted.db)
        await again.start()
        first, second = await until(hosted, 2)
        await again.stop()

        assert second["generation"] > first["generation"]

    @pytest.mark.parametrize("read", [
        "list_pending_asks", "list_pending_plan_times", "list_waiting_review_loops", "list_unarchived_sessions",
    ])
    async def test_a_read_that_fails_sends_nothing(self, hosted, reporter, monkeypatch, caplog, read):
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        await ask(hosted.db, await chat(hosted.db, "c1"))
        await offer(hosted)
        await until(hosted, 1)
        await released(hosted)
        real = getattr(hosted.db, read)

        async def broken(*_args):
            raise RuntimeError(f"cannot read {TITLE}")

        monkeypatch.setattr(hosted.db, read, broken)
        for _ in range(2):
            await announce()
            await asyncio.sleep(0.1)
        assert len(lists(hosted)) == 1
        [line] = [r.getMessage() for r in caplog.records if r.name == "nerve.platform.activity"]
        assert "list of what waits for a person failed (RuntimeError)" in line

        monkeypatch.setattr(hosted.db, read, real)
        await ask(hosted.db, await chat(hosted.db, "c2"))
        await announce()
        assert ids((await until(hosted, 2))[1]) == ["c1", "c2"]

    async def test_a_change_goes_out_after_a_second_read_that_failed(self, hosted, reporter, monkeypatch):
        await offer(hosted)
        await until(hosted, 1)
        await released(hosted)
        read, reads = attention.waiting_items, []

        async def fails_second(*args):
            reads.append(args)
            if len(reads) == 2:
                raise RuntimeError("cannot read")
            return await read(*args)

        await ask(hosted.db, await chat(hosted.db, "c1"))
        monkeypatch.setattr(attention, "waiting_items", fails_second)
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        await announce()

        assert ids((await until(hosted, 2))[1]) == ["c1"]

    async def test_a_wait_that_fails_does_not_end_the_reports(self, hosted, reporter, monkeypatch, caplog):
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        real = hosted.runtime.streams.connections

        def broken(*_args):
            raise RuntimeError(f"cannot look at {TITLE}")

        monkeypatch.setattr(hosted.runtime.streams, "connections", broken)
        await offer(hosted)
        await hosted.gateway.wait_for(lambda: "failed (RuntimeError)" in caplog.text)
        monkeypatch.setattr(hosted.runtime.streams, "connections", real)

        await until(hosted, 1)

    async def test_a_wait_that_fails_while_the_streams_are_away_does_not_spin(self, hosted, reporter, monkeypatch):
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        stream = await offer(hosted)
        await until(hosted, 1)
        await released(hosted)
        waits: list[object] = []

        async def broken(_timeout):
            waits.append(None)
            raise RuntimeError("cannot wait")

        monkeypatch.setattr(hosted.runtime.streams, "wait_for_change", broken)
        await stream.close()
        await asyncio.sleep(0.3)

        assert 0 < len(waits) < 10

    async def test_a_time_that_no_report_can_have_hides_no_chat(self, hosted, reporter, monkeypatch):
        """The expiry is then "never", and the time of the item the one of its first report."""
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        for name, expires in (("number", "20280101"), ("text", "tomorrow"), ("good", "2100-01-02T00:00:00+00:00")):
            await ask(hosted.db, await chat(hosted.db, name), expires=expires)
        for name, created in (("year 1", "0001-01-01T00:00:00+00:00"), ("no time", "x")):
            await ask(hosted.db, await chat(hosted.db, name))
            await hosted.db._write("UPDATE notifications SET created_at = ? WHERE session_id = ?", (created, name))
        await plan(hosted.db, await chat(hosted.db, "year 9999"), at=datetime(9999, 12, 31, tzinfo=UTC))
        await offer(hosted)

        [report] = await until(hosted, 1)
        await asyncio.sleep(0.2)

        assert len(lists(hosted)) == 1
        assert ids(report) == ["good", "number", "text", "no time", "year 1", "year 9999"]
        assert ["expires_at" in item for item in report["items"]] == [True] + [False] * 5
        for item in report["items"][3:]:
            assert LONG_AGO < datetime.fromisoformat(item["since"]) <= datetime.fromisoformat(report["reported_at"])

    async def test_review_loops_are_on_or_off_until_a_restart(self, hosted, reporter):
        await review_loop(hosted.db, await chat(hosted.db, "c1"), LONG_AGO)
        hosted.config.workflows.review_loop.enabled = False  # as a reload does
        await offer(hosted)
        [running] = await until(hosted, 1)
        await reporter.stop()

        again = AttentionReporter(hosted.runtime.operations, hosted.db)
        await again.start()
        restarted = (await until(hosted, 2))[1]
        await again.stop()

        assert (ids(running), ids(restarted)) == (["c1"], [])

    async def test_without_an_offer_nothing_runs(self, hosted, reporter, monkeypatch):
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.02)
        looked: list[str] = []
        connections = hosted.runtime.streams.connections
        monkeypatch.setattr(
            hosted.runtime.streams, "connections", lambda *a: looked.append("streams") or connections(*a))

        async def read(*_args):
            looked.append("database")
            return (), False

        monkeypatch.setattr(attention, "waiting_items", read)
        stream = await offer(hosted, PLATFORM_NOTIFY)
        await asyncio.sleep(0.1)
        looked.clear()
        await announce()
        await asyncio.sleep(0.2)
        assert looked == [] and lists(hosted) == [] and LEASE_ATTENTION not in held_leases()

        await advertise(stream)
        await until(hosted, 1)
        await advertise(stream, PLATFORM_NOTIFY)  # taken back on a stream that stays
        await asyncio.sleep(0.1)
        looked.clear()
        await announce()
        await asyncio.sleep(0.2)
        assert looked == [] and LEASE_ATTENTION not in held_leases()

    async def test_a_value_that_the_gateway_refuses_is_not_sent_and_the_stream_stays(self, hosted, reporter, caplog):
        stream = await offer(hosted)
        await until(hosted, 1)
        reporter._generation = MAX_ATTENTION_GENERATION
        await ask(hosted.db, await chat(hosted.db, "c1"))

        await announce()
        await asyncio.sleep(0.2)

        assert len(lists(hosted)) == 1 and not stream.closed.is_set()
        assert "generation is out of range" in caplog.text


@pytest.mark.asyncio
class TestAnswers:
    async def test_a_stale_list_goes_out_again_above_the_one_of_the_platform(self, hosted, reporter):
        ahead = int(time.time() * 1000) + 10**9
        hosted.gateway.script(PLATFORM_ATTENTION, *[{"outcome": "unavailable", "reason_code": "maintenance"}] * 3, {
            "outcome": "succeeded", "attention": {"outcome": "stale", "generation": ahead},
        })
        await offer(hosted)

        *_, second = await until(hosted, 5)
        at = [operation["at"] for operation in hosted.gateway.operations]
        assert at[4] - at[3] < 0.3  # the first delay, not the next one after the outage
        await released(hosted)
        await ask(hosted.db, await chat(hosted.db, "c1"))
        await announce()
        third = (await until(hosted, 6))[5]

        assert (second["generation"], third["generation"]) == (ahead + 1, ahead + 2)

    @pytest.mark.parametrize("reply", [
        {"outcome": "unavailable", "reason_code": "maintenance"},
        {"outcome": "unavailable", "reason_code": "overloaded"},
        {"outcome": "unavailable", "reason_code": "configuration_invalid"},
    ], ids=lambda reply: reply["reason_code"])
    async def test_the_newest_list_goes_out_later_each_time_with_a_longer_delay(self, hosted, reporter, reply):
        hosted.gateway.script(PLATFORM_ATTENTION, *[reply] * 3)
        await chat(hosted.db, "c1")
        await offer(hosted)
        await until(hosted, 1)
        await ask(hosted.db, "c1")

        reports = await until(hosted, 4)

        at = [operation["at"] for operation in hosted.gateway.operations]
        assert [later - earlier > wait for earlier, later, wait in zip(at, at[1:], (0.05, 0.1, 0.2))] == [True] * 3
        assert (ids(reports[0]), ids(reports[-1])) == ([], ["c1"])
        await released(hosted)

    async def test_the_delay_of_a_rate_limit_is_the_one_of_the_answer(self, hosted, reporter):
        hosted.gateway.script(PLATFORM_ATTENTION, {"outcome": "rate_limited", "retry_after_millis": 300})
        await offer(hosted)
        await until(hosted, 2)

        first, second = hosted.gateway.operations
        assert second["at"] - first["at"] > 0.3

    @pytest.mark.parametrize(("reply", "sent"), [
        ({"outcome": "unsupported"}, 2), ({"outcome": "unavailable", "reason_code": "internal_error"}, 1),
    ], ids=["unsupported", "internal_error"])
    async def test_a_list_that_the_platform_cannot_take_waits(self, hosted, reporter, monkeypatch, reply, sent):
        """``unsupported`` until the next regular report, ``internal_error`` until the next change."""
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        hosted.gateway.script(PLATFORM_ATTENTION, reply)
        await offer(hosted)
        await until(hosted, 1)
        await released(hosted)
        await asyncio.sleep(0.2)
        assert len(lists(hosted)) == 1

        monkeypatch.setattr(attention, "REPORT_SECONDS", 0.0)
        await asyncio.sleep(0.2)
        monkeypatch.setattr(attention, "REPORT_SECONDS", 600.0)
        assert (len(lists(hosted)) >= 2) == (sent == 2)

        await ask(hosted.db, await chat(hosted.db, "c1"))
        await hosted.gateway.wait_for(lambda: ids(lists(hosted)[-1]) == ["c1"])

    async def test_after_a_lost_answer_the_newest_list_goes_out(self, hosted, reporter, monkeypatch):
        """On the other stream, and never the lost one again."""
        monkeypatch.setattr(attention, "RETRY_SECONDS", 0.5)
        await offer(hosted)
        await until(hosted, 1)
        await released(hosted)
        await offer(hosted)
        hosted.gateway.script(PLATFORM_ATTENTION, "close")
        await ask(hosted.db, await chat(hosted.db, "c1"))
        await announce()
        await until(hosted, 2)
        await ask(hosted.db, await chat(hosted.db, "c2"))

        _, lost, again = await until(hosted, 3)
        assert (ids(lost), ids(again)) == (["c1"], ["c1", "c2"])
        assert again["generation"] > lost["generation"]

    @pytest.mark.parametrize("answer", [
        {"outcome": "stored", "generation": 7}, {"outcome": "current"}, {"outcome": "stale", "generation": 7},
        {"outcome": "stale", "generation": 2**53}, {"outcome": "kept", "generation": 7},
    ], ids=str)
    async def test_an_answer_to_no_list_of_nerve_counts_as_lost(self, hosted, reporter, answer):
        hosted.gateway.script(PLATFORM_ATTENTION, {"outcome": "succeeded", "attention": answer})
        stream = await offer(hosted)

        first, second = await until(hosted, 2)
        await released(hosted)

        assert second["generation"] == first["generation"]
        assert len(lists(hosted)) == 2 and not stream.closed.is_set()


@pytest.mark.asyncio
class TestLease:
    async def test_a_change_holds_the_machine_until_the_answer(self, hosted, reporter):
        hosted.gateway.script(PLATFORM_ATTENTION, "hold")
        stream = await offer(hosted)
        await until(hosted, 1)
        await asyncio.sleep(0.1)
        assert LEASE_ATTENTION in held_leases()

        [frame] = stream.held
        await stream.respond(frame["request_id"], "operation_result", {
            **RESULT, "attention": {"outcome": "current", "generation": lists(hosted)[0]["generation"]},
        }, connection_id=frame["connection_id"])

        await released(hosted)
        await asyncio.sleep(0.2)
        assert len(lists(hosted)) == 1

    async def test_a_change_without_an_answer_holds_it_for_a_minute_at_most(self, hosted, reporter, monkeypatch):
        """The tries go on without the lease."""
        monkeypatch.setattr(attention, "HOLD_SECONDS", 0.4)
        monkeypatch.setattr(attention, "REPORT_SECONDS", 0.1)
        hosted.gateway.script(PLATFORM_ATTENTION, *[{"outcome": "unavailable", "reason_code": "maintenance"}] * 100)
        await offer(hosted)
        await until(hosted, 1)
        began = asyncio.get_running_loop().time()
        await released(hosted)
        assert asyncio.get_running_loop().time() - began > 0.2

        tries = len(lists(hosted))
        for _ in range(20):
            await asyncio.sleep(0.02)
            assert LEASE_ATTENTION not in held_leases()
        assert len(lists(hosted)) > tries

    async def test_a_change_during_the_request_goes_out_in_the_same_hold(self, hosted, reporter, monkeypatch):
        holds: list[str] = []
        keep_awake = attention.keep_awake
        monkeypatch.setattr(attention, "keep_awake", lambda name: holds.append(name) or keep_awake(name))
        hosted.gateway.script(PLATFORM_ATTENTION, "hold")
        stream = await offer(hosted)
        [first] = await until(hosted, 1)
        await ask(hosted.db, await chat(hosted.db, "c1"))
        await announce()

        [frame] = stream.held
        await stream.respond(frame["request_id"], "operation_result", {
            **RESULT, "attention": {"outcome": "stored", "generation": first["generation"]},
        }, connection_id=frame["connection_id"])

        assert ids((await until(hosted, 2))[1]) == ["c1"]
        await released(hosted)
        assert holds == [LEASE_ATTENTION]

    async def test_a_change_during_the_last_comparison_goes_out_in_the_same_hold(self, hosted, reporter, monkeypatch):
        """The comparison has read the questions already when the new one arrives."""
        holds: list[str] = []
        keep_awake, read = attention.keep_awake, attention.waiting_items
        monkeypatch.setattr(attention, "keep_awake", lambda name: holds.append(name) or keep_awake(name))
        reads: list[object] = []

        async def overtaken(*args):
            newest = await read(*args)
            reads.append(None)
            if len(reads) == 2:  # the one that goes out: an event that names no change
                await announce()
            elif len(reads) == 3:  # the one for that event
                await ask(hosted.db, await chat(hosted.db, "c1"))
                await announce()
            return newest

        monkeypatch.setattr(attention, "waiting_items", overtaken)
        await offer(hosted)

        assert [ids(report) for report in await until(hosted, 2)] == [[], ["c1"]]
        await released(hosted)
        assert holds == [LEASE_ATTENTION]

    async def test_a_change_while_the_streams_are_away_waits_for_one(self, hosted, reporter, monkeypatch):
        """As after a wake, before the gateway has opened its streams again.
        The list is the one of that moment, not the one from before the wait."""
        monkeypatch.setattr(attention, "RETRY_SECONDS", 60.0)  # the stream ends the wait, not a retry
        stream = await offer(hosted)
        await until(hosted, 1)
        await released(hosted)
        await stream.close()
        await hosted.gateway.wait_for(lambda: not hosted.runtime.streams.streams)
        await announce()  # an event without a change does not use up the hold
        await asyncio.sleep(0.1)

        answered = await ask(hosted.db, await chat(hosted.db, "c1"))
        await announce()
        await hosted.gateway.wait_for(lambda: LEASE_ATTENTION in held_leases())
        await hosted.db.update_notification(answered, status="answered")
        await ask(hosted.db, await chat(hosted.db, "c2"))
        await offer(hosted)

        assert ids((await until(hosted, 2))[1]) == ["c2"]
        await released(hosted)
        assert len(lists(hosted)) == 2

    async def test_a_hold_without_a_stream_is_the_last_one_until_an_offer(self, hosted, reporter, monkeypatch):
        monkeypatch.setattr(attention, "HOLD_SECONDS", 0.5)
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.05)
        stream = await offer(hosted)
        await until(hosted, 1)
        await released(hosted)
        await stream.close()
        await ask(hosted.db, await chat(hosted.db, "c1"))
        await announce()
        await hosted.gateway.wait_for(lambda: LEASE_ATTENTION in held_leases())
        await released(hosted)

        await ask(hosted.db, await chat(hosted.db, "c2"))
        await announce()
        for _ in range(10):
            await asyncio.sleep(0.02)
            assert LEASE_ATTENTION not in held_leases()

        await offer(hosted)
        assert ids((await until(hosted, 2))[-1]) == ["c1", "c2"]

    async def test_a_comparison_and_a_regular_report_are_no_activity(self, hosted, reporter, monkeypatch, fake_socket):  # noqa: F811
        """The activity socket hears of a change, and of nothing else."""
        monkeypatch.setattr(attention, "COMPARE_SECONDS", 0.02)
        monkeypatch.setattr(nerve.platform.activity, "ACTIVITY_INTERVAL_RANGE", (5, 3600))
        activity = make_reporter(fake_socket.path, interval=3600)
        await activity.start()
        try:
            await offer(hosted)
            await until(hosted, 1)
            lease = f"/v1/leases/{LEASE_ATTENTION}"
            await fake_socket.wait_for(lambda: any(r.path == lease for r in fake_socket.requests))
            await fake_socket.wait_for(lambda: len(fake_socket.reports()) == 1)
            before = len(fake_socket.requests)

            monkeypatch.setattr(attention, "REPORT_SECONDS", 0.0)
            await until(hosted, 6)
            assert len(fake_socket.requests) == before

            monkeypatch.setattr(attention, "REPORT_SECONDS", 600.0)
            await ask(hosted.db, await chat(hosted.db, "c1"))
            await fake_socket.wait_for(lambda: len(fake_socket.requests) == before + 2)
            assert [(method, path) for method, path, _ in fake_socket.lease_calls()[-2:]] == [
                ("POST", "/v1/leases"), ("DELETE", lease),
            ]
            assert len(fake_socket.reports()) == 1
        finally:
            await activity.stop()


def test_the_setting_is_on_by_default():
    assert PlatformConfig.from_dict({}).report_attention is True
    assert PlatformConfig.from_dict({"report_attention": False}).report_attention is False

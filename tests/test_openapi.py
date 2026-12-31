"""docs/openapi.json and the checks that keep its models true."""

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from pydantic import BaseModel

from nerve.agent.streaming import broadcaster, emit_task_event
from nerve.db import Database
from scripts.write_openapi import FILE, render
from tests.conftest import check_event


def test_the_file_is_up_to_date():
    assert FILE.read_text(encoding="utf-8") == render(), (
        "docs/openapi.json does not have the current routes and models. Run: "
        "uv run python scripts/write_openapi.py"
    )


class Part(BaseModel):
    count: int


class Answer(BaseModel):
    detail: Part


@pytest.mark.parametrize("status", [200, 409, "409"])
@pytest.mark.parametrize(("part", "field"), [
    ({}, "detail.count"),
    ({"count": "1"}, "detail.count"),
    ({"count": None}, "detail.count"),
    ({"count": 1, "other": 1}, "detail.other"),
])
def test_an_answer_that_does_not_fit_its_model_fails(status, part, field):
    app = FastAPI()

    @app.get("/parts/{part_id}", responses={status: {"model": Answer}})
    async def get_part(part_id: str):
        if int(status) == 409:
            raise HTTPException(409, detail=part)
        return {"detail": part}

    with pytest.raises(AssertionError) as failure:
        TestClient(app).get("/parts/1")
    message = str(failure.value)
    assert f"GET /parts/{{part_id}} answered {status}" in message
    assert f"for Answer\n{field}\n" in message


@pytest.mark.asyncio
async def test_an_event_that_is_no_json_is_wrong_and_the_send_still_runs(wrong_events):
    sent = []

    async def listener(_channel, event):
        sent.append(event["type"])

    await broadcaster.register("__global__", "test", listener)
    try:
        await emit_task_event({"title": object()}, "created")
    finally:
        await broadcaster.unregister("__global__", "test")

    assert sent == ["task_updated"]
    (error,) = wrong_events
    assert "The event task_updated does not fit its model" in error
    assert "not JSON serializable" in error
    wrong_events.clear()


@pytest.mark.parametrize("flag", ["silent", "redelivered", "silenced"])
def test_a_number_is_wrong_for_a_flag_of_an_event(wrong_events, flag):
    event = {
        "type": "notification", "session_id": "s1", "notification_id": "n1",
        "notification_type": "notify", "title": "T", "body": "B", "priority": "normal",
        "options": None,
    }
    check_event(event | {flag: True})
    assert wrong_events == []

    check_event(event | {flag: 1})
    (error,) = wrong_events
    assert f"1 validation error for NotificationEvent\n{flag}\n" in error
    wrong_events.clear()


@pytest.mark.asyncio
async def test_a_wrong_block_is_found_while_another_connection_is_open(tmp_path):
    """The close then leaves the last writes in the -wal file."""
    db = Database(tmp_path / "test.db")
    await db.connect()
    await db.create_session("s1", source="web", actor=None)
    await db.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    with closing(sqlite3.connect(db.db_path)) as reader:
        reader.execute("SELECT * FROM messages").fetchall()
        await db.add_message(
            "s1", "assistant", "hi", blocks=[{"type": "text", "text": "hi"}], actor=None,
        )
        with pytest.raises(AssertionError, match="0.text.content"):
            await db.close()


@pytest.mark.asyncio
@pytest.mark.real_migrations
async def test_a_database_in_memory_has_no_file_to_check(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    db = Database(Path(":memory:"))
    await db.connect()
    await db.close()

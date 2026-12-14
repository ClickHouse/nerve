"""The run log for one chat: the runs in a session, and what the session of a
run has cost."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio

from tests.actor_rows import ensure_system_principal


@pytest_asyncio.fixture
async def db(db):  # noqa: F811 - the conftest database, with an identity
    await ensure_system_principal(db)
    return db


async def _add(db, job_id: str, started: str, session: str | None, *, status: str | None = "success",
               records: int | None = None) -> int:
    result = await db._write(
        "INSERT INTO cron_logs (job_id, started_at, finished_at, status, session_id, records) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (job_id, started, started if status else None, status, session, records),
    )
    return result.lastrowid


async def _session(db, session_id: str, cost: float) -> None:
    await db.create_session(session_id, source="cron", actor=db.system_actor)
    await db.update_session_fields(session_id, {"total_cost_usd": cost})


@pytest.mark.asyncio
async def test_the_runs_of_one_session_are_the_runs_of_its_chat(db):
    first = await _add(db, "digest", "2030-01-01 08:00:00", "cron:digest:a")
    await _add(db, "digest", "2030-01-01 09:00:00", "cron:digest:b")
    third = await _add(db, "digest", "2030-01-01 10:00:00", "cron:digest:a", status=None)
    await _add(db, "audit", "2030-01-01 11:00:00", "cron:digest:a")

    rows = await db.get_cron_logs("digest", session_id="cron:digest:a")

    assert [row["id"] for row in rows] == [third, first]
    assert await db.count_cron_logs("digest", session_id="cron:digest:a") == 2
    # Without a job, the session alone selects.
    assert await db.count_cron_logs(session_id="cron:digest:a") == 3
    assert await db.get_cron_logs("digest", session_id="cron:digest:none") == []
    # No session named: every run of the job, as before.
    assert len(await db.get_cron_logs("digest")) == 3


@pytest.mark.asyncio
async def test_the_session_filter_combines_with_the_filter_of_empty_runs(db):
    await _add(db, "source:mail", "2030-01-01 08:00:00", "s", records=0)
    kept = await _add(db, "source:mail", "2030-01-01 09:00:00", "s", records=2)
    await _add(db, "source:mail", "2030-01-01 10:00:00", "other", records=5)

    rows = await db.get_cron_logs("source:mail", hide_empty=True, session_id="s")

    assert [row["id"] for row in rows] == [kept]
    assert await db.count_cron_logs("source:mail", hide_empty=True, session_id="s") == 1
    assert await db.count_empty_cron_logs("source:mail", session_id="s") == 1
    assert await db.count_empty_cron_logs("source:mail", session_id="other") == 0


@pytest.mark.asyncio
async def test_each_run_tells_what_its_session_has_cost(db):
    await _session(db, "cron:digest:a", 0.25)
    await _session(db, "cron:digest:b", 2.0)
    await _add(db, "digest", "2030-01-01 08:00:00", "cron:digest:a")
    await _add(db, "digest", "2030-01-01 09:00:00", "cron:digest:b")
    await _add(db, "digest", "2030-01-01 10:00:00", "cron:digest:b")
    await _add(db, "digest", "2030-01-01 11:00:00", "cron:digest:gone")
    await _add(db, "digest", "2030-01-01 12:00:00", None, status="missed")

    rows = await db.get_cron_logs("digest")

    # Newest first. A persistent job's runs share a session and its cost.
    assert [row["session_cost_usd"] for row in rows] == [None, None, 2.0, 2.0, 0.25]
    # The page keeps its order and its bounds.
    page = await db.get_cron_logs("digest", limit=2, offset=2)
    assert [(row["started_at"], row["session_cost_usd"]) for row in page] == [
        ("2030-01-01 10:00:00", 2.0), ("2030-01-01 09:00:00", 2.0),
    ]


@pytest.mark.asyncio
async def test_the_logs_route_names_a_session_only_when_asked_for_one(monkeypatch):
    from fastapi import FastAPI

    from nerve.gateway.auth import require_auth
    from nerve.gateway.routes import cron as cron_routes

    db = AsyncMock()
    db.get_cron_logs = AsyncMock(return_value=[])
    db.count_cron_logs = AsyncMock(return_value=0)
    db.count_empty_cron_logs = AsyncMock(return_value=0)
    monkeypatch.setattr(cron_routes, "get_deps", lambda: SimpleNamespace(db=db))
    app = FastAPI()
    app.include_router(cron_routes.router)
    app.dependency_overrides[require_auth] = lambda: MagicMock()

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/api/cron/logs?job_id=digest&session_id=cron:digest:a")
        chat = [mock.call_args.kwargs for mock in (db.get_cron_logs, db.count_cron_logs, db.count_empty_cron_logs)]
        await client.get("/api/cron/logs?job_id=digest")
        plain = [mock.call_args.kwargs for mock in (db.get_cron_logs, db.count_cron_logs, db.count_empty_cron_logs)]

    assert all(kwargs["session_id"] == "cron:digest:a" for kwargs in chat)
    assert all("session_id" not in kwargs for kwargs in plain)

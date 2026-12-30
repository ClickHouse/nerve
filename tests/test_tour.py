"""The tour of the web panel: who has seen it, and the two routes."""

from __future__ import annotations

import base64
import importlib
import json
from types import SimpleNamespace

import aiosqlite
import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

import nerve.gateway.routes._deps as deps_module
from nerve.config import NerveConfig, set_config
from nerve.db import Database
from nerve.db.migrations import v084_tour_seen
from nerve.db.migrations.runner import discover_migrations
from nerve.gateway.auth import (
    ACTOR_CONTEXT_HEADER,
    AUTH_MODE_ENV,
    AUTH_MODE_EXTERNAL,
    create_session_token,
    create_system_token,
    pin_auth_mode,
    pin_jwt_secret,
)
from nerve.gateway.routes import register_all_routes
from nerve.gateway.routes._deps import RouteDeps

_SECRET = "test-secret-for-the-tour-pad-to-32-bytes"


async def _seen(db: aiosqlite.Connection) -> list[str]:
    async with db.execute("SELECT actor_id FROM tour_seen ORDER BY actor_id") as cursor:
        return [row[0] for row in await cursor.fetchall()]


@pytest.mark.asyncio
async def test_the_migration_marks_the_people_that_the_database_knows(tmp_path):
    async with aiosqlite.connect(tmp_path / "raw.db") as db:
        for version, name in discover_migrations():
            if version >= 84:
                break
            await importlib.import_module(f"nerve.db.migrations.{name}").up(db)
        await db.execute(
            "INSERT INTO actor_refs (id, kind, created_at) VALUES "
            "('alice', 'human', 't'), ('bob', 'human', 't'), ('other-agent', 'agent', 't')"
        )
        await v084_tour_seen.up(db)
        assert await _seen(db) == ["alice", "bob"]
        await v084_tour_seen.up(db)
        assert await _seen(db) == ["alice", "bob"]


@pytest.mark.asyncio
async def test_a_new_database_has_seen_nobody(tmp_path):
    database = Database(tmp_path / "nerve.db")
    await database.connect()
    try:
        assert await _seen(database.db) == []
    finally:
        await database.close()


def _client(headers: dict | None = None) -> httpx.AsyncClient:
    app = FastAPI()
    app.include_router(register_all_routes())
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://nerve-test", headers=headers or {},
    )


def _bearer(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


@pytest_asyncio.fixture
async def install(tmp_path, monkeypatch, open_identity_db, wire_identity_store):
    """An install with two people, ``alice`` and ``bob``."""
    set_config(NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"), "auth": {"jwt_secret": _SECRET},
    }))
    pin_jwt_secret(_SECRET)
    db, identity = await open_identity_db(tmp_path / "nerve.db")
    await db.update_account_login(identity.owner_account_id, username="alice", credential="x")
    bob = await db.create_managed_account(username="bob", credential="x", display_name="Bob")
    wire_identity_store(db)
    monkeypatch.setattr(deps_module, "_deps", RouteDeps(engine=None, db=db))
    try:
        yield SimpleNamespace(
            db=db,
            alice=_bearer(create_session_token(_SECRET, identity.owner_account_id)),
            bob=_bearer(create_session_token(_SECRET, bob["id"])),
        )
    finally:
        await db.close()
        set_config(NerveConfig())


@pytest.mark.asyncio
async def test_each_person_has_their_own_state(install):
    async with _client() as http:
        assert (await http.get("/api/tour", headers=install.alice)).json() == {"seen": False}
        marked = await http.post("/api/tour/seen", headers=install.alice)
        assert (marked.status_code, marked.json()) == (200, {"seen": True})
        assert (await http.get("/api/tour", headers=install.alice)).json() == {"seen": True}
        assert (await http.get("/api/tour", headers=install.bob)).json() == {"seen": False}


@pytest.mark.asyncio
async def test_a_second_mark_changes_nothing(install):
    async def rows():
        async with install.db.db.execute("SELECT actor_id, seen_at FROM tour_seen") as cursor:
            return [tuple(row) for row in await cursor.fetchall()]

    async with _client() as http:
        await http.post("/api/tour/seen", headers=install.alice)
        first = await rows()
        assert (await http.post("/api/tour/seen", headers=install.alice)).status_code == 200
    assert len(first) == 1
    assert await rows() == first


@pytest.mark.asyncio
async def test_only_a_signed_in_person_has_a_tour(install):
    async with _client() as http:
        for method, path in (("GET", "/api/tour"), ("POST", "/api/tour/seen")):
            assert (await http.request(method, path)).status_code == 401
            system = await http.request(method, path, headers=_bearer(create_system_token(_SECRET)))
            assert system.status_code == 403
    assert await _seen(install.db.db) == []


def _b64url(value: object) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b"=").decode()


@pytest.mark.asyncio
async def test_a_person_that_the_gateway_names_has_a_tour(install, monkeypatch):
    monkeypatch.setenv(AUTH_MODE_ENV, AUTH_MODE_EXTERNAL)
    pin_auth_mode(AUTH_MODE_EXTERNAL)
    principal = "0b9c7f52-6f0e-4b3a-9a39-6f1f3f0c2d11"
    token = ".".join([
        _b64url({"alg": "ES256", "typ": "JWT"}),
        _b64url({"principal_id": principal, "profile": {"display_name": "Carol"}}),
        "x",
    ])
    async with _client({ACTOR_CONTEXT_HEADER: token}) as http:
        assert (await http.get("/api/tour")).json() == {"seen": False}
        assert (await http.post("/api/tour/seen")).status_code == 200
        assert (await http.get("/api/tour")).json() == {"seen": True}
    assert await _seen(install.db.db) == [principal]

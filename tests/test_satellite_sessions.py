"""Tests for the satellite session resolver and external session lifecycle.

Verifies that:
  * a new MCP connection produces exactly one ``sessions`` row with
    ``source="external"`` and the expected metadata
  * re-resolving the same connection is idempotent
  * distinct ``client_name``s map to distinct session ids
  * unsafe characters in ``client_name`` are sanitized so the resulting
    session id stays URL/path-safe
"""

from __future__ import annotations

import asyncio
import json

import pytest
import pytest_asyncio

from nerve.identity import ACTOR_KIND_HUMAN, Actor
from nerve.mcp_server import session as session_module
from nerve.mcp_server.session import SatelliteSessionResolver

from tests.actor_rows import ensure_actor_row, ensure_system_principal


@pytest_asyncio.fixture
async def db(db):  # noqa: F811 — the conftest database, with an identity
    """The conftest database after local bootstrap."""
    await ensure_system_principal(db)
    return db

# ``db`` fixture is supplied by ``tests/conftest.py``.


@pytest.mark.asyncio
async def test_resolve_creates_session(db):
    resolver = SatelliteSessionResolver(db)
    sid = await resolver.resolve(
        client_name="codex",
        mcp_session_id="abc12345",
    )
    assert sid == "external:codex:abc12345"

    session = await db.get_session(sid)
    assert session is not None
    assert session["source"] == "external"
    meta = json.loads(session["metadata"] or "{}")
    assert meta["client_name"] == "codex"
    assert meta["mcp_session_id"] == "abc12345"
    assert meta["runtime"] == "codex-external"


@pytest.mark.asyncio
async def test_resolve_is_idempotent(db):
    resolver = SatelliteSessionResolver(db)
    sid1 = await resolver.resolve(
        client_name="codex", mcp_session_id="dupe",
    )
    sid2 = await resolver.resolve(
        client_name="codex", mcp_session_id="dupe",
    )
    assert sid1 == sid2

    sessions = await db.list_sessions()
    matching = [s for s in sessions if s["id"] == sid1]
    assert len(matching) == 1


@pytest.mark.asyncio
async def test_distinct_clients_produce_distinct_sessions(db):
    resolver = SatelliteSessionResolver(db)
    sid_codex = await resolver.resolve(
        client_name="codex", mcp_session_id="x",
    )
    sid_claude = await resolver.resolve(
        client_name="claude-code", mcp_session_id="x",
    )
    assert sid_codex != sid_claude
    assert sid_codex.startswith("external:codex:")
    assert sid_claude.startswith("external:claude-code:")


@pytest.mark.asyncio
async def test_missing_client_name_falls_back_to_external(db):
    resolver = SatelliteSessionResolver(db)
    sid = await resolver.resolve(
        client_name=None, mcp_session_id="anon",
    )
    assert sid == "external:external:anon"


@pytest.mark.asyncio
async def test_unsafe_client_name_is_sanitized(db):
    resolver = SatelliteSessionResolver(db)
    sid = await resolver.resolve(
        client_name="evil/../client name",
        mcp_session_id="boundary",
    )
    # forward slashes, dots, and spaces must not appear in the slug
    parts = sid.split(":")
    assert len(parts) == 3
    assert parts[0] == "external"
    safe_slug = parts[1]
    assert "/" not in safe_slug
    assert " " not in safe_slug
    # underscores are the canonical replacement
    assert "_" in safe_slug


@pytest.mark.asyncio
async def test_client_session_id_overrides_mcp_session_id(db):
    """When the client supplies a stable id, the satellite session is
    keyed off that — so reconnects with the same client_session_id
    reuse the row."""
    resolver = SatelliteSessionResolver(db)
    sid1 = await resolver.resolve(
        client_name="codex",
        mcp_session_id="transport-1",
        client_session_id="thread-42",
    )
    sid2 = await resolver.resolve(
        client_name="codex",
        mcp_session_id="transport-2",        # new transport
        client_session_id="thread-42",       # same thread
    )
    assert sid1 == sid2 == "external:codex:thread-42"


def test_build_session_id_static():
    """Pure helper — no DB. Useful as a sanity check across processes."""
    assert SatelliteSessionResolver.build_session_id("codex", "x") == "external:codex:x"
    assert SatelliteSessionResolver.build_session_id("a/b", "x") == "external:a_b:x"


@pytest.mark.asyncio
async def test_the_person_sessions_kept_in_memory_are_bounded(db, monkeypatch):
    """The resolver keeps the sessions of the pairs used last; a pair that it
    does not keep any more gets the same session from the database."""
    monkeypatch.setattr(session_module, "_PERSON_SESSIONS_CACHED", 2)
    people = [
        Actor(actor_id=f"00000000-0000-4000-8000-00000000000{n}", kind=ACTOR_KIND_HUMAN,
              display_name=f"Person {n}")
        for n in range(3)
    ]
    await ensure_actor_row(db, *people)
    resolver = SatelliteSessionResolver(db)

    first = [await resolver.resolve_person(person) for person in people]

    assert list(resolver._person_sessions) == [
        (people[1].actor_id, "external"), (people[2].actor_id, "external"),
    ]
    assert await resolver.resolve_person(people[0]) == first[0]
    assert first[0] == f"external:external:{people[0].actor_id}:1"
    assert list(resolver._person_sessions) == [
        (people[2].actor_id, "external"), (people[0].actor_id, "external"),
    ]


def _person(n: int = 0) -> Actor:
    return Actor(
        actor_id=f"00000000-0000-4000-8000-00000000010{n}", kind=ACTOR_KIND_HUMAN,
        display_name=f"Person {n}",
    )


@pytest.mark.asyncio
async def test_a_kept_session_that_another_request_drops_meanwhile(db, monkeypatch):
    """Another request drops the pair from the kept sessions while this one
    reads the row: the request still gets the session."""
    person = _person()
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    sid = await resolver.resolve_person(person)
    read = db.get_session

    async def _get_session(session_id):
        resolver._person_sessions.clear()
        return await read(session_id)

    monkeypatch.setattr(db, "get_session", _get_session)

    assert await resolver.resolve_person(person) == sid


@pytest.mark.asyncio
async def test_a_new_generation_that_is_archived_meanwhile_is_not_used(db, monkeypatch):
    """Another request makes the next generation and the person archives it
    before this request's insert, which then finds that row: the request
    takes the generation after it."""
    person = _person(1)
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    create = db.create_session
    raced: list[str] = []

    async def _create_session(**kwargs):
        if not raced:
            raced.append(kwargs["session_id"])
            await create(**kwargs)
            await db.update_session_fields(kwargs["session_id"], {"status": "archived"})
        return await create(**kwargs)

    monkeypatch.setattr(db, "create_session", _create_session)

    sid = await resolver.resolve_person(person)

    assert raced == [f"external:external:{person.actor_id}:1"]
    assert sid == f"external:external:{person.actor_id}:2"
    assert (await db.get_session(sid))["status"] == "active"
    assert (await db.get_session(raced[0]))["status"] == "archived"


@pytest.mark.asyncio
async def test_no_open_generation_after_the_attempts_is_refused(db, monkeypatch):
    from nerve.mcp_server.session import SatelliteSessionRefused

    person = _person(2)
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    create = db.create_session

    async def _always_archived(**kwargs):
        row = await create(**kwargs)
        await db.update_session_fields(kwargs["session_id"], {"status": "archived"})
        return {**row, "status": "archived"}

    monkeypatch.setattr(db, "create_session", _always_archived)

    with pytest.raises(SatelliteSessionRefused):
        await resolver.resolve_person(person)


@pytest.mark.asyncio
async def test_the_retry_reads_the_generations_again(db, monkeypatch):
    """While this request inserts generation 1, another writer makes it and
    the person archives it; the writer also makes generation 2 and the
    person deletes it. The retry goes above both: the deleted generation
    does not come back."""
    person = _person(3)
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    create = db.create_session
    prefix = f"external:external:{person.actor_id}"
    raced: list[str] = []

    async def _create_session(**kwargs):
        if not raced:
            raced.append(kwargs["session_id"])
            await create(**kwargs)
            await db.update_session_fields(f"{prefix}:1", {"status": "archived"})
            await create(**{**kwargs, "session_id": f"{prefix}:2"})
            await db.delete_session(f"{prefix}:2")
        return await create(**kwargs)

    monkeypatch.setattr(db, "create_session", _create_session)

    sid = await resolver.resolve_person(person)

    assert sid == f"{prefix}:3"
    assert await db.get_session(f"{prefix}:2") is None
    assert await db.closed_session_reason(f"{prefix}:2") == "deleted"


@pytest.mark.asyncio
async def test_concurrent_resolves_of_a_pair_make_one_generation(db):
    person = _person(4)
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    prefix = f"external:external:{person.actor_id}"
    first = await resolver.resolve_person(person)
    await db.update_session_fields(first, {"status": "archived"})

    seen = await asyncio.gather(*(resolver.resolve_person(person) for _ in range(5)))

    assert set(seen) == {f"{prefix}:2"}
    assert sorted(await db.session_ids_with_prefix(f"{prefix}:")) == [f"{prefix}:1", f"{prefix}:2"]
    # The lock of the pair goes when no request holds it.
    assert len(resolver._person_locks) == 0


@pytest.mark.asyncio
async def test_a_deleted_generation_is_never_made_again(db):
    """Also by a resolver that does not know it (a new process)."""
    person = _person(5)
    await ensure_actor_row(db, person)
    prefix = f"external:external:{person.actor_id}"
    for generation in (1, 2):
        sid = await SatelliteSessionResolver(db).resolve_person(person)
        assert sid == f"{prefix}:{generation}"
        await db.delete_session(sid)

    assert await SatelliteSessionResolver(db).resolve_person(person) == f"{prefix}:3"
    for generation in (1, 2):
        assert await db.get_session(f"{prefix}:{generation}") is None


@pytest.mark.asyncio
async def test_no_resolve_makes_a_generation_inside_another_ones_window(db, monkeypatch):
    """Request A reads the generations and pauses before its insert. Request
    B of the same pair must not make a generation in that window: if it did,
    and the person deleted it, A's insert would bring the deleted session
    back."""
    person = _person(6)
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    prefix = f"external:external:{person.actor_id}"
    await db.update_session_fields(await resolver.resolve_person(person), {"status": "archived"})
    resolver._person_sessions.clear()
    paused, go_on = asyncio.Event(), asyncio.Event()
    read = db.get_session
    rows_of = db.sessions_with_prefix

    async def _sessions_with_prefix(prefix_):
        rows = await rows_of(prefix_)
        if not paused.is_set():
            paused.set()
            await go_on.wait()
        return rows

    monkeypatch.setattr(db, "sessions_with_prefix", _sessions_with_prefix)

    a = asyncio.create_task(resolver.resolve_person(person))
    await asyncio.wait_for(paused.wait(), 5)
    b = asyncio.create_task(resolver.resolve_person(person))
    await asyncio.wait({b}, timeout=1)
    if b.done():
        await db.delete_session(b.result())   # the person deletes it at once
    go_on.set()
    got = await asyncio.wait_for(asyncio.gather(a, b), 5)

    for sid in await db.session_ids_with_prefix(f"{prefix}:"):
        if await db.get_session_deletion(sid) is not None:
            assert await read(sid) is None, f"{sid} came back"
    assert set(got) == {f"{prefix}:2"}


@pytest.mark.asyncio
async def test_an_archived_row_at_the_insert_while_a_newer_generation_is_open(
    db, monkeypatch,
):
    """While this request inserts generation 1, another writer makes it
    archived and makes generation 2 open: the retry uses generation 2 and
    makes no second open session."""
    person = _person(7)
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    create = db.create_session
    prefix = f"external:external:{person.actor_id}"
    raced: list[str] = []

    async def _create_session(**kwargs):
        if not raced:
            raced.append(kwargs["session_id"])
            await create(**kwargs)
            await db.update_session_fields(f"{prefix}:1", {"status": "archived"})
            await create(**{**kwargs, "session_id": f"{prefix}:2"})
        return await create(**kwargs)

    monkeypatch.setattr(db, "create_session", _create_session)

    sid = await resolver.resolve_person(person)

    assert sid == f"{prefix}:2"
    rows = await db.sessions_with_prefix(f"{prefix}:")
    assert sorted((r["id"], r["status"]) for r in rows) == [
        (f"{prefix}:1", "archived"), (f"{prefix}:2", "active"),
    ]


@pytest.mark.asyncio
async def test_a_new_row_that_is_gone_at_once_is_not_used(db, monkeypatch):
    """The person deletes the new generation between its insert and its read:
    the call takes the next generation, never the deleted one."""
    person = _person(8)
    await ensure_actor_row(db, person)
    resolver = SatelliteSessionResolver(db)
    create = db.create_session
    prefix = f"external:external:{person.actor_id}"
    deleted: list[str] = []

    async def _create_session(**kwargs):
        row = await create(**kwargs)
        if not deleted:
            deleted.append(kwargs["session_id"])
            await db.delete_session(kwargs["session_id"])
        return row

    monkeypatch.setattr(db, "create_session", _create_session)

    sid = await resolver.resolve_person(person)

    assert deleted == [f"{prefix}:1"]
    assert sid == f"{prefix}:2"
    assert await db.get_session(f"{prefix}:1") is None


@pytest.mark.asyncio
async def test_of_two_open_generations_the_newest_is_used(db):
    """The person restored an older generation while a newer one is open."""
    person = _person(9)
    await ensure_actor_row(db, person)
    prefix = f"external:external:{person.actor_id}"
    for generation in (1, 2, 10):
        await db.create_session(
            f"{prefix}:{generation}", source="external", status="active", actor=person,
        )

    assert await SatelliteSessionResolver(db).resolve_person(person) == f"{prefix}:10"

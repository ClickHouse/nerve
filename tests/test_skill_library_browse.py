"""Installs from Nerve, the library browser, and their routes
(nerve.skills.library, nerve.skills.library_browse,
nerve.gateway.routes.skills_library).

The gateway is the fake of ``tests/test_skill_library.py`` with the route
``GET /library/browse``. Its document has the items of the agent as the
control plane computes them: ``required`` and ``default`` items, and the
``available`` items that the agent has an install of. Its install routes
change the installs and answer the new document.
"""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs

import httpx
import pytest

import nerve.config as cfg
from nerve.config import NerveConfig
from nerve.identity import Actor
from nerve.skills import library_browse as browse_module
from nerve.skills.library import (
    REASON_AGENT_REQUEST_LIMIT,
    REASON_NO_LIBRARY,
    REASON_NOT_TURNED_ON,
    REASON_PRINCIPAL_REFUSED,
    REASON_UNAVAILABLE,
    WRITE_REASONS,
    LibraryWriteError,
    is_principal,
)
from nerve.skills.library_browse import (
    BrowseError,
    BrowseQuery,
    check_query,
    parse_browse,
    parse_raw_query,
    query_words,
)
from tests.conftest import TEST_ACTOR
from tests.test_skill_library import (
    BASE,
    CONSOLE_URL,
    DECK,
    FIXTURES,
    PRINCIPAL,
    WIDE_ARCHIVE,
    WIDE_FILES,
    FakeLibraryGateway,
    _archive,
    _digest,
    _engine,
    _initialize,
    _session,
    _stored,
)

EXAMPLE_BROWSE = FIXTURES / "browse.json"
EXAMPLE_WRITES = FIXTURES / "writes.json"
EXAMPLE_REASONS = FIXTURES / "error_reasons.json"
PLAN = "@nerve/plan"


class BrowsingGateway(FakeLibraryGateway):
    """The fake gateway with ``GET /library/browse``: every offered item
    whose slug has a word that starts with each term of ``q``, in id
    order. ``browse_status`` and ``browse_body`` replace the answer."""

    def __init__(self):
        super().__init__()
        self.agents: dict[str, int] = {}
        self.browse_status = 200
        self.browse_body: bytes | None = None
        self.browse_headers: dict[str, str] = {}
        self.browse_error: Exception | None = None
        self.browse_delay = 0.0

    def browse(self, params: dict[str, list[str]]) -> dict:
        if "id" in params:
            # The contract: with id, no other parameter.
            assert set(params) == {"id"}
            item = self.items.get(params["id"][0])
            offered = (
                item is not None and item["availability"] != "not_available"
                and item["id"] not in self.suspended
            )
            return self._answer([item] if offered else [], 1)
        terms = query_words(params.get("q", [""])[0])
        tags = set(params.get("tags", [""])[0].split(",")) - {""}
        results = []
        for key in sorted(self.items):
            item = self.items[key]
            if item["availability"] == "not_available" or key in self.suspended:
                continue
            words = item["id"].split("/")[1].split("-")
            if not all(any(w.startswith(t) for w in words) for t in terms):
                continue
            if not tags <= set(item["tags"]):
                continue
            results.append(item)
        return self._answer(results, int(params.get("page", ["1"])[0]))

    def _answer(self, results: list[dict], page: int) -> dict:
        counts: dict[str, int] = {}
        for item in results:
            for tag in item["tags"]:
                counts[tag] = counts.get(tag, 0) + 1
        size = browse_module.BROWSE_PAGE_SIZE
        return {
            "schemaVersion": 2,
            "items": [
                {
                    **{k: item[k] for k in (
                        "id", "kind", "name", "description", "tags", "availability",
                        "version", "digest", "size",
                    )},
                    "agents": self.agents.get(item["id"], 0),
                }
                for item in results[(page - 1) * size: page * size]
            ],
            "tags": [{"tag": t, "count": c} for t, c in sorted(counts.items(), key=lambda e: (-e[1], e[0]))],
            "total": len(results),
            "page": page,
            "pages": max(1, -(-len(results) // size)),
        }

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path != "/library/browse":
            return await super().__call__(request)
        self.requests.append(request)
        if self.browse_delay:
            await asyncio.sleep(self.browse_delay)
        if self.browse_error is not None:
            raise self.browse_error
        if self.browse_status != 200 or self.browse_body is not None:
            return httpx.Response(
                self.browse_status, content=self.browse_body or b"{}", headers=self.browse_headers,
            )
        params = parse_qs(request.url.query.decode(), keep_blank_values=True)
        return httpx.Response(200, json=self.browse(params))


@pytest.fixture
def gateway():
    return BrowsingGateway()


@pytest.fixture
def unlocked(monkeypatch):
    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))


@pytest.fixture
def external(monkeypatch):
    from nerve.gateway.auth import AUTH_MODE_ENV

    monkeypatch.setenv(AUTH_MODE_ENV, "external")


def _document_requests(gateway: FakeLibraryGateway) -> list[httpx.Request]:
    return [r for r in gateway.requests if r.url.path == "/library"]


def _write_requests(gateway: FakeLibraryGateway) -> list[httpx.Request]:
    return [r for r in gateway.requests if r.url.path.startswith("/library/installs/")]


def _paths_without_report(gateway: FakeLibraryGateway) -> list[str]:
    """The paths of the gateway's requests, without the engine's report of
    the applied skills. The engine sends its first report in a background
    task after startup, so the report can arrive at any time in a test."""
    return [r.url.path for r in gateway.requests if r.url.path != "/library/applied"]


@asynccontextmanager
async def _api(engine, db, monkeypatch, bypass_auth):
    from nerve.gateway import server
    from nerve.gateway.routes import _deps as deps_module

    @asynccontextmanager
    async def no_lifespan(_app):
        yield

    monkeypatch.setattr(deps_module, "_deps", deps_module.RouteDeps(engine=engine, db=db))
    monkeypatch.setattr(server, "lifespan", no_lifespan)
    app = bypass_auth(server.create_app())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
    ) as http:
        yield http


@asynccontextmanager
async def _running(tmp_path, db, gateway, **kwargs):
    engine, backend = _engine(tmp_path, db, gateway)
    await _initialize(engine, **kwargs)
    try:
        yield engine, backend
    finally:
        await engine.shutdown()


async def _no_read(*_args, **_kwargs) -> None:
    """In place of AgentEngine._refresh_library: no read of the library."""


# Another process that saves catalog.json: it stops after its check of the
# saved generation (with the lock), until a line comes on its input.
_SAVE_AND_WAIT = """
import json, sys
from pathlib import Path
from nerve.skills import library

base, state, document = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
write = library.atomic_write_text

def paused(path, content, **kwargs):
    print("checked", flush=True)
    sys.stdin.readline()
    write(path, content, **kwargs)

library.atomic_write_text = paused
library.GatewayLibrary(base, state)._save(json.loads(document.read_text()))
"""


# --- The generation -----------------------------------------------------------


class TestGeneration:
    @pytest.mark.asyncio
    async def test_each_read_sends_the_generation_that_nerve_holds(self, gateway, tmp_path):
        gateway.publish("deck")
        gateway.generation = 5
        library = gateway.library(tmp_path / "library")
        try:
            await library.refresh()
            gateway.generation = 7
            await library.refresh()
        finally:
            await library.close()
        assert [r.url.params.get_list("min") for r in _document_requests(gateway)] == [["0"], ["5"]]
        assert library.catalog.generation == 7

    @pytest.mark.asyncio
    async def test_a_lower_generation_keeps_the_held_document(self, gateway, tmp_path, caplog):
        """Another replica of the gateway can hold an older document. Nerve
        keeps the one that it holds; that is not a refusal, and no scan
        runs. A higher generation is taken."""
        gateway.publish("deck")
        older = json.dumps(gateway.document()).encode()
        gateway.publish("plan")
        scans = []

        async def scan():
            scans.append(1)
            return True

        library = gateway.library(tmp_path / "library", on_change=scan)
        try:
            await library.refresh()
            held = library.catalog
            assert [i.id for i in held.items] == [DECK, PLAN]
            gateway.body = older
            caplog.set_level(logging.DEBUG, logger="nerve.skills.library")
            await library.refresh()
            assert library.catalog is held
            assert (library.refusal, library.read_revision) == ("", held.revision)
            assert json.loads(library.catalog_file.read_text())["generation"] == held.generation
            assert any(f"older than {held.generation}" in r.getMessage()
                       and r.levelno == logging.DEBUG for r in caplog.records)
            assert len(scans) == 1
            gateway.body = None
            gateway.publish("review")
            await library.refresh()
        finally:
            await library.close()
        assert [i.id for i in library.catalog.items] == [DECK, PLAN, "@nerve/review"]
        assert library.catalog.generation == held.generation + 1 and len(scans) == 2

    @pytest.mark.asyncio
    async def test_a_process_does_not_apply_an_older_document_over_a_newer_one(
        self, gateway, tmp_path, db, monkeypatch, bypass_auth,
    ):
        """The gateway process and a command beside it share catalog.json
        and the skills index. The command holds an older document and reads
        a replica that is newer than its own document and older than the
        saved one: it takes the saved document, so the index, the Skills
        answer of the gateway process and the next start have the newest
        one."""
        from nerve.skills.library import LibrarySource
        from nerve.skills.manager import SkillManager
        from tests.test_skill_library_report import _client

        state = tmp_path / "library"
        (tmp_path / "ws" / "skills").mkdir(parents=True)

        def reader():
            library = gateway.library(state)
            mgr = SkillManager(tmp_path / "ws", db, sources=[LibrarySource(library)])

            async def scan():
                await mgr.discover()
                return True

            library._on_change = scan
            return library, mgr

        gateway.publish("deck")
        command, _ = reader()
        daemon, daemon_mgr = reader()
        try:
            await command.refresh()
            gateway.publish("plan")
            middle = json.dumps(gateway.document()).encode()
            gateway.publish("review")
            await daemon.refresh()
            newest = daemon.catalog.generation
            gateway.body = middle
            await command.refresh()
            assert command.catalog.generation == newest
        finally:
            await command.close()
            await daemon.close()
        assert json.loads((state / "catalog.json").read_text())["generation"] == newest
        async with _client(daemon_mgr, db, monkeypatch, bypass_auth) as http:
            listed = (await http.get("/api/skills")).json()["skills"]
        assert [(s["id"], s["failed"]) for s in listed if s["source"] == "library"] == [
            (DECK, False), (PLAN, False), ("@nerve/review", False),
        ]
        restarted = gateway.library(state)
        restarted.load()
        assert restarted.catalog.generation == newest
        assert [i.id for i in restarted.catalog.items] == [DECK, PLAN, "@nerve/review"]

    @pytest.mark.asyncio
    async def test_a_saved_document_that_cannot_be_read_is_not_replaced(self, gateway, tmp_path):
        """A read error of catalog.json other than a missing file keeps the
        write pending: a later read writes it, after the check."""
        state = tmp_path / "library"
        gateway.publish("deck")
        command = gateway.library(state)
        daemon = gateway.library(state)
        try:
            await command.refresh()
            gateway.publish("plan")
            middle = json.dumps(gateway.document()).encode()
            gateway.publish("review")
            await daemon.refresh()
            newest = daemon.catalog.generation
            gateway.body = middle
            (state / "catalog.json").chmod(0)
            try:
                await command.refresh()
            finally:
                (state / "catalog.json").chmod(0o600)
            assert json.loads((state / "catalog.json").read_text())["generation"] == newest
            gateway.body = None
            await command.refresh()
        finally:
            await command.close()
            await daemon.close()
        assert json.loads((state / "catalog.json").read_text())["generation"] == newest

    def test_two_processes_that_save_at_once_keep_the_newer_generation(
        self, gateway, tmp_path, monkeypatch,
    ):
        """Another process (a command beside the gateway) has passed its
        check and waits before its rename, with the lock. This process finds
        the lock held, tries again, and saves after the other rename, with
        the check after it: the newer document stays."""
        import fcntl
        import os
        import stat
        import subprocess
        import sys
        import threading
        import time

        from nerve.skills import library as library_module

        state = tmp_path / "library"
        gateway.publish("deck")
        older = gateway.document()
        gateway.publish("plan")
        newer = gateway.document()
        assert newer["generation"] > older["generation"]
        older_file = tmp_path / "older.json"
        older_file.write_text(json.dumps(older), encoding="utf-8")
        command = subprocess.Popen(
            [sys.executable, "-c", _SAVE_AND_WAIT, BASE, str(state), str(older_file)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
            env={**os.environ, "PYTHONPATH": str(Path(__file__).parent.parent)},
        )
        try:
            assert command.stdout.readline().strip() == "checked"
            tries = []
            real_flock = fcntl.flock

            def flock(fd, operation):
                tries.append(operation)
                return real_flock(fd, operation)

            monkeypatch.setattr(fcntl, "flock", flock)
            # Enough tries for a slow machine; the bound has its own test.
            monkeypatch.setattr(library_module, "CATALOG_LOCK_ATTEMPTS", 300)
            daemon = gateway.library(state)
            saver = threading.Thread(target=daemon._save, args=(newer,))
            saver.start()
            deadline = time.monotonic() + 10
            while len(tries) < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
            # The lock of the other process stopped the first try.
            assert len(tries) >= 2
            command.stdin.write("\n")
            command.stdin.flush()
            assert command.wait(10) == 0
            saver.join(10)
            assert not saver.is_alive()
        finally:
            if command.poll() is None:
                command.kill()
                command.wait()
        assert json.loads((state / "catalog.json").read_text())["generation"] == newer["generation"]
        assert stat.S_IMODE(os.stat(state / "catalog.lock").st_mode) == 0o600

    @pytest.mark.asyncio
    async def test_a_held_lock_leaves_the_save_to_the_next_read(self, gateway, tmp_path, monkeypatch):
        """Another process holds the lock (it is stopped): the save gives up
        after its tries, the read ends, and the next read saves."""
        import fcntl
        import os
        import time

        from nerve.skills import library as library_module

        monkeypatch.setattr(library_module, "CATALOG_LOCK_RETRY_SECONDS", 0.01)
        state = tmp_path / "library"
        state.mkdir()
        gateway.publish("deck")
        library = gateway.library(state)
        # A lock on another open file of catalog.lock, as another process
        # holds it.
        holder = os.open(state / "catalog.lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(holder, fcntl.LOCK_EX)
            started = time.monotonic()
            # A save that waits for the lock without bound fails here.
            await asyncio.wait_for(library.refresh(), 10)
            assert time.monotonic() - started < 5
            assert library.catalog is not None
            assert not (state / "catalog.json").exists()
        finally:
            os.close(holder)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert json.loads((state / "catalog.json").read_text())["generation"] == gateway.generation

# --- The write client ---------------------------------------------------------


class TestWriteClient:
    @pytest.mark.asyncio
    async def test_install_and_remove(self, gateway, tmp_path):
        """Each write names the person, has the media type and no body, and
        its answer is the document that Nerve takes: the archive comes in,
        the scan runs, and catalog.json holds it."""
        digest = gateway.publish("deck", installed_by="available")
        scans = []

        async def scan():
            scans.append([i.id for i in library.catalog.items])
            return True

        library = gateway.library(tmp_path / "library", on_change=scan)
        try:
            await library.refresh()
            assert library.catalog.items == () and scans == [[]]
            installed = await library.install(DECK, PRINCIPAL)
            assert installed is library.catalog
            assert [i.installed_by for i in installed.items] == ["agent"]
            assert library.cached(digest) and scans == [[], [DECK]]
            assert json.loads(library.catalog_file.read_text())["generation"] == 2
            removed = await library.remove(DECK, PRINCIPAL)
        finally:
            await library.close()
        assert removed.items == () and removed.generation == 3 and scans[-1] == []
        put, delete = _write_requests(gateway)
        for request, method in ((put, "PUT"), (delete, "DELETE")):
            assert request.method == method
            # The item id is the rest of the path, as it is.
            assert request.url.raw_path == b"/library/installs/@nerve/deck"
            assert request.headers.get_list("X-Nerve-Library-Principal") == [PRINCIPAL]
            assert request.headers["content-type"] == "application/json"
            assert request.content == b""
            assert "authorization" not in request.headers and "cookie" not in request.headers

    @pytest.mark.asyncio
    @pytest.mark.parametrize("write", [
        w for w in json.loads(EXAMPLE_WRITES.read_bytes()) if "/installs/" in w["target"]
    ], ids=lambda w: f'{w["method"]}-{w["status"]}-{w["reason"] or w["document"]}')
    async def test_the_writes_of_the_contract(self, gateway, tmp_path, write):
        """Each install and remove of writes.json: Nerve sends the request
        of the example, takes the document of a 200 answer, and gives the
        reason of a refusal."""
        gateway.body = (FIXTURES / "document.json").read_bytes()
        library = gateway.library(tmp_path / "library")
        item_id = write["target"].removeprefix("/library/installs/")
        action = library.install if write["method"] == "PUT" else library.remove
        try:
            await library.refresh()
            if not write["principal"]:
                # Nerve never sends a write without a person.
                with pytest.raises(LibraryWriteError) as caught:
                    await action(item_id, write["principal"])
                assert caught.value.reason == REASON_PRINCIPAL_REFUSED
                assert _write_requests(gateway) == []
                return
            if write["status"] == 200:
                answer = (FIXTURES / write["document"]).read_bytes()
            else:
                answer = json.dumps({"reason": write["reason"]}).encode()
            gateway.write_answer = (write["status"], answer)
            if write["status"] == 200:
                catalog = await action(item_id, write["principal"])
                assert catalog.generation == json.loads(answer)["generation"]
                assert catalog.revision == json.loads(answer)["revision"]
            else:
                with pytest.raises(LibraryWriteError) as caught:
                    await action(item_id, write["principal"])
                assert caught.value.reason == write["reason"]
        finally:
            await library.close()
        [request] = _write_requests(gateway)
        assert (request.method, request.url.raw_path.decode()) == (write["method"], write["target"])
        assert request.headers["X-Nerve-Library-Principal"] == write["principal"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("entry", json.loads(EXAMPLE_REASONS.read_bytes()), ids=lambda e: e["reason"])
    async def test_each_reason_of_the_contract(self, gateway, tmp_path, entry):
        """A reason of a write keeps its name; a reason of another route,
        or an unknown one, is library_unavailable, or agent_request_limit
        for a 429."""
        gateway.publish("deck", installed_by="available")
        gateway.write_answer = (entry["status"], json.dumps({"reason": entry["reason"]}).encode())
        library = gateway.library(tmp_path / "library")
        try:
            await library.refresh()
            with pytest.raises(LibraryWriteError) as caught:
                await library.install(DECK, PRINCIPAL)
        finally:
            await library.close()
        if entry["status"] == 404:
            # A 404 of a write route: the gateway offers no library.
            expected = REASON_NO_LIBRARY
        elif entry["reason"] in WRITE_REASONS:
            expected = entry["reason"]
        elif entry["status"] == 429:
            expected = REASON_AGENT_REQUEST_LIMIT
        else:
            expected = REASON_UNAVAILABLE
        assert caught.value.reason == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("status", "body", "reason"), [
        (404, b"", REASON_NO_LIBRARY),
        (404, b'{"reason": "not_installed"}', REASON_NO_LIBRARY),
        (409, b'{"reason": "later_reason"}', REASON_UNAVAILABLE),
        (409, b'{"reason": ["not_installed"]}', REASON_UNAVAILABLE),
        (409, b"[]", REASON_UNAVAILABLE),
        (409, b"not json", REASON_UNAVAILABLE),
        (409, b'{"reason": "not_installed", "x": "' + b"a" * 5000 + b'"}', REASON_UNAVAILABLE),
        (500, b"", REASON_UNAVAILABLE),
        (429, b"", REASON_AGENT_REQUEST_LIMIT),
        (200, b"not json", REASON_UNAVAILABLE),
        # A reason with another status than its own.
        (503, b'{"reason": "not_installed"}', REASON_UNAVAILABLE),
        (409, b'{"reason": "write_rate_limited"}', REASON_UNAVAILABLE),
        (429, b'{"reason": "not_installed"}', REASON_AGENT_REQUEST_LIMIT),
        (200, b'{"schemaVersion": 2}', REASON_UNAVAILABLE),
    ])
    async def test_an_answer_that_nerve_does_not_take(self, gateway, tmp_path, status, body, reason):
        """The catalog stays. A document that is not valid is a refusal of
        the report."""
        gateway.publish("deck", installed_by="available")
        gateway.write_answer = (status, body)
        library = gateway.library(tmp_path / "library")
        try:
            await library.refresh()
            held = library.catalog
            with pytest.raises(LibraryWriteError) as caught:
                await library.install(DECK, PRINCIPAL)
        finally:
            await library.close()
        assert caught.value.reason == reason
        assert library.catalog is held
        # Only a 200 answer has a document, which Nerve refuses.
        assert (library.refusal != "") == (status == 200)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [httpx.ConnectError("refused"), httpx.ReadTimeout("slow")])
    async def test_a_write_without_an_answer(self, gateway, tmp_path, error):
        gateway.publish("deck", installed_by="available")
        gateway.write_error = error
        library = gateway.library(tmp_path / "library")
        try:
            await library.refresh()
            with pytest.raises(LibraryWriteError) as caught:
                await library.install(DECK, PRINCIPAL)
        finally:
            await library.close()
        assert caught.value.reason == REASON_UNAVAILABLE

    @pytest.mark.asyncio
    async def test_a_write_answer_with_a_lower_generation_keeps_the_held_document(
        self, gateway, tmp_path,
    ):
        gateway.publish("deck", installed_by="available")
        gateway.generation = 10
        library = gateway.library(tmp_path / "library")
        try:
            await library.refresh()
            held = library.catalog
            gateway.generation = 4
            assert await library.install(DECK, PRINCIPAL) is held
        finally:
            await library.close()
        assert library.catalog.items == ()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("item_id", "principal", "reason"), [
        ("@other/deck", PRINCIPAL, "invalid_request"),
        ("@nerve/deck/../x", PRINCIPAL, "invalid_request"),
        ("@org/deck/../x", PRINCIPAL, "invalid_request"),
        ("@org/" + "a" * 65, PRINCIPAL, "invalid_request"),
        (DECK, "", REASON_PRINCIPAL_REFUSED),
        (DECK, PRINCIPAL.upper(), REASON_PRINCIPAL_REFUSED),
        (DECK, "00000000-0000-0000-0000-000000000000", REASON_PRINCIPAL_REFUSED),
        (DECK, "system", REASON_PRINCIPAL_REFUSED),
    ])
    async def test_nerve_sends_no_write_that_breaks_a_rule(
        self, gateway, tmp_path, item_id, principal, reason,
    ):
        library = gateway.library(tmp_path / "library")
        try:
            with pytest.raises(LibraryWriteError) as caught:
                await library.install(item_id, principal)
        finally:
            await library.close()
        assert caught.value.reason == reason
        assert gateway.requests == []

    def test_a_principal(self):
        assert is_principal(PRINCIPAL) and is_principal(TEST_ACTOR.actor_id)
        assert not is_principal(None) and not is_principal(PRINCIPAL + " ")




# --- The rebuild rule -------------------------------------------------------


class TestEngine:
    @pytest.mark.asyncio
    async def test_a_tag_change_builds_no_client_again(self, tmp_path, db, gateway, external, unlocked):
        gateway.publish("deck")
        async with _running(tmp_path, db, gateway) as (engine, _):
            generation = engine._library_generation
            revision = engine._library.catalog.revision
            gateway.items[DECK]["tags"] = ["slides"]
            gateway.generation += 1
            await engine._refresh_library()
            assert engine._library.catalog.revision != revision
            assert engine._library_generation == generation

            gateway.items[DECK]["description"] = "New text."
            await engine._refresh_library()
            assert engine._library_generation == generation + 1



    @pytest.mark.asyncio
    async def test_a_required_change_of_a_skill_that_is_off_builds_clients_again(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        """A person turned the skill off. Required turns it on, so the
        prompt lists it; back to default turns it off again. Each change
        builds live clients again."""
        gateway.publish("deck", installed_by="default")
        await db.update_skill_enabled(DECK, False)
        async with _running(tmp_path, db, gateway) as (engine, backend):
            await _session(engine, db, "s1")
            assert "`@nerve/deck`" not in backend.specs[-1].system_prompt
            generation = engine._library_generation
            gateway.items[DECK]["availability"] = "required"
            await engine._refresh_library()
            assert engine._library_generation == generation + 1
            await _session(engine, db, "s2")
            assert "`@nerve/deck`" in backend.specs[-1].system_prompt
            gateway.items[DECK]["availability"] = "default"
            await engine._refresh_library()
            assert engine._library_generation == generation + 2
            await _session(engine, db, "s3")
            assert "`@nerve/deck`" not in backend.specs[-1].system_prompt

    @pytest.mark.asyncio
    async def test_a_required_change_after_a_live_toggle_reaches_the_same_conversation(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """A running engine: a person turns a default skill off on the
        Skills API, a conversation starts without it, the organization
        makes the same release required, and the next safe turn of the same
        conversation has the skill."""
        from tests.test_skill_library import _RebuildBackend

        gateway.publish("deck", installed_by="default")
        engine, _ = _engine(tmp_path, db, gateway)
        backend = engine._backends["codex"] = _RebuildBackend(engine)
        await _initialize(engine)
        try:
            async with _api(engine, db, monkeypatch, bypass_auth) as http:
                off = await http.patch(f"/api/skills/{DECK}/toggle", json={"enabled": False})
            assert off.status_code == 200
            await _session(engine, db, "chat")
            assert "`@nerve/deck`" not in backend.specs[-1].system_prompt
            gateway.items[DECK]["availability"] = "required"
            await engine._refresh_library()
            await engine._get_or_create_client("chat", "web", None)
            assert len(backend.specs) == 2
            assert "`@nerve/deck`" in backend.specs[-1].system_prompt
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_a_person_starts_a_skill_that_came_during_the_conversation(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        """The message with the skill is the turn that gives the conversation
        the skill. A message for the running turn does not get it."""
        from nerve.agent.skill_command import SkillCommandError
        from tests.test_skill_library import _RebuildBackend

        engine, _ = _engine(tmp_path, db, gateway)
        backend = engine._backends["codex"] = _RebuildBackend(engine)
        await _initialize(engine)
        try:
            await _session(engine, db, "chat")
            gateway.publish("deck", installed_by="required")
            await engine._refresh_library()
            with (
                patch.object(engine.sessions, "is_running", return_value=True),
                pytest.raises(SkillCommandError, match="Try again on the next turn"),
            ):
                await engine.skill_command_note("chat", DECK)
            assert "Use deck 1." in await engine.skill_command_note("chat", DECK)

            await engine._get_or_create_client("chat", "web", None)
            assert len(backend.specs) == 2
            assert engine.session_skill_set("chat").get(DECK) is not None
            assert "Use deck 1." in await engine.skill_command_note("chat", DECK)
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_skills_sync_reaches_the_next_safe_turn_of_a_conversation(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """An archive that another process fetched comes into the scan
        through Skills Sync; the next safe turn of an existing conversation
        builds its client again with the skill."""
        from tests.test_skill_library import _RebuildBackend

        digest = gateway.publish("deck", installed_by="required")
        gateway.blob_status[digest.removeprefix("sha256:")] = 503
        engine, _ = _engine(tmp_path, db, gateway)
        backend = engine._backends["codex"] = _RebuildBackend(engine)
        await _initialize(engine)
        try:
            await _session(engine, db, "chat")
            assert "`@nerve/deck`" not in backend.specs[-1].system_prompt
            other = gateway.library(engine.library.state_dir)
            await asyncio.to_thread(other._unpack, digest, gateway.blobs[digest.removeprefix("sha256:")])
            # No read before the next turn: the rebuild comes from the Sync.
            monkeypatch.setattr(engine, "_refresh_library", _no_read)
            async with _api(engine, db, monkeypatch, bypass_auth) as http:
                assert (await http.post("/api/skills/sync")).status_code == 200
            await engine._get_or_create_client("chat", "web", None)
            assert len(backend.specs) == 2
            assert "`@nerve/deck`" in backend.specs[-1].system_prompt
        finally:
            await engine.shutdown()



    @pytest.mark.asyncio
    async def test_an_installed_by_change_alone_builds_no_client_again(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "console"
        async with _running(tmp_path, db, gateway) as (engine, _):
            generation = engine._library_generation
            gateway.items[DECK]["availability"] = "default"
            await engine._refresh_library()
            assert engine._library.catalog.item(DECK).installed_by == "default"
            assert engine._library_generation == generation
            gateway.items[DECK]["availability"] = "available"
            gateway.installs[DECK] = "agent"
            await engine._refresh_library()
            assert engine._library.catalog.item(DECK).installed_by == "agent"
            assert engine._library_generation == generation
            del gateway.installs[DECK]
            await engine._refresh_library()
            assert engine._library.catalog.item(DECK) is None
            assert engine._library_generation == generation + 1


# --- The routes -------------------------------------------------------------


SYSTEM_ACTOR = Actor(actor_id="00000000-0000-4000-8000-0000000005e5", kind="system")


class TestInstallRemove:
    @pytest.mark.asyncio
    async def test_install_then_remove(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The gateway gets each write in the name of the person of the
        request. The answer is the new document: the skill is in the index
        and in the set of a new session at once, with no read after it."""
        gateway.publish("deck", installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, backend), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            reads = len(_document_requests(gateway))
            added = await http.put(f"/api/skills/library/installs/{DECK}")
            assert added.status_code == 200, added.text
            assert added.json() == {"id": DECK, "installed_by": "agent", "enabled": True}
            assert gateway.installs == {DECK: "agent"}
            assert len(_document_requests(gateway)) == reads
            listed = (await http.get("/api/skills")).json()
            assert [(s["id"], s["installed_by"]) for s in listed["skills"] if s["source"] == "library"] == [
                (DECK, "agent"),
            ]
            assert listed["library"] == {
                "offered": True, "changes_allowed": True,
                "managed_by": {"name": "Example Corp", "url": CONSOLE_URL}, "suspended": [],
            }
            await _session(engine, db, "s1")
            assert "`@nerve/deck`" in backend.specs[-1].system_prompt

            removed = await http.delete(f"/api/skills/library/installs/{DECK}")
            assert removed.status_code == 200, removed.text
            assert removed.json() == {"id": DECK, "installed_by": None, "enabled": None}
            assert gateway.installs == {}
            assert DECK not in engine._skill_manager.session_skill_set().skills
            await _session(engine, db, "s2")
            assert "`@nerve/deck`" not in backend.specs[-1].system_prompt
        principals = [r.headers["X-Nerve-Library-Principal"] for r in _write_requests(gateway)]
        assert principals == [TEST_ACTOR.actor_id] * 2

    @pytest.mark.asyncio
    async def test_install_turns_the_skill_on_and_remove_keeps_the_choice(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        gateway.publish("deck", installed_by="available")
        await db.update_skill_enabled(DECK, False)
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            added = await http.put(f"/api/skills/library/installs/{DECK}")
            assert added.json()["enabled"] is True
            assert (await db.get_skill_row(DECK))["enabled"]
            off = await http.patch(f"/api/skills/{DECK}/toggle", json={"enabled": False})
            assert off.status_code == 200
            assert (await http.delete(f"/api/skills/library/installs/{DECK}")).status_code == 200
        assert await db.get_skill_preferences() == {DECK: False}

    @pytest.mark.asyncio
    async def test_remove_of_a_console_install(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "console"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            assert engine.library.catalog.item(DECK).installed_by == "console"
            removed = await http.delete(f"/api/skills/library/installs/{DECK}")
        assert removed.status_code == 200
        assert removed.json()["installed_by"] is None and gateway.installs == {}

    @pytest.mark.asyncio
    async def test_a_remove_that_is_done_already_reads_again(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The console removed the install after the last read: the gateway
        answers not_installed. The remove is done; Nerve reads the document
        again, and the page gets no error."""
        gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            del gateway.installs[DECK]
            gateway.generation += 1
            gateway.requests.clear()
            removed = await http.delete(f"/api/skills/library/installs/{DECK}")
            assert engine.library.catalog.item(DECK) is None
        assert removed.status_code == 200
        assert removed.json() == {"id": DECK, "installed_by": None, "enabled": None}
        assert _paths_without_report(gateway) == [f"/library/installs/{DECK}", "/library"]

    @pytest.mark.asyncio
    async def test_an_older_read_after_a_write_does_not_roll_it_back(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """Another replica of the gateway still serves the document from
        before the install."""
        gateway.publish("deck", installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            before = json.dumps(gateway.document()).encode()
            assert (await http.put(f"/api/skills/library/installs/{DECK}")).status_code == 200
            gateway.body = before
            await engine._refresh_library()
            assert engine.library.catalog.item(DECK).installed_by == "agent"
            assert DECK in engine._skill_manager.session_skill_set().skills

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("status", "reason", "code"), [
        (403, "principal_refused", "not_allowed"),
        (409, "item_not_available", "not_offered"),
        (409, "library_limit_exceeded", "too_many_skills"),
        (409, "item_required", "item_required"),
        (429, "write_rate_limited", "rate_limited"),
        (429, "agent_request_limit", "rate_limited"),
        (400, "invalid_request", "library_unavailable"),
        (503, "library_unavailable", "library_unavailable"),
        (409, "later_reason", "library_unavailable"),
        (404, "", "no_library"),
    ])
    async def test_each_reason_becomes_an_error_of_nerve(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
        status, reason, code,
    ):
        """The page gets Nerve's code and sentence, never the body of the
        gateway, and never 401. The skills do not change."""
        from nerve.gateway.routes.skills_library import WRITE_ERRORS

        gateway.publish("deck", installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            held = engine.library.catalog
            gateway.write_answer = (status, json.dumps({"reason": reason, "requestId": "r-1"}).encode())
            answer = await http.put(f"/api/skills/library/installs/{DECK}")
            assert engine.library.catalog is held
        detail = answer.json()["detail"]
        expected = next(entry for entry in WRITE_ERRORS.values() if entry[1] == code)
        assert (answer.status_code, detail["code"]) == (expected[0], code)
        assert set(detail) == {"code", "message"} and answer.status_code != 401
        assert reason not in detail["message"] or not reason
        assert "r-1" not in answer.text
        assert ("retry-after" in answer.headers) == (code == "rate_limited")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("header", "seconds"), [
        ("7", "7"), ("60", "60"), ("900", "60"), ("0", "1"), ("", "1"), ("soon", "1"), ("1.5", "1"),
    ])
    async def test_a_limited_write_gives_the_wait_of_the_gateway(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth, header, seconds,
    ):
        gateway.publish("deck", installed_by="available")
        gateway.write_answer = (429, b'{"reason": "write_rate_limited"}')
        gateway.write_headers = {"Retry-After": header} if header else {}
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.put(f"/api/skills/library/installs/{DECK}")
        assert (answer.status_code, answer.headers["retry-after"]) == (429, seconds)

    @pytest.mark.asyncio
    async def test_a_remove_with_a_mismatched_reason_is_an_error(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """not_installed with another status than 409 is no done remove."""
        gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.write_answer = (503, b'{"reason": "not_installed"}')
            answer = await http.delete(f"/api/skills/library/installs/{DECK}")
            assert engine.library.catalog.item(DECK).installed_by == "agent"
        assert (answer.status_code, answer.json()["detail"]["code"]) == (502, "library_unavailable")

    @pytest.mark.asyncio
    async def test_an_install_that_nerve_cannot_turn_on(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The install is done, and the write of the choice fails: the page
        gets a distinct error, and the same add again turns the skill on."""
        gateway.publish("deck", installed_by="available")
        await db.update_skill_enabled(DECK, False)
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            real = db.update_skill_enabled

            async def full_disk(*_args):
                raise OSError("disk full")

            db.update_skill_enabled = full_disk
            failed = await http.put(f"/api/skills/library/installs/{DECK}")
            db.update_skill_enabled = real
            assert gateway.installs == {DECK: "agent"}
            assert engine.library.catalog.item(DECK).installed_by == "agent"
            assert await db.get_skill_preferences() == {DECK: False}
            again = await http.put(f"/api/skills/library/installs/{DECK}")
        detail = failed.json()["detail"]
        assert (failed.status_code, detail["code"]) == (500, "installed_not_on")
        assert "installed" in detail["message"]
        assert again.json() == {"id": DECK, "installed_by": "agent", "enabled": True}
        assert await db.get_skill_preferences() == {DECK: True}

    def test_the_status_of_each_reason_is_the_one_of_the_contract(self):
        from nerve.skills.library import WRITE_REASON_STATUS

        statuses = {e["reason"]: e["status"] for e in json.loads(EXAMPLE_REASONS.read_bytes())}
        assert {reason: statuses[reason] for reason in WRITE_REASON_STATUS} == WRITE_REASON_STATUS

    def test_every_reason_of_a_write_has_an_error_of_nerve(self):
        from nerve.gateway.routes.skills_library import WRITE_ERRORS

        assert set(WRITE_ERRORS) == WRITE_REASONS | {REASON_NO_LIBRARY, REASON_NOT_TURNED_ON}

    @pytest.mark.asyncio
    async def test_a_lost_answer(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The control plane took the install, but its answer did not
        arrive: the page gets an error, and the next read shows the
        install."""
        gateway.publish("deck", installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.write_error = httpx.ReadError("lost")
            gateway.installs[DECK] = "agent"
            gateway.generation += 1
            answer = await http.put(f"/api/skills/library/installs/{DECK}")
            assert (answer.status_code, answer.json()["detail"]["code"]) == (502, "library_unavailable")
            assert engine.library.catalog.item(DECK) is None
            await engine._refresh_library()
            assert engine.library.catalog.item(DECK).installed_by == "agent"

    @pytest.mark.asyncio
    async def test_a_locked_instance_refuses_install_and_remove(
        self, tmp_path, db, gateway, external, monkeypatch, bypass_auth,
    ):
        """The control plane state applies while Nerve is locked: the
        installed item stays. Nerve's write routes refuse."""
        gateway.publish("deck", installed_by="available")
        gateway.publish("plan", installed_by="available")
        gateway.installs[PLAN] = "agent"
        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            assert PLAN in engine._skill_manager.session_skill_set().skills
            added = await http.put(f"/api/skills/library/installs/{DECK}")
            removed = await http.delete(f"/api/skills/library/installs/{PLAN}")
            listed = (await http.get("/api/skills")).json()
        assert (added.status_code, removed.status_code) == (403, 403)
        assert "lockdown" in added.json()["detail"]
        assert _write_requests(gateway) == []
        assert listed["library"]["changes_allowed"] is False
        assert gateway.installs == {PLAN: "agent"}

    @pytest.mark.asyncio
    async def test_a_system_actor_cannot_write(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch,
    ):
        """A system or MCP token names no person: Nerve sends no write."""
        from nerve.gateway.auth import require_auth

        def as_system(app):
            app.dependency_overrides[require_auth] = lambda: SYSTEM_ACTOR
            return app

        gateway.publish("deck", installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, as_system) as http:
            added = await http.put(f"/api/skills/library/installs/{DECK}")
            removed = await http.delete(f"/api/skills/library/installs/{DECK}")
        for answer in (added, removed):
            assert (answer.status_code, answer.json()["detail"]["code"]) == (403, "not_a_person")
        assert _write_requests(gateway) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("item_id", ["@other/deck", "@nerve/Deck", "@org/Deck", "deck", "@nerve/deck/x", "@org/deck/x"])
    async def test_an_id_that_is_not_an_item_id(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth, item_id,
    ):
        gateway.publish("deck")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answers = [
                await http.put(f"/api/skills/library/installs/{item_id}"),
                await http.delete(f"/api/skills/library/installs/{item_id}"),
            ]
        assert [(a.status_code, a.json()["detail"]["code"]) for a in answers] == [
            (400, "invalid_item_id")] * 2
        assert _write_requests(gateway) == []

    @pytest.mark.asyncio
    async def test_without_a_library(self, tmp_path, db, monkeypatch, bypass_auth, unlocked):
        from nerve.skills.manager import SkillManager
        from tests.test_skill_library_report import _client

        (tmp_path / "ws" / "skills").mkdir(parents=True)
        mgr = SkillManager(tmp_path / "ws", db)
        async with _client(mgr, db, monkeypatch, bypass_auth) as http:
            listed = (await http.get("/api/skills")).json()
            answers = [
                await http.get("/api/skills/library/browse"),
                await http.get(f"/api/skills/library/items/{DECK}"),
                await http.put(f"/api/skills/library/installs/{DECK}"),
                await http.delete(f"/api/skills/library/installs/{DECK}"),
                # An id of the organization gets the same answer.
                await http.get("/api/skills/library/items/@org/deck"),
                await http.put("/api/skills/library/installs/@org/deck"),
                await http.put("/api/skills/library/pins/@org/deck?version=1&digest=sha256:" + "a" * 64),
            ]
        # The answer of a Nerve without a library.
        assert listed == {"skills": []}
        assert [(a.status_code, a.json()["detail"]["code"]) for a in answers] == [
            (404, "no_library")] * 7


class TestNoLibraryDocument:
    @pytest.mark.asyncio
    async def test_no_route_reads_or_changes_anything(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """A gateway that offers no library (404 on /library): every
        library route answers no_library, and nothing changes."""
        gateway.status = 404
        await db.update_skill_enabled(PLAN, False)
        await db.update_skill_enabled(DECK, False)
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            assert engine.library_browser is not None and engine.library.catalog is None
            gateway.requests.clear()
            answers = [
                await http.put(f"/api/skills/library/installs/{DECK}"),
                await http.delete(f"/api/skills/library/installs/{PLAN}"),
                await http.get("/api/skills/library/browse"),
                await http.get(f"/api/skills/library/items/{DECK}"),
            ]
            preferences = db.get_skill_preferences

            async def no_read():
                raise AssertionError("the list reads no preference without a library document")

            db.get_skill_preferences = no_read
            listed = (await http.get("/api/skills")).json()
            db.get_skill_preferences = preferences
        assert [(a.status_code, a.json()["detail"]["code"]) for a in answers] == [
            (404, "no_library")] * 4
        # The answer of a Nerve without a library.
        assert listed == {"skills": []}
        assert gateway.requests == []
        assert await db.get_skill_preferences() == {PLAN: False, DECK: False}


class TestWorkspaceSkillNamedLibrary:
    @pytest.mark.asyncio
    async def test_its_routes_are_not_the_library_routes(self, tmp_path, db, monkeypatch, bypass_auth, unlocked):
        """``/api/skills/library`` is the detail of a workspace skill with
        the id ``library``; the library routes have a further segment."""
        from tests.test_skill_library_report import _client
        from nerve.skills.manager import SkillManager

        folder = tmp_path / "ws" / "skills" / "library"
        folder.mkdir(parents=True)
        (folder / "SKILL.md").write_text("---\nname: library\ndescription: Shelves.\n---\nBody.\n")
        mgr = SkillManager(tmp_path / "ws", db)
        await mgr.discover()
        async with _client(mgr, db, monkeypatch, bypass_auth) as http:
            detail = await http.get("/api/skills/library")
            toggled = await http.patch("/api/skills/library/toggle", json={"enabled": False})
            usage = await http.get("/api/skills/library/usage")
            deleted = await http.delete("/api/skills/library")
        assert detail.status_code == 200
        assert (detail.json()["id"], detail.json()["source"], detail.json()["description"]) == (
            "library", "workspace", "Shelves.",
        )
        assert toggled.json() == {"id": "library", "enabled": False}
        assert usage.status_code == 200
        assert deleted.json() == {"id": "library", "deleted": True}
        assert not folder.exists()


class TestFailed:
    @pytest.mark.asyncio
    async def test_an_item_whose_archive_failed_is_listed_as_failed(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        digest = gateway.publish("deck", installed_by="required")
        gateway.blob_status[digest.removeprefix("sha256:")] = 404
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            [deck] = (await http.get("/api/skills")).json()["skills"]
        assert (deck["id"], deck["source"], deck["failed"], deck["installed_by"]) == (
            DECK, "library", True, "required",
        )
        assert (deck["enabled"], deck["locked"], deck["name"]) == (True, True, "Catalog deck")


class TestBrowse:
    @pytest.mark.asyncio
    async def test_results_say_how_each_item_is_in_the_set(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        gateway.publish("deck", installed_by="default", tags=["slides"])
        gateway.publish("plan", installed_by="available", tags=["slides", "testing"])
        gateway.publish("review", installed_by="available")
        gateway.installs["@nerve/review"] = "console"
        gateway.publish("unused", installed_by="available")
        gateway.agents = {DECK: 3}
        gateway.installs[PLAN] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get("/api/skills/library/browse")
            filtered = await http.get("/api/skills/library/browse", params={"tags": "slides", "q": "pl"})
        assert answer.status_code == 200
        body = answer.json()
        assert [(i["id"], i["installed_by"], i["agents"]) for i in body["items"]] == [
            (DECK, "default", 3),
            (PLAN, "agent", 0),
            ("@nerve/review", "console", 0),
            ("@nerve/unused", None, 0),
        ]
        assert body["tags"] == [{"tag": "slides", "count": 2}, {"tag": "testing", "count": 1}]
        assert (body["total"], body["page"], body["pages"]) == (4, 1, 1)
        assert set(body["items"][0]) == {
            "id", "kind", "name", "description", "tags", "availability", "version", "digest",
            "size", "agents", "installed_by",
        }
        [request] = [r for r in gateway.requests if r.url.path == "/library/browse"][1:]
        assert parse_qs(request.url.query.decode()) == {"q": ["pl"], "tags": ["slides"]}
        assert [i["id"] for i in filtered.json()["items"]] == [PLAN]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("params", [
        {"q": "x" * 129},
        {"q": "a\x07b"},
        {"q": "a b c d e f g h i"},
        {"tags": "a,b,c,d,e,f"},
        {"tags": "a,a"},
        {"tags": "Tag"},
        {"tags": "a,,b"},
        {"page": "0"},
        {"page": "x"},
        {"page": "-1"},
        {"page": "1001"},
        {"page": ""},
        {"page": "01"},
        {"page": "+1"},
        {"page": "1" * 5000},
        {"page": "１"},
        [("q", "a"), ("q", "b")],
        [("tags", "a"), ("tags", "b")],
        [("page", "1"), ("page", "1")],
        [("other", "a"), ("other", "b")],
        [("q", "a"), ("id", "@nerve/x"), ("id", "@nerve/y")],
    ])
    async def test_a_query_that_is_not_valid(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth, params,
    ):
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get("/api/skills/library/browse", params=params)
        assert answer.status_code == 400
        assert answer.json()["detail"]["code"] == "invalid_request"
        assert not [r for r in gateway.requests if r.url.path == "/library/browse"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("status", "body", "headers", "error", "expected"), [
        (404, b'{"reason":"not_found","requestId":"r-1"}', {}, None, (404, "no_library")),
        (429, b'{"reason":"browse_rate_limited","requestId":"r-1"}', {"Retry-After": "1"}, None,
         (429, "rate_limited")),
        (400, b'{"reason":"invalid_request","requestId":"r-1"}', {}, None, (400, "invalid_request")),
        (503, b'{"reason":"unavailable","requestId":"r-1"}', {}, None, (502, "library_unavailable")),
        (401, b'{"reason":"unauthorized","requestId":"r-1"}', {}, None, (502, "library_unavailable")),
        (500, b"<html>", {}, None, (502, "library_unavailable")),
        (200, b'{"schemaVersion": 2}', {}, None, (502, "library_unavailable")),
        (200, b"not json", {}, None, (502, "library_unavailable")),
        (200, b"[" * 100_000 + b"]" * 100_000, {}, None, (502, "library_unavailable")),
        (200, b"{}", {"Content-Encoding": "gzip"}, None, (502, "library_unavailable")),
        (200, None, {}, httpx.ConnectError("refused"), (502, "library_unavailable")),
    ])
    async def test_a_gateway_failure_becomes_an_error_of_nerve(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
        status, body, headers, error, expected,
    ):
        gateway.browse_status, gateway.browse_body = status, body
        gateway.browse_headers, gateway.browse_error = headers, error
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get("/api/skills/library/browse")
        assert (answer.status_code, answer.json()["detail"]["code"]) == expected
        # No body of the gateway reaches the browser.
        assert set(answer.json()) == {"detail"}
        assert set(answer.json()["detail"]) == {"code", "message"}
        assert "requestId" not in answer.text and "reason" not in answer.text
        if expected[0] == 429:
            assert answer.headers["Retry-After"] == "1"

    @pytest.mark.asyncio
    async def test_a_slow_gateway(self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth):
        monkeypatch.setattr(browse_module, "FETCH_TIMEOUT_SECONDS", 0.05)
        gateway.browse_delay = 1.0
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get("/api/skills/library/browse")
        assert (answer.status_code, answer.json()["detail"]["code"]) == (502, "library_unavailable")


class TestDetail:
    @pytest.mark.asyncio
    async def test_an_item_that_is_not_in_the_set(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        files = {"SKILL.md": "---\nname: x\n---\nPlan it.\n", "references/b/c.md": "C.", "references/a.md": "A."}
        digest = gateway.publish("plan", files, installed_by="available", tags=["testing"])
        gateway.agents = {PLAN: 2}
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get(f"/api/skills/library/items/{PLAN}")
            assert answer.status_code == 200
            assert engine._library.cached(digest)
            # One browse request with id gives the digest and the offer.
            [lookup] = [r for r in gateway.requests if r.url.path == "/library/browse"]
            assert parse_qs(lookup.url.query.decode()) == {"id": [PLAN]}
            # A second read asks for the offer again, and takes the files
            # from the cache.
            gateway.requests.clear()
            again = await http.get(f"/api/skills/library/items/{PLAN}")
            assert _paths_without_report(gateway) == ["/library/browse"]
            # When the organization stops offering the item, the cached
            # files are not shown.
            gateway.items[PLAN]["availability"] = "not_available"
            gone = await http.get(f"/api/skills/library/items/{PLAN}")
            assert engine._library.cached(digest)
        body = answer.json()
        assert (body["id"], body["name"], body["version"], body["digest"], body["tags"]) == (
            PLAN, "Catalog plan", 1, digest, ["testing"],
        )
        assert (body["installed_by"], body["agents"]) == (None, 2)
        assert body["files"] == [
            {"path": "SKILL.md", "content": files["SKILL.md"]},
            {"path": "references/a.md", "content": "A."},
            {"path": "references/b/c.md", "content": "C."},
        ]
        assert again.json() == body
        assert (gone.status_code, gone.json()["detail"]["code"]) == (404, "not_found")

    @pytest.mark.asyncio
    async def test_a_failed_archive_that_the_detail_fetches_is_scanned(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        digest = gateway.publish("deck")
        gateway.blob_status[digest.removeprefix("sha256:")] = 503
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            [deck] = (await http.get("/api/skills")).json()["skills"]
            assert deck["failed"] is True
            generation = engine._library_generation
            gateway.blob_status.clear()
            detail = await http.get(f"/api/skills/library/items/{DECK}")
            assert detail.status_code == 200
            # An unchanged document read changes nothing more.
            await engine._refresh_library()
            [deck] = (await http.get("/api/skills")).json()["skills"]
            assert deck["failed"] is False
            assert DECK in engine._skill_manager.session_skill_set().skills
            assert engine._library_generation == generation + 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("recovery", ["next detail", "next read"])
    async def test_a_scan_that_failed_after_the_detail_fetch_runs_again(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth, recovery,
    ):
        digest = gateway.publish("deck")
        gateway.blob_status[digest.removeprefix("sha256:")] = 503
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.blob_status.clear()
            mgr = engine._skill_manager
            real = mgr.discover
            failures = [RuntimeError("database is locked")]

            async def flaky():
                if failures:
                    raise failures.pop()
                return await real()

            monkeypatch.setattr(mgr, "discover", flaky)
            assert (await http.get(f"/api/skills/library/items/{DECK}")).status_code == 200
            assert engine._library.cached(digest)
            assert DECK not in mgr.session_skill_set().skills
            if recovery == "next detail":
                await http.get(f"/api/skills/library/items/{DECK}")
            else:
                await engine._refresh_library()
            assert DECK in mgr.session_skill_set().skills

    @pytest.mark.asyncio
    async def test_an_archive_that_another_process_cached_reaches_a_new_conversation(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        """The fetch of the daemon fails; a one-shot process fills the
        cache; the next read, with no detail request, scans, and a new
        conversation has the skill."""
        digest = gateway.publish("deck", installed_by="required")
        gateway.blob_status[digest.removeprefix("sha256:")] = 503
        async with _running(tmp_path, db, gateway) as (engine, backend):
            await _session(engine, db, "s1")
            assert "`@nerve/deck`" not in backend.specs[-1].system_prompt
            hexdigest = digest.removeprefix("sha256:")
            other = gateway.library(engine.library.state_dir)
            await asyncio.to_thread(other._unpack, digest, gateway.blobs[hexdigest])
            await engine._refresh_library()
            await _session(engine, db, "s2")
            assert "`@nerve/deck`" in backend.specs[-1].system_prompt
            assert gateway.paths().count(f"/library/blobs/{hexdigest}") >= 1

    @pytest.mark.asyncio
    async def test_a_failed_index_write_keeps_the_scan_due(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The scan after the detail fetch cannot write the index row of
        the item once: the scan stays due, and the next read writes it."""
        digest = gateway.publish("deck")
        gateway.blob_status[digest.removeprefix("sha256:")] = 503
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.blob_status.clear()
            real = db.upsert_skill
            failures = [RuntimeError("database is locked")]

            async def flaky(skill_id, *args, **kwargs):
                if skill_id == DECK and failures:
                    raise failures.pop()
                return await real(skill_id, *args, **kwargs)

            monkeypatch.setattr(db, "upsert_skill", flaky)
            assert (await http.get(f"/api/skills/library/items/{DECK}")).status_code == 200
            assert await db.get_skill_row(DECK) is None
            assert engine.library._scan_due
            [deck] = (await http.get("/api/skills")).json()["skills"]
            assert deck["failed"] is True
            await engine._refresh_library()
            assert await db.get_skill_row(DECK) is not None
            assert not engine.library._scan_due
            [deck] = (await http.get("/api/skills")).json()["skills"]
            assert deck["failed"] is False

    @pytest.mark.asyncio
    async def test_a_failed_index_write_of_skills_sync_is_written_at_the_next_read(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """Skills Sync cannot write the index row of a cached library item:
        the next read of the same document scans again and writes it."""
        gateway.publish("deck")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            await db.delete_skill_row(DECK)
            real = db.upsert_skill
            failures = [RuntimeError("database is locked")]

            async def flaky(skill_id, *args, **kwargs):
                if skill_id == DECK and failures:
                    raise failures.pop()
                return await real(skill_id, *args, **kwargs)

            monkeypatch.setattr(db, "upsert_skill", flaky)
            assert (await http.post("/api/skills/sync")).status_code == 200
            assert await db.get_skill_row(DECK) is None
            [deck] = (await http.get("/api/skills")).json()["skills"]
            assert deck["failed"] is True
            await engine._refresh_library()
            assert await db.get_skill_row(DECK) is not None
            assert engine._skill_manager.read_only_index_complete
            [deck] = (await http.get("/api/skills")).json()["skills"]
            assert deck["failed"] is False

    @pytest.mark.asyncio
    async def test_a_skills_sync_that_stops_after_a_failed_index_write(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch,
    ):
        """The index row of a library item fails, and then the removal of a
        stale row fails too, so the scan stops with an error. The next read
        of the same document writes the row."""
        gateway.publish("deck")
        async with _running(tmp_path, db, gateway) as (engine, _):
            await db.delete_skill_row(DECK)
            await db.upsert_skill(skill_id="gone", name="gone", description="", version="1.0.0")
            real_upsert, real_delete = db.upsert_skill, db.delete_skill_row

            async def failing_upsert(skill_id, *args, **kwargs):
                if skill_id == DECK:
                    raise RuntimeError("database is locked")
                return await real_upsert(skill_id, *args, **kwargs)

            async def failing_delete(skill_id):
                raise RuntimeError("database is locked")

            monkeypatch.setattr(db, "upsert_skill", failing_upsert)
            monkeypatch.setattr(db, "delete_skill_row", failing_delete)
            with pytest.raises(RuntimeError):
                await engine._skill_manager.discover()
            assert not engine._skill_manager.read_only_index_complete
            monkeypatch.setattr(db, "upsert_skill", real_upsert)
            monkeypatch.setattr(db, "delete_skill_row", real_delete)
            await engine._refresh_library()
            assert await db.get_skill_row(DECK) is not None
            assert await db.get_skill_row("gone") is None
            assert engine._skill_manager.read_only_index_complete

    @pytest.mark.asyncio
    async def test_a_scan_of_a_read_waits_for_the_scan_of_skills_sync(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch,
    ):
        """Skills Sync is inside its scan (its index row of the item failed)
        when a library read asks for a scan. The second scan starts only
        after the first ends, and it writes the row."""
        gateway.publish("deck")
        async with _running(tmp_path, db, gateway) as (engine, _):
            await db.delete_skill_row(DECK)
            events: list[str] = []
            real_upsert, real_list = db.upsert_skill, db.list_skills
            failures = [RuntimeError("database is locked")]
            in_list = asyncio.Event()
            go_on = asyncio.Event()

            async def upsert(skill_id, *args, **kwargs):
                events.append(f"upsert {skill_id}")
                if skill_id == DECK and failures:
                    raise failures.pop()
                return await real_upsert(skill_id, *args, **kwargs)

            async def list_skills(*args, **kwargs):
                events.append("list")
                if not go_on.is_set():
                    in_list.set()
                    await go_on.wait()
                return await real_list(*args, **kwargs)

            monkeypatch.setattr(db, "upsert_skill", upsert)
            monkeypatch.setattr(db, "list_skills", list_skills)
            sync = asyncio.create_task(engine._skill_manager.discover())
            await asyncio.wait_for(in_list.wait(), 5)
            read = asyncio.create_task(engine._refresh_library())
            await asyncio.sleep(0.2)
            # The read asked for a scan; it waits for the scan of Sync.
            assert not read.done()
            assert events == [f"upsert {DECK}", "list"]
            go_on.set()
            await asyncio.wait_for(sync, 5)
            await asyncio.wait_for(read, 5)
            assert events == [f"upsert {DECK}", "list", f"upsert {DECK}", "list"]
            assert await db.get_skill_row(DECK) is not None
            assert engine._skill_manager.read_only_index_complete

    @pytest.mark.asyncio
    async def test_an_archive_that_another_process_cached_is_scanned(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        digest = gateway.publish("deck")
        gateway.blob_status[digest.removeprefix("sha256:")] = 503
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            assert DECK not in engine._skill_manager.session_skill_set().skills
            # Another process (a one-shot command) puts the archive in the
            # shared cache.
            hexdigest = digest.removeprefix("sha256:")
            await asyncio.to_thread(engine._library._unpack, digest, gateway.blobs[hexdigest])
            detail = await http.get(f"/api/skills/library/items/{DECK}")
            assert detail.status_code == 200
            assert DECK in engine._skill_manager.session_skill_set().skills

    @pytest.mark.asyncio
    async def test_an_item_of_the_set(self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth):
        gateway.publish("deck")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.requests.clear()
            answer = await http.get(f"/api/skills/library/items/{DECK}")
        assert answer.json()["installed_by"] == "default"
        assert answer.json()["files"][0]["path"] == "SKILL.md"
        assert _paths_without_report(gateway) == []

    @pytest.mark.asyncio
    async def test_an_item_with_an_image(self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth):
        """The wide example: SKILL.md first, then each file in byte order of
        its path. A text file (also an SVG) has its text; the image has its
        size and no content."""
        wide = json.loads(WIDE_FILES.read_bytes())
        stored = _stored(wide)
        gateway.publish("plan", archive=WIDE_ARCHIVE.read_bytes(), installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get(f"/api/skills/library/items/{PLAN}")
        assert answer.status_code == 200
        assert answer.json()["files"] == [
            {"path": "SKILL.md", "content": stored["SKILL.md"].decode()},
            {"path": "assets/dot.png", "size": 70, "binary": True},
            {"path": "assets/logo.svg", "content": stored["assets/logo.svg"].decode()},
            {"path": "docs/a/b/c/deep.md", "content": "# Deep\n"},
            {"path": "guide.md", "content": "# Guide\n"},
        ]
        assert {f["path"] for f in answer.json()["files"]} == {f["path"] for f in wide["files"]}

    @pytest.mark.asyncio
    async def test_an_archive_that_is_not_the_item_is_refused(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        digest = gateway.publish("plan", installed_by="available")
        hexdigest = digest.removeprefix("sha256:")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.blob_body[hexdigest] = gateway.blobs[hexdigest][:-1] + b"x"
            changed = await http.get(f"/api/skills/library/items/{PLAN}")
            unsafe = _archive({"SKILL.md": "x", "scripts/run.sh": "rm"})
            gateway.blobs[hexdigest] = unsafe
            gateway.blob_body.clear()
            gateway.items[PLAN].update(digest=_digest(unsafe), size=len(unsafe))
            gateway.blobs[_digest(unsafe).removeprefix("sha256:")] = unsafe
            bad_entries = await http.get(f"/api/skills/library/items/{PLAN}")
            assert not engine._library.cached(_digest(unsafe))
        for answer in (changed, bad_entries):
            assert (answer.status_code, answer.json()["detail"]["code"]) == (502, "library_unavailable")
        assert not engine._library.cached(digest)

    @pytest.mark.asyncio
    async def test_an_item_that_the_library_does_not_offer(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        gateway.publish("plan", installed_by="available")
        gateway.items[PLAN]["availability"] = "not_available"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get(f"/api/skills/library/items/{PLAN}")
        assert (answer.status_code, answer.json()["detail"]["code"]) == (404, "not_found")
        [search] = [r for r in gateway.requests if r.url.path == "/library/browse"]
        assert parse_qs(search.url.query.decode()) == {"id": [PLAN]}


# --- The query and the answer ----------------------------------------------


class TestQuery:
    def test_the_words_of_a_text(self):
        assert query_words("Slide-deck, ÉTÉ 2026 a_b ½") == ["slide", "deck", "été", "2026", "a", "b"]

    def test_bounds_are_inclusive(self):
        assert check_query("x" * 128, "a,b,c,d,e", "1000") == BrowseQuery(
            q="x" * 128, tags=("a", "b", "c", "d", "e"), page=1000,
        )
        assert check_query("a b c d e f g h", None, None).page == 1
        assert check_query("é" * 64, None, None).q == "é" * 64
        with pytest.raises(BrowseError):
            check_query(None, None, "")
        with pytest.raises(BrowseError):
            check_query("é" * 65, None, None)

    def test_the_params(self):
        assert BrowseQuery().params() == {}
        assert BrowseQuery(q="x", tags=("a", "b"), page=2).params() == {
            "q": "x", "tags": "a,b", "page": "2",
        }
        assert BrowseQuery(id=PLAN).params() == {"id": PLAN}


class TestRawQuery:
    def test_a_form_encoded_query(self):
        assert parse_raw_query(b"q=slide+deck&tags=a%2Cb&page=2&q2=%40x") == {
            "q": ["slide deck"], "tags": ["a,b"], "page": ["2"], "q2": ["@x"],
        }
        assert parse_raw_query(b"q=&tags=") == {"q": [""], "tags": [""]}
        assert parse_raw_query(b"") == {}

    @pytest.mark.parametrize("raw", [
        b"q=a;b", b"q=%zz", b"q=%4", b"q=%ff", b"q=\xc3\xa9", b"q=" + b"a" * (16 * 1024),
    ])
    def test_a_query_that_is_not_form_encoded_or_too_long(self, raw):
        with pytest.raises(BrowseError) as caught:
            parse_raw_query(raw)
        assert caught.value.code == "invalid_request"

    def test_the_bound_is_inclusive(self):
        raw = b"q=" + b"a" * (16 * 1024 - 2)
        assert len(raw) == 16 * 1024
        values = parse_raw_query(raw)
        assert values == {"q": ["a" * (16 * 1024 - 2)]}
        with pytest.raises(BrowseError):
            parse_raw_query(raw + b"a")
        # The search text has its own bound.
        with pytest.raises(BrowseError):
            check_query(values["q"][0], None, None)

    @pytest.mark.asyncio
    async def test_the_route_refuses_them(self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth):
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            long = await http.get("/api/skills/library/browse?q=" + "a" * (16 * 1024))
            semicolon = await http.get("/api/skills/library/browse?q=a;b")
            bad_utf8 = await http.get("/api/skills/library/browse?q=%ff")
        for answer in (long, semicolon, bad_utf8):
            assert (answer.status_code, answer.json()["detail"]["code"]) == (400, "invalid_request")
        assert not [r for r in gateway.requests if r.url.path == "/library/browse"]

    @pytest.mark.asyncio
    async def test_an_unknown_parameter_once_is_not_sent(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get("/api/skills/library/browse?q=deck&other=1&id=%40nerve%2Fx")
        assert answer.status_code == 200
        [request] = [r for r in gateway.requests if r.url.path == "/library/browse"]
        assert parse_qs(request.url.query.decode()) == {"q": ["deck"]}

    def test_the_api_schema_has_the_parameters(self):
        from nerve.gateway import server

        schema = server.create_app().openapi()
        operation = schema["paths"]["/api/skills/library/browse"]["get"]
        assert sorted(p["name"] for p in operation["parameters"] if p["in"] == "query") == [
            "page", "q", "tags",
        ]

    def test_a_letter_whose_python_lowercase_is_longer_is_one_word(self):
        """Go's lowercase of U+0130 is one letter; Python's adds a combining
        dot, which is not a letter. The words are taken before it."""
        assert query_words("İstanbul") == ["i̇stanbul"]
        text = "İstanbul a b c d e f g"
        assert len(query_words(text)) == 8
        assert check_query(text, None, None).q == text


class TestParseBrowse:
    def test_the_contract_example(self):
        result = parse_browse(json.loads(EXAMPLE_BROWSE.read_bytes()))
        notes, handover, meetings = result.items
        assert (notes.id, notes.name, notes.tags, notes.version, notes.size, notes.agents) == (
            "@nerve/release-notes", "Release notes", ("engineering", "writing"), 3, 2048, 3,
        )
        assert notes.availability == "required"
        # An item of the organization, in the search order of the gateway.
        assert (handover.id, handover.name, handover.availability, handover.agents) == (
            "@org/handover-notes", "Handover notes", "available", 2,
        )
        assert (meetings.id, meetings.tags, meetings.availability, meetings.agents) == (
            "@nerve/meeting-notes", ("meetings", "writing"), "available", 1,
        )
        assert result.tags == (("writing", 3), ("engineering", 1), ("meetings", 1), ("support", 1))
        assert (result.total, result.page, result.pages) == (3, 1, 1)

    def test_an_organization_offers_at_most_2000_items(self):
        """1000 items of the platform and 1000 of the organization."""
        answer = {"schemaVersion": 2, "items": [], "tags": [], "total": 2000, "page": 41, "pages": 40}
        assert parse_browse(answer).total == 2000
        from nerve.skills.library import LibraryError

        answer.update(total=2001, page=42, pages=41)
        with pytest.raises(LibraryError):
            parse_browse(answer)

    @pytest.mark.parametrize("change", [
        lambda d: d.update(schemaVersion=1),
        lambda d: d.update(schemaVersion=3),
        lambda d: d.pop("items"),
        lambda d: d.update(items=[d["items"][0]] * 2),
        lambda d: d.update(items=[dict(d["items"][0], id=f"@nerve/s{i}") for i in range(51)]),
        lambda d: d["items"][0].pop("agents"),
        lambda d: d["items"][0].update(agents=-1),
        lambda d: d["items"][0].update(agents=True),
        lambda d: d["items"][0].update(id="deck"),
        # Another scope than the library's.
        lambda d: d["items"][0].update(id="@other/release-notes"),
        lambda d: d["items"][0].update(tags=["b", "a"]),
        lambda d: d["items"][0].update(digest="sha256:x"),
        lambda d: d["items"][0].update(size=0),
        # A version is a JSON integer from 1 to 2147483647, not a bool.
        lambda d: d["items"][0].pop("version"),
        lambda d: d["items"][0].update(version="3"),
        lambda d: d["items"][0].update(version=3.0),
        lambda d: d["items"][0].update(version=True),
        lambda d: d["items"][0].update(version=0),
        lambda d: d["items"][0].update(version=2**31),
        lambda d: d["tags"][0].update(count=0),
        lambda d: d["tags"][0].update(tag="Bad"),
        lambda d: d.update(tags=[d["tags"][0]] * 2),
        lambda d: d.update(total=-1),
        lambda d: d.update(page=0),
        lambda d: d.update(pages=0),
        lambda d: d["items"][0].update(kind=7),
        lambda d: d.update(pages=2),
        lambda d: d.update(total=60),
        lambda d: d.update(total=1001, pages=21),
        lambda d: d.update(page=1001),
        lambda d: d.update(items=d["items"][:1]),
        lambda d: d.update(tags=list(reversed(d["tags"]))),
        lambda d: d.update(tags=[d["tags"][0], d["tags"][2], d["tags"][1]]),
        lambda d: d.update(total=0, items=[], tags=d["tags"][:1]),
        # The sum of the counts is above total * 5.
        lambda d: d.update(tags=[{"tag": t, "count": 2} for t in ("a", "b", "c", "d", "e", "writing")]
                           + [{"tag": "meetings", "count": 1}, {"tag": "release", "count": 1}]),
        # A tag of an item that the tag counts do not have.
        lambda d: d.update(tags=[t for t in d["tags"] if t["tag"] != "meetings"]),
        # A count below the number of items of the page that have the tag.
        lambda d: d.update(tags=[dict(t, count=1) if t["tag"] == "writing" else t for t in d["tags"]]),
        # Also for a result that Nerve leaves out.
        lambda d: (d["items"][1].update(kind="job-template", tags=["other"])),
        lambda d: d["items"][0].update(kind=""),
        lambda d: d["items"][0].update(availability=None),
        lambda d: d["items"][0].update(agents=-1),
        lambda d: d["items"][0].pop("agents"),
        lambda d: d.update(total=1),
        lambda d: d["tags"][0].update(count=4),
        lambda d: d.update(page=2),
    ])
    def test_an_answer_that_is_not_valid(self, change):
        from nerve.skills.library import LibraryError

        answer = json.loads(EXAMPLE_BROWSE.read_bytes())
        change(answer)
        with pytest.raises(LibraryError):
            parse_browse(answer)


class TestLeftOut:
    @pytest.mark.parametrize("change", [
        {"kind": "job-template"},
        {"availability": "not_available"},
        {"availability": "pinned"},
    ])
    def test_an_unknown_kind_or_availability_leaves_the_result_out(self, change):
        answer = json.loads(EXAMPLE_BROWSE.read_bytes())
        answer["items"][0].update(change)
        result = parse_browse(answer)
        assert [item.id for item in result.items] == ["@org/handover-notes", "@nerve/meeting-notes"]
        assert result.total == 3

    def test_a_nesting_that_is_too_deep_is_not_json(self):
        from nerve.skills.library import LibraryError, _decode_json

        with pytest.raises(LibraryError):
            _decode_json(b"[" * 100_000 + b"]" * 100_000)

    def test_unknown_members_are_ignored(self):
        answer = json.loads(EXAMPLE_BROWSE.read_bytes())
        answer["agentCounts"] = False
        answer["items"][0]["popularity"] = 7
        assert parse_browse(answer) == parse_browse(json.loads(EXAMPLE_BROWSE.read_bytes()))

    def test_an_empty_page_above_pages(self):
        answer = json.loads(EXAMPLE_BROWSE.read_bytes())
        answer.update(items=[], page=3)
        assert parse_browse(answer).items == ()

    @pytest.mark.asyncio
    async def test_a_result_that_is_left_out_is_not_shown(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        gateway.publish("plan", installed_by="available")
        gateway.publish("prompt", installed_by="available", kind="prompt")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            listed = await http.get("/api/skills/library/browse")
            detail = await http.get("/api/skills/library/items/@nerve/prompt")
        assert [i["id"] for i in listed.json()["items"]] == [PLAN]
        assert (detail.status_code, detail.json()["detail"]["code"]) == (404, "not_found")

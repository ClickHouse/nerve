"""Pins, offers and own copies of library skills (nerve.skills.library,
nerve.gateway.routes.skills_library, nerve.skills.manager).

The gateway is the fake of ``tests/test_skill_library_browse.py`` with the
pin routes. It decides each pin as the control plane does: a pin is in
effect while its release is not withdrawn and the item is not Required;
then the document serves the pinned release and offers a higher current
release in ``latest``. Nerve stores no pin.
"""

from __future__ import annotations

import json
import os
from urllib.parse import parse_qs

import httpx
import pytest
import yaml

import nerve.config as cfg
from nerve.config import LockdownError, NerveConfig
from nerve.identity import Actor
from nerve.skills.library import (
    REASON_INVALID_REQUEST,
    LibraryWriteError,
    parse_library,
)
from nerve.skills.manager import SkillCopyError, SkillManager
from tests.conftest import TEST_ACTOR
from tests.test_skill_library import (
    DECK, FIXTURES, GIF89, PNG, PRINCIPAL, WEBP, WIDE_ARCHIVE, WIDE_FILES, _stored,
)
from tests.test_skill_library_browse import (
    BrowsingGateway,
    _api,
    _paths_without_report,
    _running,
)

EXAMPLE_WRITES = FIXTURES / "writes.json"
PINS = "/library/pins/"
RELEASE_FIELDS = ("version", "digest", "size", "name", "description")
SYSTEM_ACTOR = Actor(actor_id="00000000-0000-4000-8000-0000000005e5", kind="system")


class PinningGateway(BrowsingGateway):
    """The fake gateway with ``PUT`` and ``DELETE /library/pins/<id>``.

    ``releases`` holds each release of an item (id to version number to the
    release), ``withdrawn`` the withdrawn (id, version) pairs, and ``pins``
    the pins of the agent (id to version). A remove of the install removes
    the pin too. A publish and a withdrawal raise the generation, as each
    change of a document does."""

    def __init__(self):
        super().__init__()
        self.releases: dict[str, dict[int, dict]] = {}
        self.withdrawn: set[tuple[str, int]] = set()
        self.pins: dict[str, int] = {}

    def publish(self, slug, files=None, *, description=None, **kwargs) -> str:
        digest = super().publish(slug, files, **kwargs)
        item = self.items[f"@{kwargs.get('scope', 'nerve')}/{slug}"]
        if description is not None:
            item["description"] = description
        self.releases.setdefault(item["id"], {})[item["version"]] = {
            key: item[key] for key in RELEASE_FIELDS
        }
        self.generation += 1
        return digest

    def withdraw(self, item_id: str, version: int) -> None:
        self.withdrawn.add((item_id, version))
        self.generation += 1

    def _served(self, item: dict) -> dict:
        version = self.pins.get(item["id"])
        if version is None:
            return item
        reason = (
            "required" if item["availability"] == "required"
            else "withdrawn" if (item["id"], version) in self.withdrawn
            else ""
        )
        pin = {"version": version, "inEffect": not reason, "reason": reason}
        if reason:
            return {**item, "pin": pin}
        higher = item["version"] > version
        return {
            **item, **self.releases[item["id"]][version], "pin": pin,
            "latest": {key: item[key] for key in RELEASE_FIELDS} if higher else None,
        }

    def document(self) -> dict:
        current = self.items
        self._current = current
        self.items = {key: self._served(item) for key, item in current.items()}
        try:
            return super().document()
        finally:
            self.items = current

    def current_name(self, item_id: str, item: dict) -> str:
        # The current release, not the release of the pin.
        return self._current[item_id]["name"]

    def _write(self, request: httpx.Request) -> httpx.Response:
        answer = super()._write(request)
        item_id = request.url.path.removeprefix("/library/installs/")
        if answer.status_code == 200 and request.method == "DELETE" and item_id in self.pins:
            del self.pins[item_id]
            return httpx.Response(200, json=self.document())
        return answer

    def _pin_write(self, request: httpx.Request) -> httpx.Response:
        if self.write_error is not None:
            raise self.write_error
        if self.write_answer is not None:
            status, body = self.write_answer
            return httpx.Response(status, content=body)
        principal = request.headers.get("X-Nerve-Library-Principal")
        if (
            request.headers.get("Content-Type") != "application/json"
            or request.content or principal is None
        ):
            return httpx.Response(400, json={"reason": "invalid_request"})
        if principal in self.refused:
            return httpx.Response(403, json={"reason": "principal_refused"})
        item_id = request.url.path.removeprefix(PINS)
        item = self.items.get(item_id)
        if request.method == "PUT":
            if item is None or self.installed_by(item) is None:
                return httpx.Response(409, json={"reason": "item_not_available"})
            if item["availability"] == "required":
                return httpx.Response(409, json={"reason": "item_required"})
            query = parse_qs(request.url.query.decode())
            if query != {"digest": [item["digest"]], "version": [str(item["version"])]}:
                return httpx.Response(409, json={"reason": "release_changed"})
            if self.pins.get(item_id) != item["version"]:
                self.pins[item_id] = item["version"]
                self.generation += 1
        else:
            if item_id not in self.pins:
                return httpx.Response(409, json={"reason": "not_pinned"})
            del self.pins[item_id]
            self.generation += 1
        return httpx.Response(200, json=self.document())

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if not request.url.path.startswith(PINS):
            return await super().__call__(request)
        self.requests.append(request)
        return self._pin_write(request)

    def pin_writes(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path.startswith(PINS)]


@pytest.fixture
def gateway():
    return PinningGateway()


@pytest.fixture
def unlocked(monkeypatch):
    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))


@pytest.fixture
def external(monkeypatch):
    from nerve.gateway.auth import AUTH_MODE_ENV

    monkeypatch.setenv(AUTH_MODE_ENV, "external")


def _pin_path(item_id: str, version: int, digest: str) -> str:
    return f"/api/skills/library/pins/{item_id}?version={version}&digest={digest}"


def _skill_text(body: str, **frontmatter: str) -> str:
    return "---\n" + yaml.safe_dump(frontmatter) + "---\n\n" + body


# --- The write client ---------------------------------------------------------


class TestWriteClient:
    @pytest.mark.asyncio
    async def test_pin_and_follow(self, gateway, tmp_path):
        """A pin names the release that the person saw. Each answer is the
        document that Nerve takes: while the pin is in effect Nerve serves
        the pinned release, and the document offers the current one."""
        old = gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "console"
        library = gateway.library(tmp_path / "library")
        try:
            await library.refresh()
            pinned = await library.pin(DECK, 1, old, PRINCIPAL)
            item = pinned.item(DECK)
            assert (item.version, item.pin.version, item.pin.in_effect, item.latest) == (1, 1, True, None)
            new = gateway.publish("deck", {"SKILL.md": "New.\n"}, version=2, installed_by="available")
            await library.refresh()
            item = library.catalog.item(DECK)
            assert (item.version, item.digest) == (1, old)
            assert (item.latest.version, item.latest.digest) == (2, new)
            followed = await library.follow(DECK, PRINCIPAL)
            assert (followed.item(DECK).version, followed.item(DECK).pin) == (2, None)
            assert library.cached(new)
        finally:
            await library.close()
        put, delete = gateway.pin_writes()
        assert put.method == "PUT" and delete.method == "DELETE"
        assert put.url.raw_path.decode() == (
            f"/library/pins/{DECK}?digest={old.replace(':', '%3A')}&version=1"
        )
        assert delete.url.raw_path == f"/library/pins/{DECK}".encode()
        for request in (put, delete):
            assert request.headers.get_list("X-Nerve-Library-Principal") == [PRINCIPAL]
            assert request.headers["content-type"] == "application/json"
            assert request.content == b""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("write", [
        w for w in json.loads(EXAMPLE_WRITES.read_bytes()) if w["target"].startswith(PINS)
    ], ids=lambda w: f'{w["method"]}-{w["status"]}-{w["reason"] or w["document"]}')
    async def test_the_pin_writes_of_the_contract(self, gateway, tmp_path, write):
        """Each pin and follow of writes.json: Nerve sends the request of the
        example, takes the document of a 200 answer, and gives the reason of
        a refusal."""
        gateway.body = (FIXTURES / "document.json").read_bytes()
        library = gateway.library(tmp_path / "library")
        path, _, query = write["target"].partition("?")
        item_id = path.removeprefix(PINS)
        if write["method"] == "PUT":
            release = {k: v[0] for k, v in parse_qs(query).items()}
            version = int(release["version"])
            action = lambda: library.pin(item_id, version, release["digest"], write["principal"])  # noqa: E731
        else:
            action = lambda: library.follow(item_id, write["principal"])  # noqa: E731
        if write["status"] == 200:
            answer = (FIXTURES / write["document"]).read_bytes()
        else:
            answer = json.dumps({"reason": write["reason"]}).encode()
        gateway.write_answer = (write["status"], answer)
        try:
            await library.refresh()
            if write["status"] == 200:
                catalog = await action()
                assert catalog.generation == json.loads(answer)["generation"]
                assert catalog.revision == json.loads(answer)["revision"]
            else:
                with pytest.raises(LibraryWriteError) as caught:
                    await action()
                assert caught.value.reason == write["reason"]
        finally:
            await library.close()
        [request] = gateway.pin_writes()
        assert (request.method, request.url.raw_path.decode()) == (write["method"], write["target"])
        assert request.headers["X-Nerve-Library-Principal"] == write["principal"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("version", "digest"), [
        ("1", "sha256:" + "a" * 64),
        (True, "sha256:" + "a" * 64),
        (1.0, "sha256:" + "a" * 64),
        (0, "sha256:" + "a" * 64),
        (2**31, "sha256:" + "a" * 64),
        (1, "a" * 64),
        (1, "sha256:" + "A" * 64),
        (1, "sha256:" + "a" * 64 + "&x=1"),
        (None, None),
    ])
    async def test_nerve_sends_no_pin_of_a_release_that_is_not_valid(
        self, gateway, tmp_path, version, digest,
    ):
        library = gateway.library(tmp_path / "library")
        try:
            with pytest.raises(LibraryWriteError) as caught:
                await library.pin(DECK, version, digest, PRINCIPAL)
        finally:
            await library.close()
        assert caught.value.reason == REASON_INVALID_REQUEST
        assert gateway.requests == []


# --- The page routes ------------------------------------------------------------


class TestPinRoutes:
    @pytest.mark.asyncio
    async def test_pin_offer_update_and_follow(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The page pins the release that it shows, sees the newer version
        and its changes, updates, and follows updates again. Each answer is
        the document of the gateway; Nerve stores no pin."""
        old = gateway.publish(
            "deck", {"SKILL.md": "---\ntitle: Deck\n---\n\nUse it.\n\n--\n"}, installed_by="available",
        )
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, backend), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            pinned = await http.put(_pin_path(DECK, 1, old))
            assert pinned.status_code == 200, pinned.text
            assert pinned.json() == {"id": DECK, "installed_by": "agent", "enabled": True}
            assert gateway.pins == {DECK: 1}

            before = gateway.generation
            new = gateway.publish(
                "deck", {"SKILL.md": "Use it.\n\n++ more\n", "references/a.md": "# A\n"},
                version=2, installed_by="available", description="The new text.",
            )
            assert gateway.generation > before
            await engine._refresh_library()
            assert engine.library.catalog.generation == gateway.generation
            [row] = [s for s in (await http.get("/api/skills")).json()["skills"] if s["id"] == DECK]
            assert (row["version"], row["digest"]) == (1, old)
            assert row["pin"] == {"version": 1, "in_effect": True, "reason": ""}
            assert row["latest"] == {
                "version": 2, "digest": new, "name": "Catalog deck", "description": "The new text.",
            }
            detail = (await http.get(f"/api/skills/{DECK}")).json()
            assert (detail["version"], detail["digest"], detail["changes_allowed"]) == (1, old, True)
            assert detail["content"].startswith("Use it.")
            assert engine._skill_manager.session_skill_set().get(DECK).digest == old

            offer = (await http.get(f"/api/skills/library/offers/{DECK}")).json()
            assert offer["served"]["version"] == 1 and offer["latest"]["version"] == 2
            assert offer["latest"]["description"] == "The new text."
            skill_md, reference = offer["files"]
            assert (skill_md["path"], reference["path"]) == ("SKILL.md", "references/a.md")
            assert reference["status"] == "created" and reference["stats"] == {"additions": 1, "deletions": 0}
            # A removed "---" and a removed "--" line are lines of the diff.
            deleted = [
                line["content"] for hunk in skill_md["hunks"] for line in hunk["lines"]
                if line["type"] == "deletion"
            ]
            assert deleted == ["---", "title: Deck", "---", "", "--"]
            assert skill_md["stats"] == {"additions": 1, "deletions": 5}
            assert "markdown_content" not in skill_md

            updated = await http.put(_pin_path(DECK, 2, new))
            assert updated.status_code == 200, updated.text
            assert gateway.pins == {DECK: 2}
            assert engine.library.catalog.item(DECK).latest is None
            assert engine._skill_manager.session_skill_set().get(DECK).digest == new
            assert (await http.get(f"/api/skills/library/offers/{DECK}")).status_code == 404

            followed = await http.delete(f"/api/skills/library/pins/{DECK}")
            assert followed.status_code == 200, followed.text
            assert gateway.pins == {} and engine.library.catalog.item(DECK).pin is None
        principals = [r.headers["X-Nerve-Library-Principal"] for r in gateway.pin_writes()]
        assert principals == [TEST_ACTOR.actor_id] * 3

    @pytest.mark.asyncio
    async def test_release_changed_is_an_answer_for_the_page(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The library has another release since the page loaded."""
        old = gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "console"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.publish("deck", version=2, installed_by="available")
            answer = await http.put(_pin_path(DECK, 1, old))
        assert answer.status_code == 409
        assert answer.json()["detail"]["code"] == "release_changed"
        assert gateway.pins == {}

    @pytest.mark.asyncio
    async def test_follow_of_an_item_with_no_pin_is_done(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """Another person removed the pin after the last read: Nerve reads
        the document again, and the page gets no error."""
        digest = gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        gateway.pins[DECK] = 1
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            assert engine.library.catalog.item(DECK).pin is not None
            del gateway.pins[DECK]
            gateway.generation += 1
            gateway.requests.clear()
            answer = await http.delete(f"/api/skills/library/pins/{DECK}")
            assert engine.library.catalog.item(DECK).pin is None
        assert answer.status_code == 200, answer.text
        assert _paths_without_report(gateway) == [f"/library/pins/{DECK}", "/library"]
        assert engine.library.cached(digest)

    @pytest.mark.asyncio
    async def test_a_pin_that_is_not_in_effect(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The control plane keeps the pin row; the document serves the
        current release and says why the pin is not in effect."""
        gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        gateway.pins[DECK] = 1
        before = gateway.generation
        current = gateway.publish("deck", version=2, installed_by="available")
        assert gateway.generation > before
        before = gateway.generation
        gateway.withdraw(DECK, 1)
        assert gateway.generation > before
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            assert engine.library.catalog.generation == gateway.generation
            [row] = [s for s in (await http.get("/api/skills")).json()["skills"] if s["id"] == DECK]
            assert (row["version"], row["digest"], row["latest"]) == (2, current, None)
            assert row["pin"] == {"version": 1, "in_effect": False, "reason": "withdrawn"}
            before = engine.library.catalog.generation
            gateway.items[DECK]["availability"] = "required"
            gateway.generation += 1
            await engine._refresh_library()
            assert engine.library.catalog.generation == gateway.generation > before
            [row] = [s for s in (await http.get("/api/skills")).json()["skills"] if s["id"] == DECK]
        assert row["pin"] == {"version": 1, "in_effect": False, "reason": "required"}
        assert row["locked"] is True

    @pytest.mark.asyncio
    async def test_checks_before_a_write(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        digest = gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            # The version is the number in decimal digits, without a sign
            # or a leading zero, from 1 to 2147483647.
            bad_versions = ["1.0", "01", "+1", "-1", "0", "2147483648", "1e3", " 1", "%EF%BC%91", ""]
            answers = [
                await http.put(f"/api/skills/library/pins/{DECK}?version=1"),
                *[
                    await http.put(f"/api/skills/library/pins/{DECK}?version={version}&digest={digest}")
                    for version in bad_versions
                ],
                await http.put(_pin_path("@other/deck", 1, digest)),
            ]
            monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))
            locked = [
                await http.put(_pin_path(DECK, 1, digest)),
                await http.delete(f"/api/skills/library/pins/{DECK}"),
            ]
        assert [(a.status_code, a.json()["detail"]["code"]) for a in answers] == [
            *[(400, "invalid_release")] * (1 + len(bad_versions)), (400, "invalid_item_id"),
        ]
        assert [a.status_code for a in locked] == [403, 403]
        assert gateway.pin_writes() == []

    @pytest.mark.asyncio
    async def test_a_system_actor_cannot_pin(self, tmp_path, db, gateway, external, unlocked, monkeypatch):
        from nerve.gateway.auth import require_auth

        def as_system(app):
            app.dependency_overrides[require_auth] = lambda: SYSTEM_ACTOR
            return app

        digest = gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, as_system) as http:
            answers = [
                await http.put(_pin_path(DECK, 1, digest)),
                await http.delete(f"/api/skills/library/pins/{DECK}"),
                await http.post(f"/api/skills/library/copies/{DECK}?version=1&digest={digest}"),
            ]
        assert [(a.status_code, a.json()["detail"]["code"]) for a in answers] == [(403, "not_a_person")] * 3
        assert gateway.pin_writes() == []
        assert not (tmp_path / "ws" / "skills" / "deck").exists()

    @pytest.mark.asyncio
    async def test_no_offer(self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth):
        gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answers = [
                await http.get(f"/api/skills/library/offers/{DECK}"),
                await http.get("/api/skills/library/offers/@nerve/other"),
            ]
        assert [(a.status_code, a.json()["detail"]["code"]) for a in answers] == [(404, "no_offer")] * 2


    @pytest.mark.asyncio
    async def test_the_offer_of_a_release_with_images(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """An image has a diff with binary true and no lines: unchanged when
        its bytes are the same, else created, modified or deleted. An SVG is
        text and has its lines."""
        gateway.publish("deck", {
            "SKILL.md": "Use it.\n", "same.png": PNG, "changed.png": PNG, "removed.gif": GIF89,
            "logo.svg": "<svg/>\n",
        }, installed_by="available")
        gateway.installs[DECK] = "agent"
        gateway.pins[DECK] = 1
        gateway.publish("deck", {
            "SKILL.md": "Use it.\n", "same.png": PNG, "changed.png": PNG + b"\x00", "added.webp": WEBP,
            "logo.svg": '<svg width="2"/>\n',
        }, version=2, installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            answer = await http.get(f"/api/skills/library/offers/{DECK}")
        assert answer.status_code == 200, answer.text
        files = answer.json()["files"]
        assert [(f["path"], f["status"], f["binary"]) for f in files] == [
            ("SKILL.md", "unchanged", False),
            ("added.webp", "created", True),
            ("changed.png", "modified", True),
            ("logo.svg", "modified", False),
            ("removed.gif", "deleted", True),
            ("same.png", "unchanged", True),
        ]
        for diff in files:
            if diff["binary"]:
                assert (diff["hunks"], diff["patch"], diff["stats"], diff["truncated"]) == (
                    [], "", {"additions": 0, "deletions": 0}, False,
                )
        [svg] = [f for f in files if f["path"] == "logo.svg"]
        assert svg["stats"] == {"additions": 1, "deletions": 1} and svg["patch"]


# --- Own copy -------------------------------------------------------------------


class TestOwnCopy:
    @pytest.mark.asyncio
    async def test_own_copy(self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth):
        """The copy is a workspace skill with the files of the served
        release (the pinned one, not the newer one) and a frontmatter that
        Nerve writes from the document. The library skill is off, its
        install stays, and no request goes to the gateway."""
        digest = gateway.publish("deck", {
            "SKILL.md": _skill_text("    indented code\n\nUse the deck.\n", name="Other", **{"allowed-tools": "Bash"}),
            "references/a.md": "# A\n",
            "references/sub/b.md": "# B\n",
        }, installed_by="available", description="Build a deck.")
        gateway.installs[DECK] = "agent"
        gateway.pins[DECK] = 1
        gateway.publish("deck", {"SKILL.md": "Newer text.\n"}, version=2, installed_by="available")
        async with _running(tmp_path, db, gateway) as (engine, backend), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            gateway.requests.clear()
            answer = await http.post(f"/api/skills/library/copies/{DECK}?version=1&digest={digest}")
            assert answer.status_code == 200, answer.text
            assert answer.json() == {"id": DECK, "installed_by": "agent", "enabled": False, "copy_id": "deck"}
            # No write and no read. The report of the applied skills says
            # that the skill is off, as after any on or off choice.
            assert set(gateway.paths()) <= {"/library/applied"}
            listed = {s["id"]: s for s in (await http.get("/api/skills")).json()["skills"]}
            copy_detail = (await http.get("/api/skills/deck")).json()
        workspace = tmp_path / "ws"
        copy = workspace / "skills" / "deck"
        text = (copy / "SKILL.md").read_text(encoding="utf-8")
        frontmatter = yaml.safe_load(text.split("---\n")[1])
        # The version number as a quoted string, as a workspace skill has it.
        assert frontmatter == {"name": "Catalog deck", "description": "Build a deck.", "version": "1"}
        assert '\nversion: "1"\n' in text
        # The text after the frontmatter as it is, with its indented line.
        assert text.endswith("\n---\n\n    indented code\n\nUse the deck.\n")
        assert (copy / "references" / "a.md").read_text() == "# A\n"
        assert (copy / "references" / "sub" / "b.md").read_text() == "# B\n"
        assert os.access(copy / "SKILL.md", os.W_OK) and os.access(copy / "references" / "a.md", os.W_OK)
        assert [p.name for p in workspace.iterdir() if p.name.startswith(".skill-copy-")] == []
        assert listed["deck"]["source"] == "workspace" and listed["deck"]["enabled"]
        assert not listed[DECK]["enabled"] and listed[DECK]["installed_by"] == "agent"
        assert copy_detail["name"] == "Catalog deck"
        assert gateway.installs == {DECK: "agent"}

    @pytest.mark.asyncio
    async def test_the_copy_has_each_file_of_the_release_byte_for_byte(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The wide example: a file beside SKILL.md, a file 5 names deep, an
        SVG and an image. The Skills page lists them."""
        stored = _stored(json.loads(WIDE_FILES.read_bytes()))
        digest = gateway.publish("deck", archive=WIDE_ARCHIVE.read_bytes(), installed_by="available")
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            library_detail = (await http.get(f"/api/skills/{DECK}")).json()
            answer = await http.post(f"/api/skills/library/copies/{DECK}?version=1&digest={digest}")
            assert answer.status_code == 200, answer.text
            copy_detail = (await http.get("/api/skills/deck")).json()
        copy = tmp_path / "ws" / "skills" / "deck"
        copied = {
            p.relative_to(copy).as_posix(): p.read_bytes() for p in copy.rglob("*") if p.is_file()
        }
        others = {path: data for path, data in stored.items() if path != "SKILL.md"}
        assert {path: data for path, data in copied.items() if path != "SKILL.md"} == others
        assert sorted(others) == ["assets/dot.png", "assets/logo.svg", "docs/a/b/c/deep.md", "guide.md"]
        assert library_detail["files"] == copy_detail["files"] == sorted(others)
        assert library_detail["references"] == copy_detail["references"] == []

    @pytest.mark.asyncio
    async def test_an_item_that_becomes_required_during_the_copy(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The organization makes the item Required after the checks of the
        route and before the copy: the page gets 409 item_required, and
        nothing changes."""
        digest = gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            library = engine.library
            gateway.items[DECK]["availability"] = "required"
            gateway.generation += 1
            required = parse_library(gateway.document())
            cached = library.cached

            def required_now(item_digest):
                # The last check of the route before the copy.
                library.catalog = required
                return cached(item_digest)

            monkeypatch.setattr(library, "cached", required_now)
            choices = await db.get_skill_preferences()
            answer = await http.post(f"/api/skills/library/copies/{DECK}?version=1&digest={digest}")
            assert await db.get_skill_preferences() == choices
        assert (answer.status_code, answer.json()["detail"]["code"]) == (409, "item_required")
        assert not (tmp_path / "ws" / "skills" / "deck").exists()
        assert [p.name for p in (tmp_path / "ws").iterdir() if p.name.startswith(".skill-copy-")] == []

    @pytest.mark.asyncio
    async def test_refusals(self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth):
        old = gateway.publish("deck", installed_by="available")
        gateway.installs[DECK] = "agent"
        required = gateway.publish("plan", installed_by="required")
        skills = tmp_path / "ws" / "skills"
        async with _running(tmp_path, db, gateway) as (engine, _), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            (skills / "deck").mkdir(parents=True)
            exists = await http.post(f"/api/skills/library/copies/{DECK}?version=1&digest={old}")
            (skills / "deck").rmdir()
            new = gateway.publish("deck", version=2, installed_by="available")
            await engine._refresh_library()
            changed = await http.post(f"/api/skills/library/copies/{DECK}?version=1&digest={old}")
            stats = gateway.publish("stats", installed_by="default")
            await engine._refresh_library()
            answers = [
                await http.post(f"/api/skills/library/copies/@nerve/stats?version=1&digest={stats}"),
                await http.post(f"/api/skills/library/copies/@nerve/plan?version=1&digest={required}"),
                await http.post(f"/api/skills/library/copies/@nerve/other?version=1&digest={old}"),
                await http.post(f"/api/skills/library/copies/{DECK}?version=2"),
            ]
            monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))
            locked = await http.post(f"/api/skills/library/copies/{DECK}?version=2&digest={new}")
            enabled = [await engine._skill_manager.is_enabled(i) for i in (DECK, "@nerve/stats")]
        assert (exists.status_code, exists.json()["detail"]["code"]) == (409, "skill_exists")
        assert (changed.status_code, changed.json()["detail"]["code"]) == (409, "release_changed")
        assert [(a.status_code, a.json()["detail"]["code"]) for a in answers] == [
            # GET /api/skills/stats is the route of the usage stats.
            (422, "copy_not_possible"),
            (409, "item_required"), (404, "not_on_agent"), (400, "invalid_release"),
        ]
        assert locked.status_code == 403
        assert enabled == [True, True]
        assert not any((skills / name).exists() for name in ("deck", "plan", "stats"))
        assert [p.name for p in (tmp_path / "ws").iterdir() if p.name.startswith(".skill-copy-")] == []


class TestOrganizationItems:
    @pytest.mark.asyncio
    async def test_browse_install_pin_and_copy_an_item_of_the_organization(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """An ``@org`` item goes through the same routes as an ``@nerve``
        item. The own copy of ``@org/<slug>`` is the workspace skill
        ``<slug>``."""
        org = "@org/handover"
        gateway.publish("deck", installed_by="available")
        digest = gateway.publish("handover", {
            "SKILL.md": "Write the handover.\n", "references/a.md": "# A\n",
        }, installed_by="available", scope="org")
        async with _running(tmp_path, db, gateway) as (engine, backend), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            listed = (await http.get("/api/skills/library/browse")).json()
            detail = await http.get(f"/api/skills/library/items/{org}")
            installed = await http.put(f"/api/skills/library/installs/{org}")
            rows = {s["id"]: s for s in (await http.get("/api/skills")).json()["skills"]}
            pinned = await http.put(_pin_path(org, 1, digest))
            new = gateway.publish(
                "handover", {"SKILL.md": "Newer.\n"}, version=2, installed_by="available", scope="org",
            )
            await engine._refresh_library()
            offer = (await http.get(f"/api/skills/library/offers/{org}")).json()
            copied = await http.post(f"/api/skills/library/copies/{org}?version=1&digest={digest}")
            followed = await http.delete(f"/api/skills/library/pins/{org}")
            served = engine._skill_manager.session_skill_set().get(org)
            removed = await http.delete(f"/api/skills/library/installs/{org}")
        assert [i["id"] for i in listed["items"]] == [DECK, org]
        assert detail.status_code == 200, detail.text
        assert [f["path"] for f in detail.json()["files"]] == ["SKILL.md", "references/a.md"]
        assert installed.json() == {"id": org, "installed_by": "agent", "enabled": True}
        assert (rows[org]["source"], rows[org]["installed_by"], rows[org]["digest"]) == (
            "library", "agent", digest,
        )
        assert pinned.status_code == 200, pinned.text
        assert (offer["served"]["version"], offer["latest"]["digest"]) == (1, new)
        assert copied.status_code == 200, copied.text
        assert copied.json() == {"id": org, "installed_by": "agent", "enabled": False, "copy_id": "handover"}
        assert (tmp_path / "ws" / "skills" / "handover" / "references" / "a.md").read_text() == "# A\n"
        assert followed.status_code == 200 and served is not None and served.digest == new
        assert removed.json() == {"id": org, "installed_by": None, "enabled": None}
        writes = [
            (r.method, r.url.path) for r in gateway.requests
            if r.method != "GET" and r.url.path != "/library/applied"
        ]
        assert writes == [
            ("PUT", f"/library/installs/{org}"), ("PUT", f"/library/pins/{org}"),
            ("DELETE", f"/library/pins/{org}"), ("DELETE", f"/library/installs/{org}"),
        ]

    @pytest.mark.asyncio
    async def test_a_suspended_skill_has_a_notice(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The Skills page gets each suspended item with the reason of the
        organization. Nerve does not serve it, and the organization does
        not offer it."""
        org = "@org/handover"
        gateway.publish("handover", installed_by="default", scope="org")
        gateway.publish("deck", installed_by="available")
        gateway.suspended[org] = "The contacts are out of date."
        async with _running(tmp_path, db, gateway) as (engine, backend), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            listed = (await http.get("/api/skills")).json()
            detail = await http.get(f"/api/skills/{org}")
            item = await http.get(f"/api/skills/library/items/{org}")
            install = await http.put(f"/api/skills/library/installs/{org}")
            del gateway.suspended[org]
            await engine._refresh_library()
            resumed = (await http.get("/api/skills")).json()
        assert listed["library"]["suspended"] == [
            {"id": org, "name": "Catalog handover", "reason": "The contacts are out of date."},
        ]
        assert org not in {s["id"] for s in listed["skills"]}
        assert detail.status_code == 404
        assert (item.status_code, item.json()["detail"]["code"]) == (404, "not_found")
        assert (install.status_code, install.json()["detail"]["code"]) == (409, "not_offered")
        assert resumed["library"]["suspended"] == []
        assert org in {s["id"] for s in resumed["skills"]}


    @pytest.mark.asyncio
    async def test_a_suspended_pinned_skill_has_the_name_of_the_current_release(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        org = "@org/handover"
        gateway.publish("handover", installed_by="available", scope="org")
        gateway.installs[org] = "agent"
        gateway.pins[org] = 1
        gateway.publish("handover", version=2, installed_by="available", scope="org")
        gateway.items[org]["name"] = "Handover two"
        gateway.releases[org][2]["name"] = "Handover two"
        async with _running(tmp_path, db, gateway) as (engine, backend), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            [row] = [s for s in (await http.get("/api/skills")).json()["skills"] if s["id"] == org]
            gateway.suspended[org] = "Under review."
            await engine._refresh_library()
            listed = (await http.get("/api/skills")).json()
        assert (row["name"], row["latest"]["name"]) == ("Catalog handover", "Handover two")
        assert listed["library"]["suspended"] == [{"id": org, "name": "Handover two", "reason": "Under review."}]

    @pytest.mark.asyncio
    async def test_the_list_leaves_out_a_suspended_skill_before_the_scan(
        self, tmp_path, db, gateway, external, unlocked, monkeypatch, bypass_auth,
    ):
        """The index holds a skill until the scan after the read. The list
        shows a suspended skill only as suspended."""
        org = "@org/handover"
        gateway.publish("handover", installed_by="default", scope="org")
        async with _running(tmp_path, db, gateway) as (engine, backend), \
                _api(engine, db, monkeypatch, bypass_auth) as http:
            before = (await http.get("/api/skills")).json()
            gateway.suspended[org] = "Under review."
            engine.library._on_change = None
            await engine._refresh_library()
            indexed = await db.get_all_skills_with_stats()
            listed = (await http.get("/api/skills")).json()
        assert org in {s["id"] for s in before["skills"]}
        assert org in {s["id"] for s in indexed}
        assert org not in {s["id"] for s in listed["skills"]}
        assert [e["id"] for e in listed["library"]["suspended"]] == [org]


class TestMakeOwnCopy:
    """The local steps of an own copy in the skill manager."""

    @staticmethod
    def _release(tmp_path, text: str = "Body.\n"):
        source = tmp_path / "cache" / "abc"
        (source / "references").mkdir(parents=True)
        (source / "SKILL.md").write_text(text, encoding="utf-8")
        (source / "references" / "a.md").write_text("# A\n", encoding="utf-8")
        return source

    @pytest.mark.asyncio
    async def test_a_failed_off_step_removes_the_copy(self, tmp_path, db, unlocked, monkeypatch):
        mgr = SkillManager(tmp_path / "ws", db)
        source = self._release(tmp_path)

        async def broken(*_args, **_kwargs):
            raise OSError("database is locked")

        monkeypatch.setattr(db, "update_skill_enabled", broken)
        with pytest.raises(OSError):
            await mgr.make_own_copy(DECK, "deck", source, name="Deck", description="D.", version="1")
        assert list((tmp_path / "ws").iterdir()) == [tmp_path / "ws" / "skills"]
        assert list((tmp_path / "ws" / "skills").iterdir()) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("description", [
        "a --- b", "a----b", "First line\x85Second line.", "x\u2028y\u2029z", 'A "quoted" \\ text', "tab\tand\nline",
    ])
    async def test_every_description_reads_back(self, tmp_path, db, unlocked, description):
        """The workspace reader ends the frontmatter at the first "---", and
        YAML folds its line breaks: the copy writes each value as an escaped
        double-quoted scalar, so the scan reads back the value of the
        document."""
        mgr = SkillManager(tmp_path / "ws", db)
        await mgr.make_own_copy(
            DECK, "deck", self._release(tmp_path), name="Deck - code---review", description=description,
            version="1",
        )
        text = (tmp_path / "ws" / "skills" / "deck" / "SKILL.md").read_text(encoding="utf-8")
        assert text.count("---") == 2
        skills = await mgr.discover()
        [copy] = [skill for skill in skills if skill.id == "deck"]
        assert (copy.name, copy.description, copy.version) == ("Deck - code---review", description, "1")

    @pytest.mark.asyncio
    async def test_the_workspace_reader_is_unchanged(self, tmp_path, db, unlocked):
        """A workspace skill whose frontmatter closes with "--- # end
        metadata" keeps its settings."""
        folder = tmp_path / "ws" / "skills" / "quiet"
        folder.mkdir(parents=True)
        (folder / "SKILL.md").write_text(
            "---\nname: Quiet\ndescription: Not for the model.\n"
            "disable-model-invocation: true\n--- # end metadata\n\nBody.\n",
            encoding="utf-8",
        )
        [skill] = await SkillManager(tmp_path / "ws", db).discover()
        assert (skill.name, skill.model_invocable) == ("Quiet", False)

    @pytest.mark.asyncio
    async def test_a_frontmatter_that_does_not_read_back(self, tmp_path, db, unlocked, monkeypatch):
        from nerve.skills import manager as manager_module

        (tmp_path / "ws").mkdir()
        mgr = SkillManager(tmp_path / "ws", db)
        monkeypatch.setattr(manager_module, "_parse_skill_md", lambda raw: ({}, raw))
        with pytest.raises(SkillCopyError):
            await mgr.make_own_copy(
                DECK, "deck", self._release(tmp_path), name="Deck", description="D.", version="1",
            )
        assert not (tmp_path / "ws" / "skills" / "deck").exists()
        assert [p for p in (tmp_path / "ws").iterdir() if p.name.startswith(".")] == []

    @pytest.mark.asyncio
    async def test_skills_on_another_file_system(self, tmp_path, db, unlocked, monkeypatch):
        """The rename cannot put the copy in place in one step: nothing
        changes, and the error says why."""
        import errno

        mgr = SkillManager(tmp_path / "ws", db)

        def cross_device(_src, _dst):
            raise OSError(errno.EXDEV, "Invalid cross-device link")

        monkeypatch.setattr(os, "rename", cross_device)
        with pytest.raises(SkillCopyError, match="another file system"):
            await mgr.make_own_copy(
                DECK, "deck", self._release(tmp_path), name="Deck", description="D.", version="1",
            )
        assert list((tmp_path / "ws").iterdir()) == [tmp_path / "ws" / "skills"]
        assert list((tmp_path / "ws" / "skills").iterdir()) == []
        assert await mgr.is_enabled(DECK)

    @pytest.mark.asyncio
    async def test_a_locked_instance(self, tmp_path, db, monkeypatch):
        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))
        mgr = SkillManager(tmp_path / "ws", db)
        with pytest.raises(LockdownError):
            await mgr.make_own_copy(
                DECK, "deck", self._release(tmp_path), name="Deck", description="D.", version="1",
            )
        assert not (tmp_path / "ws" / "skills" / "deck").exists()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("source_text", "copy_text"), [
        # No frontmatter, CRLF: the frontmatter gets the line end of the file.
        (b"First line.\r\nSecond line.\r\n",
         b'---\r\nname: "Deck"\r\ndescription: "D."\r\nversion: "2"\r\n---\r\n\r\nFirst line.\r\nSecond line.\r\n'),
        # A frontmatter with CRLF: the text after it as it is.
        (b"---\r\nname: Other\r\n---\r\n\r\n    code\r\n",
         b'---\r\nname: "Deck"\r\ndescription: "D."\r\nversion: "2"\r\n---\r\n\r\n    code\r\n'),
        (b"---\nname: Other\n---\nBody.",
         b'---\nname: "Deck"\ndescription: "D."\nversion: "2"\n---\nBody.'),
    ])
    async def test_the_copy_keeps_the_line_ends(self, tmp_path, db, unlocked, source_text, copy_text):
        mgr = SkillManager(tmp_path / "ws", db)
        source = self._release(tmp_path)
        (source / "SKILL.md").write_bytes(source_text)
        await mgr.make_own_copy(DECK, "deck", source, name="Deck", description="D.", version="2")
        assert (tmp_path / "ws" / "skills" / "deck" / "SKILL.md").read_bytes() == copy_text

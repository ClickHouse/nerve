"""Skills from the library of the MCP gateway (nerve.skills.library).

The gateway is an httpx transport that serves ``/library``, the archives at
``/library/blobs/<hex>`` and an empty ``/catalog``. It builds each archive as
the control plane does: an uncompressed USTAR archive of regular files,
sorted by path, mode 0644, time 0, owner 0.
"""

from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import io
import json
import logging
import os
import stat
import tarfile
import threading
import time
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest
import pytest_asyncio

import nerve.config as cfg
from nerve.agent.backends import SystemEvent
from nerve.agent.engine import AgentEngine
from nerve.agent.tools.handlers.skills import (
    skill_get_handler,
    skill_list_handler,
    skill_read_reference_handler,
)
from nerve.config import LockdownError, NerveConfig
from nerve.gateway.auth import AUTH_MODE_ENV
from nerve.mcp_gateway import McpGatewayCatalog
from nerve.skills import library as library_module
from nerve.skills import manager as manager_module
from nerve.skills.library import (
    GatewayLibrary,
    LibraryError,
    LibrarySource,
    Pin,
    SUSPENDED_MESSAGE,
    Release,
    SuspendedItem,
    parse_library,
    unpack_archive,
)
from nerve.skills.library_files import (
    KIND_IMAGE,
    KIND_TEXT,
    content_problem,
    file_kind,
    path_allowed,
    wire_content,
)
from nerve.skills.manager import ReadOnlySkillError, RequiredSkillError, SkillManager
from tests.test_external_mode_mcp import _NoMemory
from tests.test_skill_sources import _RecordingBackend

BASE = "http://192.0.2.1:8080"
CONSOLE_URL = "https://console.example.com/tenants/00000000-0000-4000-8000-000000000001/library"
# The examples of the protocol contract of the control plane, as committed
# there: invented data only.
FIXTURES = Path(__file__).parent / "fixtures" / "library"
EXAMPLE = FIXTURES / "document.json"
EXAMPLE_EMPTY = FIXTURES / "document_empty.json"
EXAMPLE_ARCHIVE = FIXTURES / "archive.tar"
EXAMPLE_FILES = FIXTURES / "archive.json"
# A version with a file of each kind (README.md of the fixtures).
WIDE_ARCHIVE = FIXTURES / "archive_wide.tar"
WIDE_FILES = FIXTURES / "archive_wide.json"
DECK = "@nerve/deck"
READ_ONLY = "This skill is provided by your organization and cannot be changed here."


def _digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _skill_md(slug: str, version: int) -> str:
    return (
        f"---\nname: Front {slug}\ndescription: Frontmatter text of {slug}.\n"
        f"version: 9.9.9\n---\n\nUse {slug} {version}.\n"
    )


# Offsets in a USTAR header.
_CHECKSUM_FIELD = slice(148, 156)
_DEVICE_FIELDS = slice(329, 345)


def _archive(files: dict[str, str | bytes]) -> bytes:
    """An archive as the control plane builds it: USTAR headers of regular
    files in byte order of path, mode 0644, time 0, owner 0, then two zero
    blocks and no padding to a full record."""
    out = bytearray()
    for path in sorted(files, key=lambda p: p.encode()):
        content = files[path]
        data = content.encode("utf-8") if isinstance(content, str) else content
        info = tarfile.TarInfo(path)
        info.size = len(data)
        info.mode = 0o644
        info.mtime = 0
        header = bytearray(info.tobuf(tarfile.USTAR_FORMAT, "utf-8", "surrogateescape"))
        # Go writes the device numbers of a regular file as octal zeros,
        # Python as NUL bytes; both are valid. Then the checksum again.
        header[_DEVICE_FIELDS] = b"0000000\0" * 2
        header[_CHECKSUM_FIELD] = b" " * 8
        header[_CHECKSUM_FIELD] = b"%06o\0 " % sum(header)
        out += header
        out += data + b"\0" * (-len(data) % tarfile.BLOCKSIZE)
    return bytes(out + b"\0" * (2 * tarfile.BLOCKSIZE))


def _raw_archive(*entries: tuple[tarfile.TarInfo, bytes | None], fmt=tarfile.USTAR_FORMAT) -> bytes:
    """An archive with the entries as given, after a valid SKILL.md."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=fmt) as tar:
        skill = b"Use it.\n"
        info = tarfile.TarInfo("SKILL.md")
        info.size = len(skill)
        tar.addfile(info, io.BytesIO(skill))
        for info, data in entries:
            if data is not None:
                info.size = len(data)
            tar.addfile(info, io.BytesIO(data) if data is not None else None)
    return buf.getvalue()


def _entry(name: str, kind: bytes = tarfile.REGTYPE, **attrs) -> tarfile.TarInfo:
    info = tarfile.TarInfo(name)
    info.type = kind
    for key, value in attrs.items():
        setattr(info, key, value)
    return info


_ITEM_MEMBERS = (
    "id", "kind", "name", "description", "tags", "availability", "installedBy",
    "version", "digest", "size", "pin", "latest",
)
PRINCIPAL = "00000000-0000-4000-8000-00000000ac70"


class FakeLibraryGateway:
    """``/library``, ``/library/blobs/<hex>``, the install routes and an
    empty ``/catalog``.

    ``items`` holds the items that the organization offers, with their
    availability. ``installs`` holds the installs of the agent (item id to
    source, ``console`` or ``agent``), as the control plane keeps them. The
    document has the items that the agent gets: ``required`` and
    ``default`` items, and the ``available`` items that it has an install
    of. ``suspended`` holds the items that the organization suspended (item
    id to reason): the document lists such an item under ``suspended`` when
    the agent would get it. Each change of the content of the document raises ``generation``
    by one when the gateway builds the document; a test sets
    ``generation`` to send another value. Without ``managed_by``, the
    document has generation 0."""

    def __init__(self):
        self.items: dict[str, dict] = {}
        self.installs: dict[str, str] = {}
        self.suspended: dict[str, str] = {}
        self.generation = 1
        # The revision of the last document that the gateway built.
        self._built: str | None = None
        self.blobs: dict[str, bytes] = {}
        self.managed_by: dict | None = {"name": "Example Corp", "url": CONSOLE_URL}
        self.status = 200
        self.body: bytes | None = None
        self.headers: dict[str, str] = {}
        self.error: Exception | None = None
        self.delay = 0.0
        self.blob_status: dict[str, int] = {}
        self.blob_body: dict[str, bytes] = {}
        self.blob_error: Exception | None = None
        # An answer in place of each write: (status, body).
        self.write_answer: tuple[int, bytes] | None = None
        self.write_headers: dict[str, str] = {}
        self.write_error: Exception | None = None
        # The principals that the control plane refuses.
        self.refused: set[str] = set()
        self.catalog_revision = "sha256:catalog"
        self.requests: list[httpx.Request] = []

    def publish(
        self, slug: str, files: dict[str, str | bytes] | None = None, *,
        version: int = 1, installed_by: str = "default", kind: str = "skill",
        archive: bytes | None = None, tags: list[str] | None = None, scope: str = "nerve",
    ) -> str:
        """Publish an item. ``installed_by`` is ``required``, ``default``
        or ``available`` (the availability of the item). ``scope`` is
        ``nerve`` for an item of the platform, ``org`` for an item of the
        organization."""
        data = archive if archive is not None else _archive(
            files if files is not None else {"SKILL.md": _skill_md(slug, version)}
        )
        digest = _digest(data)
        self.blobs[digest.removeprefix("sha256:")] = data
        self.items[f"@{scope}/{slug}"] = {
            "id": f"@{scope}/{slug}",
            "kind": kind,
            "name": f"Catalog {slug}",
            "description": f"Catalog text of {slug}.",
            "tags": list(tags or []),
            "availability": installed_by,
            "version": version,
            "digest": digest,
            "size": len(data),
        }
        return digest

    def current_name(self, item_id: str, item: dict) -> str:
        """The name of the current release of an item, for a suspended
        entry."""
        return item["name"]

    def installed_by(self, item: dict) -> str | None:
        availability = item["availability"]
        if availability in ("required", "default"):
            return availability
        if availability != "available":
            return None
        return self.installs.get(item["id"])

    def document(self) -> dict:
        items, suspended = [], []
        for key in sorted(self.items):
            item = dict(self.items[key])
            # A test can set the installedBy of an item as it wants it sent.
            installed_by = item.pop("installedBy", None) or self.installed_by(item)
            if installed_by is None:
                continue
            if key in self.suspended:
                suspended.append({
                    "id": key, "name": self.current_name(key, item), "reason": self.suspended[key],
                })
                continue
            # The members in the order of the contract.
            items.append({
                **{k: item[k] for k in ("id", "kind", "name", "description", "tags", "availability")},
                "installedBy": installed_by,
                **{k: item[k] for k in ("version", "digest", "size")},
                "pin": item.get("pin"),
                "latest": item.get("latest"),
                **{k: v for k, v in item.items() if k not in _ITEM_MEMBERS},
            })
        document = {
            "schemaVersion": 2, "generation": 0, "revision": "",
            "managedBy": self.managed_by, "items": items, "suspended": suspended,
        }
        # The revision leaves out the generation.
        canonical = json.dumps(document, sort_keys=True).encode()
        document["revision"] = _digest(canonical)
        if self._built is not None and self._built != document["revision"]:
            self.generation += 1
        self._built = document["revision"]
        document["generation"] = self.generation if self.managed_by is not None else 0
        # A copy, so that a test can change it.
        return json.loads(json.dumps(document))

    def _write(self, request: httpx.Request) -> httpx.Response:
        if self.write_error is not None:
            raise self.write_error
        if self.write_answer is not None:
            status, body = self.write_answer
            return httpx.Response(status, content=body, headers=self.write_headers)
        principal = request.headers.get("X-Nerve-Library-Principal")
        if (
            request.headers.get("Content-Type") != "application/json"
            or request.content or principal is None
        ):
            return httpx.Response(400, json={"reason": "invalid_request"})
        if principal in self.refused:
            return httpx.Response(403, json={"reason": "principal_refused"})
        item_id = request.url.path.removeprefix("/library/installs/")
        item = self.items.get(item_id)
        if request.method == "PUT":
            if item is None or item["availability"] != "available" or item_id in self.suspended:
                return httpx.Response(409, json={"reason": "item_not_available"})
            self.installs.setdefault(item_id, "agent")
        else:
            if item_id not in self.installs:
                return httpx.Response(409, json={"reason": "not_installed"})
            del self.installs[item_id]
        return httpx.Response(200, json=self.document())

    def writes(self) -> list[tuple[str, str]]:
        return [
            (r.method, r.url.path) for r in self.requests
            if r.url.path.startswith("/library/installs/")
        ]

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path == "/catalog":
            return httpx.Response(200, json={"revision": self.catalog_revision, "servers": []})
        if self.delay:
            await asyncio.sleep(self.delay)
        if path == "/library":
            if self.error is not None:
                raise self.error
            body = self.body if self.body is not None else json.dumps(self.document()).encode()
            return httpx.Response(self.status, content=body, headers={
                "Content-Type": "application/json", **self.headers,
            })
        if path.startswith("/library/installs/"):
            return self._write(request)
        if path.startswith("/library/blobs/"):
            if self.blob_error is not None:
                raise self.blob_error
            hexdigest = path.rsplit("/", 1)[1]
            status = self.blob_status.get(hexdigest, 200 if hexdigest in self.blobs else 404)
            if status != 200:
                return httpx.Response(status, json={"error": "blob_not_found"})
            body = self.blob_body.get(hexdigest, self.blobs[hexdigest])
            return httpx.Response(200, content=body, headers={"Content-Type": "application/x-tar"})
        return httpx.Response(404)

    def library(self, state_dir: Path, **kwargs) -> GatewayLibrary:
        return GatewayLibrary(BASE, state_dir, transport=httpx.MockTransport(self), **kwargs)

    def paths(self) -> list[str]:
        return [r.url.path for r in self.requests if r.url.path != "/catalog"]


def _padded(document: dict, size: int) -> bytes:
    """The JSON of ``document`` with spaces before the last brace, ``size``
    bytes in all."""
    text = json.dumps(document).encode()
    return text[:-1] + b" " * (size - len(text)) + b"}"


def _example() -> dict:
    return json.loads(EXAMPLE.read_text(encoding="utf-8"))


def _folder_files(folder: Path) -> dict[str, str]:
    return {
        str(f.relative_to(folder)): f.read_text(encoding="utf-8")
        for f in sorted(folder.rglob("*")) if f.is_file()
    }


def _folder_bytes(folder: Path) -> dict[str, bytes]:
    return {str(f.relative_to(folder)): f.read_bytes() for f in sorted(folder.rglob("*")) if f.is_file()}


def _stored(wire: dict) -> dict[str, bytes]:
    """The bytes of the files of a JSON example: the base64 of an image
    (strict), the UTF-8 of a text."""
    return {
        f["path"]: base64.b64decode(f["content"], validate=True)
        if file_kind(f["path"]) == KIND_IMAGE else f["content"].encode("utf-8")
        for f in wire["files"]
    }


# The smallest content of each image type that the rule takes: the
# signature of the type. Nerve parses nothing else of an image.
PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==",
)
JPEG = b"\xff\xd8\xff\xe0rest"
GIF87 = b"GIF87a\x01\x00"
GIF89 = b"GIF89a\x01\x00"
WEBP = b"RIFF\x10\x00\x00\x00WEBPVP8 "


@pytest.fixture
def unlocked(monkeypatch):
    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))


@pytest.fixture
def gateway():
    return FakeLibraryGateway()


@pytest.fixture
def state(tmp_path) -> Path:
    return tmp_path / "library"


@pytest.fixture
def unpacks(monkeypatch) -> list[int]:
    """The size of each archive that reaches ``unpack_archive``."""
    calls: list[int] = []
    real = library_module.unpack_archive

    def record(data: bytes, target: Path) -> None:
        calls.append(len(data))
        real(data, target)

    monkeypatch.setattr(library_module, "unpack_archive", record)
    return calls


# --- The document ----------------------------------------------------------


class TestParse:
    def test_the_contract_examples_as_committed(self):
        """document.json and document_empty.json of the contract, byte for
        byte as the control plane commits them: one item of each
        installedBy value, a pin in effect with a latest release, and the
        two pins that are not in effect."""
        raw = _example()
        catalog = parse_library(raw)
        assert (catalog.generation, catalog.revision) == (raw["generation"], raw["revision"])
        assert catalog.generation > 0
        assert (catalog.managed_by.name, catalog.managed_by.url) == (
            "Example Corp",
            "https://console.example.com/tenants/6b0c1d2e-3f40-4a51-8b62-7c83d94ea5f1/library",
        )
        review, meetings, notes, deck, handover = catalog.items
        assert [(i.id, i.availability, i.installed_by, i.usable) for i in catalog.items] == [
            ("@nerve/code-review", "available", "console", True),
            ("@nerve/meeting-notes", "available", "agent", True),
            ("@nerve/release-notes", "required", "required", True),
            ("@nerve/slide-deck", "default", "default", True),
            ("@org/handover-notes", "available", "console", True),
        ]
        assert (handover.name, handover.version, handover.pin, handover.latest) == (
            "Handover notes", 2, None, None,
        )
        # A suspended item of each scope, with the reason of the
        # organization. The member proposals is not read.
        assert catalog.suspended == (
            SuspendedItem(
                "@nerve/incident-review", "Incident review",
                "The platform team reviews the escalation steps.",
            ),
            SuspendedItem(
                "@org/escalation-guide", "Escalation guide", "The on-call contacts are out of date.",
            ),
        )
        assert catalog.item("@org/escalation-guide") is None
        assert (notes.kind, notes.name, notes.version, notes.size, notes.required) == (
            "skill", "Release notes", 3, 2048, True,
        )
        assert notes.description == "Write the notes of a release from its merged changes."
        assert notes.tags == ("engineering", "writing")
        assert (review.version, review.pin) == (2, Pin(2, True, ""))
        assert review.latest == Release(
            version=3,
            digest="sha256:bd7f12e1b8644b45430187152933cf1cb5492c42213bb94db0b027e69de8be66",
            size=2048, name="Code review",
            description="Review a pull request for defects, missing tests, and unclear names.",
        )
        assert (meetings.pin, meetings.latest) == (None, None)
        assert (notes.pin, notes.latest) == (Pin(2, False, "required"), None)
        assert (deck.pin, deck.latest) == (Pin(1, False, "withdrawn"), None)
        assert (deck.name, deck.version, deck.size, deck.tags) == (
            "Slide deck", 2, 3072, ("presentations",),
        )
        assert deck.digest == _digest(EXAMPLE_ARCHIVE.read_bytes())
        assert catalog.item("@nerve/slide-deck") is deck
        assert catalog.item("@nerve/other") is None

        empty_raw = json.loads(EXAMPLE_EMPTY.read_bytes())
        empty = parse_library(empty_raw)
        assert (empty.generation, empty.revision, empty.managed_by, empty.items, empty.suspended) == (
            0, empty_raw["revision"], None, (), (),
        )

    def test_the_write_answers_of_the_contract(self):
        """Each write answer of writes.json is a document that Nerve takes,
        with a higher generation than the document before it."""
        writes = json.loads((FIXTURES / "writes.json").read_bytes())
        generation = parse_library(_example()).generation
        answers = [w for w in writes if w["status"] == 200]
        assert len(answers) == 4
        for write in answers:
            catalog = parse_library(json.loads((FIXTURES / write["document"]).read_bytes()))
            assert catalog.generation > generation
            generation = catalog.generation
        install = parse_library(json.loads((FIXTURES / "write_install.json").read_bytes()))
        assert install.item("@nerve/weekly-report").installed_by == "agent"
        removed = parse_library(json.loads((FIXTURES / "write_remove.json").read_bytes()))
        assert removed.item("@nerve/meeting-notes") is None

    def test_unknown_members_are_ignored(self):
        document = _example()
        document.update(browse={"x": 1})
        document["suspended"][0]["since"] = "x"
        document["managedBy"]["logo"] = "x"
        document["items"][0].update(parameters=[], supersedes={"not": "a list"}, withdrawn=[])
        document["items"][0]["pin"]["since"] = "x"
        assert parse_library(document) == parse_library(_example())

    def test_the_bounds_are_inclusive(self):
        document = _example()
        document["generation"] = 2**63 - 1
        # The item without a pin.
        item = document["items"][1]
        item.update(
            id="@nerve/" + "a" * 64, name="é" * 128, description="x" * 1024,
            tags=["a", "b-c", "d1", "e", "f"], size=1024 * 1024,
            version=2**31 - 1,
        )
        document["managedBy"]["name"] = "n" * 256
        document["managedBy"]["url"] = "https://console.example.com/" + "p" * (2048 - 28)
        document["items"] = [dict(item, id=f"@nerve/s{i:03d}") for i in range(200)]
        document["suspended"] = []
        catalog = parse_library(document)
        assert (len(catalog.items), catalog.generation) == (200, 2**63 - 1)
        # items and suspended hold at most 200 together.
        document["items"] = document["items"][:199]
        document["suspended"] = [{"id": "@org/" + "z" * 64, "name": "é" * 128, "reason": "r" * 512}]
        catalog = parse_library(document)
        assert (len(catalog.items), catalog.suspended[0].reason) == (199, "r" * 512)
        item = dict(document["items"][0], description="", availability="required",
                    installedBy="required", version=1)
        document["items"] = [item]
        document["generation"] = 1
        assert parse_library(document).items[0].required is True

    @pytest.mark.parametrize("raw", [
        # A repeated member of the document, and of an item.
        lambda text: text.replace('"schemaVersion": 2,', '"schemaVersion": 2, "generation": 1,', 1),
        lambda text: text.replace('"installedBy": "agent",', '"installedBy": "console", "installedBy": "agent",', 1),
        # Five objects and lists inside each other.
        lambda text: text.replace('"reason": ""', '"reason": "", "x": []', 1),
    ])
    def test_repeated_members_and_a_deep_nesting_are_refused(self, raw):
        """At the shared decoder: the last value of a repeated member does
        not win, and a message has at most 4 levels, as the contract
        says."""
        from nerve.skills.library import _decode_json

        text = EXAMPLE.read_text(encoding="utf-8")
        changed = raw(text)
        assert changed != text
        with pytest.raises(LibraryError):
            _decode_json(changed.encode())
        # The examples have 4 levels.
        assert parse_library(_decode_json(text.encode())) == parse_library(_example())

    def test_suspended_and_proposals_can_be_absent(self):
        """A reader takes a document without the two members."""
        document = _example()
        del document["suspended"], document["proposals"]
        catalog = parse_library(document)
        assert (catalog.items, catalog.suspended, catalog.proposals) == (
            parse_library(_example()).items, (), (),
        )

    def test_a_pin_and_a_latest_release_at_their_bounds(self):
        document = _example()
        review = document["items"][0]
        review["latest"].update(version=2**31 - 1, size=1024 * 1024, name="n" * 256, description="")
        assert parse_library(document).items[0].latest.version == 2**31 - 1
        # The next number is a higher release.
        review["latest"]["version"] = review["version"] + 1
        assert parse_library(document).items[0].latest.version == 3

    @pytest.mark.parametrize("change", [
        lambda d: [d],
        lambda d: d.pop("schemaVersion"),
        lambda d: d.update(schemaVersion=1),
        lambda d: d.update(schemaVersion=3),
        lambda d: d.update(schemaVersion=True),
        lambda d: d.update(schemaVersion=2.0),
        lambda d: d.update(schemaVersion="2"),
        lambda d: d.pop("revision"),
        lambda d: d.update(revision=""),
        lambda d: d.update(revision=7),
        lambda d: d.pop("managedBy"),
        lambda d: d.update(managedBy=None),
        lambda d: d.update(managedBy="Example Corp"),
        lambda d: d["managedBy"].pop("name"),
        lambda d: d["managedBy"].update(name=""),
        lambda d: d["managedBy"].update(name="n" * 257),
        lambda d: d["managedBy"].pop("url"),
        lambda d: d["managedBy"].update(url="http://console.example.com/library"),
        lambda d: d["managedBy"].update(url="javascript:alert(1)"),
        lambda d: d["managedBy"].update(url="ftp://console.example.com/library"),
        lambda d: d["managedBy"].update(url="https://user@console.example.com/library"),
        lambda d: d["managedBy"].update(url="https:///library"),
        lambda d: d["managedBy"].update(url="https://console.example.com/a b"),
        lambda d: d["managedBy"].update(url="http://localhost.example.com/library"),
        lambda d: d["managedBy"].update(url="http://notlocalhost/library"),
        lambda d: d["managedBy"].update(url="https://[::1/library"),
        lambda d: d["managedBy"].update(url="https://console.example.com/" + "p" * 2048),
        lambda d: d["managedBy"].update(url="relative/library"),
        lambda d: d.pop("items"),
        lambda d: d.update(items=None),
        lambda d: d.update(items=[d["items"][0]] * 2),
        lambda d: d.update(items=[dict(d["items"][0], id=f"@nerve/s{i:03d}") for i in range(201)]),
        lambda d: d.update(items=[dict(d["items"][0], id="@nerve/b"), dict(d["items"][0], id="@nerve/a")]),
        lambda d: d["items"].append("item"),
        lambda d: d["items"][0].pop("id"),
        lambda d: d["items"][0].update(id="nerve/slide-deck"),
        lambda d: d["items"][0].update(id="@nerve/Slide-deck"),
        lambda d: d["items"][0].update(id="@nerve/slide--deck"),
        lambda d: d["items"][0].update(id="@nerve/slide-deck-"),
        lambda d: d["items"][0].update(id="@nerve/slide_deck"),
        lambda d: d["items"][0].update(id="@nerve/" + "a" * 65),
        lambda d: d["items"][0].update(id="@Nerve/slide-deck"),
        lambda d: d["items"][0].update(id="@nerve/slide-deck\n"),
        lambda d: d["items"][0].update(id=7),
        lambda d: d["items"][0].pop("kind"),
        lambda d: d["items"][0].update(kind=""),
        lambda d: d["items"][0].update(kind=None),
        lambda d: d["items"][0].pop("name"),
        lambda d: d["items"][0].update(name=""),
        lambda d: d["items"][0].update(name="n" * 257),
        lambda d: d["items"][0].update(name="é" * 129),
        lambda d: d["items"][0].update(name="\ud800"),
        lambda d: d["items"][0].pop("description"),
        lambda d: d["items"][0].update(description=None),
        lambda d: d["items"][0].update(description="x" * 1025),
        lambda d: d["items"][0].pop("tags"),
        lambda d: d["items"][0].update(tags=None),
        lambda d: d["items"][0].update(tags=list("abcdef")),
        lambda d: d["items"][0].update(tags=["Tag"]),
        lambda d: d["items"][0].update(tags=[""]),
        lambda d: d["items"][0].update(tags=[1]),
        lambda d: d["items"][0].update(tags=["a" * 65]),
        lambda d: d["items"][0].update(tags=["writing", "release"]),
        lambda d: d["items"][0].update(availability="available", installedBy="required"),
        lambda d: d["items"][0].update(availability="not_available", installedBy="agent"),
        lambda d: d["items"][0].update(availability="not_available", installedBy="future"),
        lambda d: d["items"][0].update(availability="required", installedBy="console"),
        lambda d: d["items"][0].update(availability="default", installedBy="agent"),
        lambda d: d["items"][0].update(availability="available", installedBy="default"),
        lambda d: d["items"][0].update(tags=["release", "release"]),
        lambda d: d.pop("generation"),
        # Generation 0 is a tenant that never changed its library: no
        # managedBy and no item. A positive generation has a managedBy.
        lambda d: d.update(generation=0),
        lambda d: d.update(generation=0, items=[]),
        lambda d: d.update(managedBy=None, items=[]),
        lambda d: d.update(generation=None),
        lambda d: d.update(generation=-1),
        lambda d: d.update(generation=2**63),
        lambda d: d.update(generation=1.0),
        lambda d: d.update(generation="1"),
        lambda d: d.update(generation=True),
        lambda d: d["items"][0].pop("pin"),
        lambda d: d["items"][0].update(pin=2),
        lambda d: d["items"][0]["pin"].pop("version"),
        lambda d: d["items"][0]["pin"].update(version="2"),
        lambda d: d["items"][0]["pin"].update(version=None),
        lambda d: d["items"][0]["pin"].pop("inEffect"),
        lambda d: d["items"][0]["pin"].update(inEffect=1),
        lambda d: d["items"][0]["pin"].pop("reason"),
        lambda d: d["items"][0]["pin"].update(reason=None),
        lambda d: d["items"][0]["pin"].update(reason="later"),
        # In effect with a reason, at another version than the item.
        lambda d: d["items"][0]["pin"].update(reason="withdrawn"),
        lambda d: d["items"][0]["pin"].update(version=1),
        # Not in effect without a reason; required for an item that is not
        # Required; withdrawn at the served version.
        lambda d: d["items"][0].update(latest=None, pin={"version": 1, "inEffect": False, "reason": ""}),
        lambda d: d["items"][0].update(latest=None, pin={"version": 1, "inEffect": False, "reason": "required"}),
        lambda d: d["items"][0].update(latest=None, pin={"version": 2, "inEffect": False, "reason": "withdrawn"}),
        lambda d: d["items"][2].update(pin={"version": 2, "inEffect": False, "reason": "withdrawn"}),
        lambda d: d["items"][0].pop("latest"),
        lambda d: d["items"][0].update(latest=3),
        lambda d: d["items"][0]["latest"].pop("version"),
        # Not higher than the served version, also by the order of the
        # text form; not a number.
        lambda d: d["items"][0]["latest"].update(version=2),
        lambda d: d["items"][0]["latest"].update(version=1),
        lambda d: d["items"][0].update(version=10, pin=dict(d["items"][0]["pin"], version=10)),
        lambda d: d["items"][0]["latest"].update(version="3"),
        lambda d: d["items"][0]["latest"].update(version=3.0),
        lambda d: d["items"][0]["latest"].pop("digest"),
        lambda d: d["items"][0]["latest"].update(digest="sha256:" + "A" * 64),
        lambda d: d["items"][0]["latest"].pop("size"),
        lambda d: d["items"][0]["latest"].update(size=0),
        lambda d: d["items"][0]["latest"].pop("name"),
        lambda d: d["items"][0]["latest"].update(name=""),
        lambda d: d["items"][0]["latest"].pop("description"),
        lambda d: d["items"][0]["latest"].update(description="x" * 1025),
        # A latest release without a pin, or with a pin that is not in effect.
        lambda d: d["items"][1].update(latest=d["items"][0]["latest"]),
        lambda d: d["items"][3].update(latest=dict(d["items"][0]["latest"], version=3)),
        lambda d: d["items"][0].pop("availability"),
        lambda d: d["items"][0].update(availability=["default"]),
        lambda d: d["items"][0].update(availability=None),
        lambda d: d["items"][0].pop("installedBy"),
        lambda d: d["items"][0].update(installedBy=None),
        lambda d: d["items"][0].update(installedBy={}),
        lambda d: d["items"][0].pop("version"),
        # The item without a pin: a version number is a JSON integer, not
        # a bool, from 1 to 2147483647.
        lambda d: d["items"][1].update(version=None),
        lambda d: d["items"][1].update(version="1"),
        lambda d: d["items"][1].update(version=1.0),
        lambda d: d["items"][1].update(version=True),
        lambda d: d["items"][1].update(version=0),
        lambda d: d["items"][1].update(version=-1),
        lambda d: d["items"][1].update(version=2**31),
        lambda d: d["items"][0].pop("digest"),
        lambda d: d["items"][0].update(digest="sha256:" + "A" * 64),
        lambda d: d["items"][0].update(digest="sha256:" + "a" * 63),
        lambda d: d["items"][0].update(digest="sha512:" + "a" * 64),
        lambda d: d["items"][0].pop("size"),
        lambda d: d["items"][0].update(size=0),
        lambda d: d["items"][0].update(size=1024 * 1024 + 1),
        lambda d: d["items"][0].update(size=True),
        lambda d: d["items"][0].update(size=1.5),
        lambda d: d["items"][0].update(size="10"),
        lambda d: d["items"][0].update(id="@acme/" + "a" * 65),
        lambda d: d["items"][0].update(id="@acme/code-review"),
        lambda d: d["items"][1].update(availability="suspended", installedBy="default"),
        lambda d: d["items"][1].update(availability="suspended"),
        # The member suspended.
        lambda d: d.update(suspended=None),
        lambda d: d.update(suspended={}),
        lambda d: d["suspended"].append("item"),
        lambda d: d["suspended"].reverse(),
        lambda d: d["suspended"].append(d["suspended"][1]),
        lambda d: d["suspended"].append(dict(d["suspended"][1], id="@org/z", name="n" * 257)),
        lambda d: d["suspended"][0].pop("id"),
        lambda d: d["suspended"][0].update(id="@acme/incident-review"),
        lambda d: d["suspended"][0].update(id="@nerve/Incident"),
        lambda d: d["suspended"][0].update(id=None),
        lambda d: d["suspended"][0].pop("name"),
        lambda d: d["suspended"][0].update(name=""),
        lambda d: d["suspended"][0].pop("reason"),
        lambda d: d["suspended"][0].update(reason=""),
        lambda d: d["suspended"][0].update(reason="r" * 513),
        lambda d: d["suspended"][0].update(reason=None),
        # An item in items and in suspended.
        lambda d: d["suspended"].insert(0, {"id": "@nerve/code-review", "name": "Code review", "reason": "r"}),
        # items and suspended with more than 200 together.
        lambda d: d["suspended"].extend(
            {"id": f"@org/s{i:03d}", "name": "n", "reason": "r"} for i in range(195)
        ),
        # A suspended item with generation 0.
        lambda d: d.update(generation=0, managedBy=None, items=[]),
    ])
    def test_a_document_that_is_not_valid_is_refused(self, change):
        document = _example()
        result = change(document)
        payload = result if isinstance(result, list) else document
        with pytest.raises(LibraryError):
            parse_library(payload)

    @pytest.mark.parametrize("url", [
        "https://console.example.com/tenants/t/library",
        "http://127.0.0.1:5173/tenants/t/library",
        "http://localhost/library",
        "http://console.localhost:5173/library",
        "http://[::1]:8080/library",
    ])
    def test_a_console_url(self, url):
        document = _example()
        document["managedBy"]["url"] = url
        assert parse_library(document).managed_by.url == url

    def test_the_message_never_holds_the_document(self):
        document = _example()
        document["items"][0]["name"] = "secret-name" * 30
        with pytest.raises(LibraryError) as caught:
            parse_library(document)
        assert "secret-name" not in str(caught.value)
        assert "items[0].name" in str(caught.value)


# --- The archive -----------------------------------------------------------


class TestTheFileRule:
    @pytest.mark.parametrize(("path", "kind"), [
        ("SKILL.md", KIND_TEXT), ("a.md", KIND_TEXT), ("a/b/logo.svg", KIND_TEXT),
        ("a.png", KIND_IMAGE), ("a.jpg", KIND_IMAGE), ("a.jpeg", KIND_IMAGE),
        ("a.gif", KIND_IMAGE), ("b/a.webp", KIND_IMAGE),
        ("a.MD", None), ("a.PNG", None), ("a.Svg", None), ("a.txt", None), ("a", None),
        (".md", None), ("a.md/b", None), ("a.png.gz", None),
    ])
    def test_the_kind_comes_from_the_suffix_of_the_path(self, path, kind):
        assert file_kind(path) == kind

    def test_the_path_rule(self):
        assert path_allowed("SKILL.md") and not path_allowed("SKILL.md", folder=True)
        assert path_allowed("a/b/c/d/e.md") and not path_allowed("a/b/c/d/e/f.md")
        assert path_allowed("a/b/c/d", folder=True) and not path_allowed("a/b/c/d/e", folder=True)
        assert path_allowed("assets", folder=True) and not path_allowed("assets")
        at_the_bound = "a/" + "p" * 95 + ".md"
        assert len(at_the_bound) == 100 and path_allowed(at_the_bound)
        assert not path_allowed("a/" + "p" * 96 + ".md")
        for nested in ("references/SKILL.md", "a/skill.md", "skill.md", "sKiLl.mD/a.md", "a/Skill.md/b.png"):
            assert not path_allowed(nested), nested
        assert not path_allowed("skill.md", folder=True) and not path_allowed("a/SKILL.MD", folder=True)
        for broken in ("", "/a.md", "a//b.md", "./a.md", "a/../b.md", "a b.md", "ä.md", ".a.md", "a\\b.md"):
            assert not path_allowed(broken), broken

    @pytest.mark.parametrize(("path", "content", "problem"), [
        ("a.png", PNG, None), ("a.jpg", JPEG, None), ("a.jpeg", JPEG, None),
        ("a.gif", GIF87, None), ("a.gif", GIF89, None), ("a.webp", WEBP, None),
        ("a.png", b"", "is an empty image"),
        ("a.png", JPEG, "does not start with the signature of a PNG image"),
        ("a.jpg", PNG, "does not start with the signature of a JPEG image"),
        ("a.jpeg", GIF89, "does not start with the signature of a JPEG image"),
        ("a.gif", PNG, "does not start with the signature of a GIF image"),
        ("a.webp", b"RIFF\x00\x00\x00\x00WAVE", "does not start with the signature of a WebP image"),
        ("a.md", b"", None), ("a.svg", "<svg/>".encode(), None), ("SKILL.md", "ü".encode(), None),
        ("a.md", b"\xff", "is not UTF-8 text"), ("a.svg", b"a\x00b", "has a NUL byte"),
        ("a.md", b"x" * (128 * 1024 + 1), "is larger than 131072 bytes"),
        ("a.png", PNG + b"x" * (128 * 1024), "is larger than 131072 bytes"),
    ])
    def test_the_content_rule_of_each_kind(self, path, content, problem):
        assert content_problem(path, content) == problem

    def test_the_json_content_of_a_file(self):
        """The path decides: the standard base64 of an image, with padding
        and no line breaks; the text of a text file."""
        [dot] = [f for f in json.loads(WIDE_FILES.read_bytes())["files"] if f["path"] == "assets/dot.png"]
        assert wire_content("assets/dot.png", PNG) == dot["content"]
        large = wire_content("a.gif", GIF89 + b"\xfb" * 1001)
        assert "\n" not in large and large.endswith("=") and "-" not in large and "_" not in large
        assert base64.b64decode(large, validate=True) == GIF89 + b"\xfb" * 1001
        assert wire_content("a.md", "ü\n") == "ü\n"
        assert wire_content("a.svg", b"<svg/>") == "<svg/>"


class TestArchive:
    def test_the_contract_archive(self, tmp_path):
        """archive.tar of the contract: the files of archive.json, built by
        the control plane."""
        example = json.loads(EXAMPLE_FILES.read_bytes())
        data = EXAMPLE_ARCHIVE.read_bytes()
        files = {f["path"]: f["content"] for f in example["files"]}
        assert (_digest(data), len(data)) == (example["digest"], example["size"])
        # The helper of these tests builds the same bytes.
        assert _archive(files) == data
        unpack_archive(data, tmp_path)
        assert _folder_files(tmp_path) == files

    def test_the_wide_contract_archive(self, tmp_path):
        """archive_wide.tar: a file of each kind, the deepest path, and an
        image whose content is base64 in archive_wide.json."""
        example = json.loads(WIDE_FILES.read_bytes())
        data = WIDE_ARCHIVE.read_bytes()
        files = _stored(example)
        assert (_digest(data), len(data)) == (example["digest"], example["size"])
        assert _archive(files) == data
        unpack_archive(data, tmp_path)
        assert _folder_bytes(tmp_path) == files
        assert {file_kind(path) for path in files} == {KIND_TEXT, KIND_IMAGE}

    @pytest.mark.parametrize(("path", "content"), [
        ("guide.md", b"# Guide\n"),
        ("README.md", b"x"),
        ("assets/a.md", b"x"),
        ("scripts/run.md", b"x"),
        ("references/a/b/c/d.md", b"x"),
        ("a/b/c/d/e.md", b"x"),
        ("a/b/c/d/" + "p" * (100 - len("a/b/c/d/") - 3) + ".md", b"x"),
        ("logo.svg", b"<svg/>"),
        ("assets/empty.svg", b""),
        ("assets/i.png", PNG),
        ("assets/i.jpg", JPEG),
        ("assets/i.jpeg", JPEG),
        ("assets/i87.gif", GIF87),
        ("assets/i89.gif", GIF89),
        ("assets/i.webp", WEBP),
        ("i.png", PNG),
        ("SKILL.md.md", b"x"),
        ("skill-md.md", b"x"),
    ], ids=lambda value: value if isinstance(value, str) else None)
    def test_a_file_of_each_kind_at_any_allowed_path(self, tmp_path, path, content):
        unpack_archive(_raw_archive((_entry(path), content)), tmp_path)
        assert _folder_bytes(tmp_path)[path] == content

    def test_folder_entries_up_to_4_names(self, tmp_path):
        data = _raw_archive(
            (_entry("scripts", tarfile.DIRTYPE), None),
            (_entry("a", tarfile.DIRTYPE), None),
            (_entry("a/b/c/d", tarfile.DIRTYPE), None),
            (_entry("a/b/c/d/e.md"), b"x"),
        )
        unpack_archive(data, tmp_path)
        assert _folder_files(tmp_path) == {"SKILL.md": "Use it.\n", "a/b/c/d/e.md": "x"}

    def test_files_and_folders_are_unpacked_read_only(self, tmp_path):
        data = _raw_archive(
            (_entry("references", tarfile.DIRTYPE), None),
            (_entry("references/a", tarfile.DIRTYPE), None),
            (_entry("references/a/b/c/d.md"), b"deep"),
            (_entry("references/guide.md", mode=0o777), b"guide"),
            (_entry("references/empty.md"), b""),
            (_entry("references/v1..2.md"), "ünïcode".encode()),
        )
        unpack_archive(data, tmp_path)
        assert _folder_files(tmp_path) == {
            "SKILL.md": "Use it.\n",
            "references/a/b/c/d.md": "deep",
            "references/empty.md": "",
            "references/guide.md": "guide",
            "references/v1..2.md": "ünïcode",
        }
        for f in tmp_path.rglob("*"):
            if f.is_file():
                assert stat.S_IMODE(f.stat().st_mode) == 0o444

    def test_the_largest_valid_archive(self, tmp_path):
        files = {"SKILL.md": "s"}
        files.update({f"references/f{i:02d}.md": "x" * 13000 for i in range(63)})
        files["references/" + "p" * (100 - len("references/") - 3) + ".md"] = "y" * (128 * 1024)
        del files["references/f62.md"]
        data = _archive(files)
        assert len(data) <= 1024 * 1024
        unpack_archive(data, tmp_path)
        assert len(_folder_files(tmp_path)) == 64

    @pytest.mark.parametrize("data", [
        pytest.param(_raw_archive((_entry("/etc/passwd.md"), b"x")), id="absolute path"),
        pytest.param(_raw_archive((_entry("references/../SKILL.md"), b"x")), id="dot dot"),
        pytest.param(_raw_archive((_entry("../escape.md"), b"x")), id="dot dot first"),
        pytest.param(_raw_archive((_entry("references/./a.md"), b"x")), id="dot segment"),
        pytest.param(_raw_archive((_entry("references//a.md"), b"x")), id="empty segment"),
        pytest.param(_raw_archive((_entry("references/.hidden.md"), b"x")), id="leading dot"),
        pytest.param(_raw_archive((_entry("references/a b.md"), b"x")), id="space"),
        pytest.param(_raw_archive((_entry("references/a\\b.md"), b"x")), id="backslash"),
        pytest.param(_raw_archive((_entry("references/ä.md"), b"x")), id="not ascii"),
        pytest.param(_raw_archive(
            (_entry("references/link.md", tarfile.SYMTYPE, linkname="/etc/passwd"), None),
        ), id="symlink"),
        pytest.param(_raw_archive(
            (_entry("references/hard.md", tarfile.LNKTYPE, linkname="SKILL.md"), None),
        ), id="hardlink"),
        pytest.param(_raw_archive((_entry("references/dev.md", tarfile.CHRTYPE), None)), id="char device"),
        pytest.param(_raw_archive((_entry("references/blk.md", tarfile.BLKTYPE), None)), id="block device"),
        pytest.param(_raw_archive((_entry("references/fifo.md", tarfile.FIFOTYPE), None)), id="fifo"),
        pytest.param(_raw_archive((_entry("references/c.md", tarfile.CONTTYPE), b"x")), id="contiguous"),
        pytest.param(_raw_archive(
            (_entry("references/big.md"), b"x" * (128 * 1024 + 1)),
        ), id="file too big"),
        pytest.param(_archive(
            {"SKILL.md": "s", **{f"references/f{i:02d}.md": "x" for i in range(64)}},
        ), id="too many files"),
        pytest.param(_raw_archive((_entry("scripts/run.sh"), b"echo hi")), id="scripts"),
        pytest.param(_raw_archive((_entry("references/a.txt"), b"x")), id="not md"),
        pytest.param(_raw_archive((_entry("references/a.MD"), b"x")), id="upper case MD"),
        pytest.param(_raw_archive((_entry("a.PNG"), PNG)), id="upper case PNG"),
        pytest.param(_raw_archive((_entry("a.Svg"), b"<svg/>")), id="mixed case svg"),
        pytest.param(_raw_archive((_entry("a.pdf"), b"%PDF")), id="pdf"),
        pytest.param(_raw_archive((_entry("a.bmp"), b"BM")), id="bmp"),
        pytest.param(_raw_archive((_entry("assets/md"), b"x")), id="no suffix"),
        pytest.param(_raw_archive((_entry("references/SKILL.md"), b"x")), id="nested SKILL.md"),
        pytest.param(_raw_archive((_entry("a/skill.md"), b"x")), id="nested skill.md"),
        pytest.param(_raw_archive((_entry("skill.md"), b"x")), id="skill.md at the root"),
        pytest.param(_raw_archive((_entry("Skill.md"), b"x")), id="Skill.md at the root"),
        pytest.param(_raw_archive((_entry("SKILL.md/a.md"), b"x")), id="SKILL.md as a folder"),
        pytest.param(_raw_archive((_entry("a/skill.MD", tarfile.DIRTYPE), None)), id="skill.MD folder"),
        pytest.param(_raw_archive((_entry("a/b/c/d/e/f.md"), b"x")), id="6 names"),
        pytest.param(_raw_archive(
            (_entry("a/b/c/d/" + "p" * (101 - len("a/b/c/d/") - 3) + ".md"), b"x"),
            fmt=tarfile.PAX_FORMAT,
        ), id="5 names over 100 bytes"),
        pytest.param(_raw_archive((_entry("a.png"), JPEG)), id="png with jpeg bytes"),
        pytest.param(_raw_archive((_entry("a.png"), PNG[:7])), id="png signature cut"),
        pytest.param(_raw_archive((_entry("a.jpg"), b"\xff\xd8\xfe")), id="jpg signature"),
        pytest.param(_raw_archive((_entry("a.jpeg"), PNG)), id="jpeg with png bytes"),
        pytest.param(_raw_archive((_entry("a.gif"), b"GIF88a")), id="gif signature"),
        pytest.param(_raw_archive((_entry("a.webp"), b"RIFF\x10\x00\x00\x00WEBQ")), id="webp signature"),
        pytest.param(_raw_archive((_entry("a.webp"), b"RIFFWEBP")), id="webp without size"),
        pytest.param(_raw_archive((_entry("a.png"), b"")), id="empty png"),
        pytest.param(_raw_archive((_entry("a.jpg"), b"")), id="empty jpg"),
        pytest.param(_raw_archive((_entry("a.gif"), b"")), id="empty gif"),
        pytest.param(_raw_archive((_entry("a.webp"), b"")), id="empty webp"),
        pytest.param(_raw_archive((_entry("a.png"), b"plain text")), id="png with text"),
        pytest.param(_raw_archive((_entry("a.svg"), b"\xff<svg/>")), id="svg not utf-8"),
        pytest.param(_raw_archive((_entry("a.svg"), b"<svg>\x00</svg>")), id="svg nul byte"),
        pytest.param(_raw_archive((_entry("a.png"), PNG + b"x" * (128 * 1024))), id="image too big"),
        pytest.param(_raw_archive((_entry("references"), b"x")), id="references as a file"),
        pytest.param(_raw_archive((_entry("references/a/b/c/d/e.md"), b"x")), id="too deep"),
        pytest.param(_raw_archive(
            (_entry("references/a/b/c/d", tarfile.DIRTYPE), None),
        ), id="folder too deep"),
        pytest.param(_raw_archive(
            (_entry("references/" + "p" * (101 - len("references/") - 3) + ".md"), b"x"),
            fmt=tarfile.PAX_FORMAT,
        ), id="path over 100 bytes"),
        pytest.param(_raw_archive((_entry("references/bad.md"), b"\xff\xfe")), id="not utf-8"),
        pytest.param(_raw_archive((_entry("references/nul.md"), b"a\x00b")), id="nul byte"),
        pytest.param(_raw_archive((_entry("SKILL.md"), b"again")), id="repeated path"),
        pytest.param(_raw_archive(
            (_entry("references/a.md"), b"x"), (_entry("references/a.md/b.md"), b"y"),
        ), id="file is a folder"),
        pytest.param(_raw_archive(
            (_entry("references/a.md", tarfile.DIRTYPE), None), (_entry("references/a.md"), b"y"),
        ), id="folder and file"),
        pytest.param(_archive({"references/a.md": "x"}), id="no SKILL.md"),
        pytest.param(gzip.compress(_archive({"SKILL.md": "s"})), id="compressed"),
        pytest.param(b"not a tar archive" * 40, id="not tar"),
        pytest.param(_archive({"SKILL.md": "s"})[:700], id="truncated"),
        pytest.param(_archive(
            {"SKILL.md": "s", **{f"references/f{i:02d}.md": "x" * 17000 for i in range(62)}},
        ), id="over 1 MiB"),
    ])
    def test_an_archive_that_is_not_safe_is_refused(self, tmp_path, data):
        with pytest.raises(LibraryError):
            unpack_archive(data, tmp_path)
        assert list(tmp_path.iterdir()) == []

    def test_a_sparse_file_with_a_hole_is_refused(self, tmp_path):
        data = _raw_archive((_entry("references/s.md", tarfile.GNUTYPE_SPARSE), b"x"),
                            fmt=tarfile.GNU_FORMAT)
        with pytest.raises(LibraryError):
            unpack_archive(data, tmp_path)
        info = _entry("references/p.md", pax_headers={
            "GNU.sparse.major": "1", "GNU.sparse.minor": "0",
            "GNU.sparse.name": "references/p.md", "GNU.sparse.realsize": "1",
        })
        with pytest.raises(LibraryError):
            unpack_archive(_raw_archive((info, b"0\n" + b"\x00" * 510 + b"x"), fmt=tarfile.PAX_FORMAT), tmp_path)

    def test_the_message_never_holds_a_path(self, tmp_path):
        with pytest.raises(LibraryError) as caught:
            unpack_archive(_raw_archive((_entry("scripts/secret-name.sh"), b"x")), tmp_path)
        assert "secret-name" not in str(caught.value)
        assert "archive entry 1" in str(caught.value)


# --- The reader ------------------------------------------------------------


class TestReader:
    @pytest.mark.asyncio
    async def test_reads_the_document_and_the_content(self, gateway, state):
        digest = gateway.publish("deck", {
            "SKILL.md": _skill_md("deck", 1), "references/guide.md": "Guide.",
        })
        library = gateway.library(state)
        try:
            catalog = await library.refresh()
        finally:
            await library.close()
        assert catalog is library.catalog
        assert [item.id for item in catalog.items] == [DECK]
        assert library.read_revision == catalog.revision and library.refusal == ""
        document, blob = gateway.requests
        # The first read holds no document: generation 0.
        assert (document.method, str(document.url)) == ("GET", BASE + "/library?min=0")
        assert str(blob.url) == f"{BASE}/library/blobs/{digest.removeprefix('sha256:')}"
        for request in (document, blob):
            assert "authorization" not in request.headers
            assert "cookie" not in request.headers
            assert request.headers["accept-encoding"] == "identity"
        assert document.headers["accept"] == "application/json"
        folder = state / "cache" / digest.removeprefix("sha256:")
        assert library.folder(digest) == folder and library.cached(digest)
        assert _folder_files(folder) == {
            "SKILL.md": _skill_md("deck", 1), "references/guide.md": "Guide.",
        }
        assert stat.S_IMODE((folder / "SKILL.md").stat().st_mode) == 0o444
        assert json.loads((state / "catalog.json").read_text()) == gateway.document()
        assert stat.S_IMODE((state / "catalog.json").stat().st_mode) == 0o600
        assert [p.name for p in (state / "cache").iterdir()] == [folder.name]

    @pytest.mark.asyncio
    async def test_the_contract_example(self, gateway, state, tmp_path, db, unlocked):
        """document.json with archive.tar as the content of @nerve/slide-deck.
        The gateway has no archive of @nerve/release-notes."""
        gateway.body = EXAMPLE.read_bytes()
        archive = EXAMPLE_ARCHIVE.read_bytes()
        gateway.blobs[_digest(archive).removeprefix("sha256:")] = archive
        library = gateway.library(state)
        mgr = _manager(tmp_path, db, library)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert [e.id for e in LibrarySource(library).list_skills()] == ["@nerve/slide-deck"]
        [meta] = await mgr.discover()
        assert (meta.id, meta.name, meta.description, meta.version, meta.enabled) == (
            "@nerve/slide-deck", "Slide deck", "Build an HTML slide deck from an outline.",
            "2", True,
        )
        assert (await mgr.get_skill("@nerve/slide-deck")).content.startswith("# Slide deck")
        assert (await mgr.read_reference("@nerve/slide-deck", "layouts.md")).text == (
            "# Layouts\n\nUse one idea for each slide. Put the details in the speaker notes.\n"
        )

    @pytest.mark.asyncio
    async def test_the_proxy_environment_is_not_used(self, monkeypatch, state):
        """A real loopback server: httpx reads no proxy for a custom transport."""
        body = json.dumps(FakeLibraryGateway().document()).encode()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):  # noqa: N802 - http.server API
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        for name in ("HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"):
            monkeypatch.setenv(name, "http://127.0.0.1:9")
        for name in ("NO_PROXY", "no_proxy"):
            monkeypatch.delenv(name, raising=False)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        library = GatewayLibrary(f"http://127.0.0.1:{server.server_port}/", state)
        try:
            catalog = await library.refresh()
        finally:
            await library.close()
            server.shutdown()
            server.server_close()
        assert catalog is not None and catalog.items == ()

    @pytest.mark.asyncio
    async def test_404_is_no_library(self, gateway, state, caplog):
        caplog.set_level(logging.DEBUG, logger="nerve.skills.library")
        digest = gateway.publish("deck")
        library = gateway.library(state)
        try:
            await library.refresh()
            assert library.catalog is not None
            gateway.status = 404
            gateway.body = b"404 page not found"
            assert await library.refresh() is None
            assert LibrarySource(library).list_skills() == []
            # The content goes when nothing named it for a day.
            assert library.cached(digest)
            _age(library.folder(digest))
            await library.refresh()
        finally:
            await library.close()
        assert library.catalog is None
        assert (library.read_revision, library.refusal) == ("", "")
        assert not (state / "catalog.json").exists()
        assert list((state / "cache").iterdir()) == []
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert any("offers no library" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_404_after_a_failure(self, gateway, state, caplog):
        caplog.set_level(logging.INFO, logger="nerve.skills.library")
        gateway.status = 503
        library = gateway.library(state)
        try:
            await library.refresh()
            gateway.status = 404
            await library.refresh()
        finally:
            await library.close()
        assert [r.getMessage() for r in caplog.records if r.levelno >= logging.INFO] == [
            "MCP gateway library not read: MCP gateway answered HTTP 503",
            "MCP gateway library read again",
        ]

    @pytest.mark.asyncio
    async def test_404_at_the_first_read(self, gateway, state, caplog):
        gateway.status = 404
        library = gateway.library(state)
        try:
            assert await library.refresh() is None
        finally:
            await library.close()
        assert not state.exists()
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fail", [
        lambda g: setattr(g, "status", 503),
        lambda g: setattr(g, "status", 429),
        lambda g: setattr(g, "status", 500),
        lambda g: setattr(g, "status", 302),
        lambda g: setattr(g, "body", b"<html>"),
        lambda g: setattr(g, "body", json.dumps({"schemaVersion": 2}).encode()),
        lambda g: setattr(g, "body", json.dumps(dict(g.document(), schemaVersion=1)).encode()),
        lambda g: setattr(g, "error", httpx.ConnectError("refused")),
        lambda g: g.headers.update({"Content-Encoding": "gzip"}),
        # httpx does not decode "compress", so Nerve's own check refuses it.
        lambda g: g.headers.update({"Content-Encoding": "compress"}),
        lambda g: setattr(g, "body", _padded(g.document(), 4 * 1024 * 1024 + 1)),
        # An item of a third scope, and a suspended item in items.
        lambda g: g.publish("other", scope="acme"),
        lambda g: g.items["@nerve/deck"].update(availability="suspended", installedBy="default"),
    ])
    async def test_a_failure_keeps_the_last_good_catalog(self, gateway, state, fail):
        digest = gateway.publish("deck")
        library = gateway.library(state)
        try:
            first = await library.refresh()
            gateway.publish("deck", version=2)
            fail(gateway)
            assert await library.refresh() is first
        finally:
            await library.close()
        assert library.catalog is first
        assert library.cached(digest)
        assert parse_library(json.loads((state / "catalog.json").read_text())) == first

    @pytest.mark.asyncio
    async def test_a_document_of_4_mib_is_read(self, gateway, state):
        gateway.body = _padded(gateway.document(), 4 * 1024 * 1024)
        library = gateway.library(state)
        try:
            assert await library.refresh() is not None
        finally:
            await library.close()

    @pytest.mark.asyncio
    async def test_a_large_document_without_a_length_is_refused(self, state):
        body = _padded(FakeLibraryGateway().document(), 4 * 1024 * 1024 + 1)

        async def chunks():
            for start in range(0, len(body), 1024 * 1024):
                yield body[start:start + 1024 * 1024]

        library = GatewayLibrary(BASE, state, transport=httpx.MockTransport(
            lambda request: httpx.Response(200, content=chunks()),
        ))
        try:
            assert await library.refresh() is None
        finally:
            await library.close()

    @pytest.mark.asyncio
    async def test_a_refused_document_is_recorded(self, gateway, state):
        gateway.publish("deck")
        library = gateway.library(state)
        try:
            first = await library.refresh()
            document = gateway.document()
            document["items"][0]["version"] = "1"
            document["revision"] = "sha256:refused"
            gateway.body = json.dumps(document).encode()
            assert await library.refresh() is first
            assert library.read_revision == "sha256:refused"
            assert library.refusal == "library items[0].version is not a version number 1 to 2147483647"
            gateway.body = b"[]"
            await library.refresh()
            assert (library.read_revision, library.refusal) == ("", "library document is not an object")
            gateway.body = None
            await library.refresh()
        finally:
            await library.close()
        assert (library.read_revision, library.refusal) == (first.revision, "")

    @pytest.mark.asyncio
    async def test_the_last_good_catalog_holds_across_a_restart(self, gateway, state, db, unlocked, tmp_path):
        digest = gateway.publish("deck")
        library = gateway.library(state)
        await library.refresh()
        await library.close()

        gateway.error = httpx.ConnectError("refused")
        again = gateway.library(state)
        again.load()
        assert again.catalog == library.catalog
        assert again.read_revision == library.catalog.revision
        try:
            await again.refresh()
        finally:
            await again.close()
        assert again.catalog == library.catalog and again.cached(digest)
        mgr = _manager(tmp_path, db, again)
        assert [s.id for s in await mgr.discover()] == [DECK]

    def test_a_catalog_file_that_is_not_valid_is_not_used(self, state, caplog):
        state.mkdir()
        (state / "catalog.json").write_text("{not json", encoding="utf-8")
        library = GatewayLibrary(BASE, state)
        library.load()
        assert library.catalog is None
        (state / "catalog.json").write_text(json.dumps({"schemaVersion": 2}), encoding="utf-8")
        library.load()
        assert library.catalog is None
        (state / "catalog.json").write_bytes(json.dumps(_example()).encode("utf-16"))
        library.load()
        assert library.catalog is None
        (state / "catalog.json").unlink()
        (state / "catalog.json").mkdir()
        library.load()
        assert library.catalog is None
        assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 4

    @pytest.mark.parametrize("body", [
        pytest.param(json.dumps(_example()).encode("utf-16"), id="utf-16"),
        pytest.param(json.dumps(_example()).encode("utf-16-le"), id="utf-16-le"),
        pytest.param(json.dumps(_example()).encode("utf-32"), id="utf-32"),
        pytest.param(b"\xef\xbb\xbf" + json.dumps(_example()).encode(), id="utf-8 bom"),
        pytest.param(json.dumps(_example(), ensure_ascii=False).replace(
            "Slide deck", "Slide d\u00e9ck").encode("latin-1"), id="latin-1"),
        pytest.param(json.dumps(_example())[:-1].encode() + b', "x": NaN}', id="nan"),
        pytest.param(json.dumps(_example())[:-1].encode() + b', "x": Infinity}', id="infinity"),
        pytest.param(json.dumps(_example())[:-1].encode() + b', "x": [-Infinity]}', id="-infinity"),
    ])
    def test_the_decoder_takes_strict_utf8_json_only(self, body):
        with pytest.raises(LibraryError, match="^library document is not UTF-8 JSON$"):
            library_module._decode_json(body)

    def test_the_decoder_takes_utf8_text(self):
        body = json.dumps(_example(), ensure_ascii=False).replace("Slide deck", "Slide d\u00e9ck")
        decoded = library_module._decode_json(body.encode("utf-8"))
        assert parse_library(decoded).item("@nerve/slide-deck").name == "Slide d\u00e9ck"

    @pytest.mark.asyncio
    async def test_a_document_that_is_not_strict_json_keeps_the_last_good_one(self, gateway, state):
        gateway.publish("deck")
        library = gateway.library(state)
        try:
            first = await library.refresh()
            gateway.publish("deck", version=2)
            gateway.body = json.dumps(gateway.document()).encode("utf-16")
            assert await library.refresh() is first
            gateway.body = json.dumps(gateway.document())[:-1].encode() + b', "x": NaN}'
            assert await library.refresh() is first
        finally:
            await library.close()

    @pytest.mark.asyncio
    async def test_a_slow_gateway_is_a_failure(self, gateway, state, monkeypatch):
        monkeypatch.setattr(library_module, "FETCH_TIMEOUT_SECONDS", 0.05)
        gateway.delay = 5
        library = gateway.library(state)
        try:
            assert await library.refresh() is None
        finally:
            await library.close()

    @pytest.mark.asyncio
    async def test_one_warning_for_each_new_problem(self, gateway, state, caplog):
        gateway.status = 503
        library = gateway.library(state)
        caplog.set_level(logging.DEBUG, logger="nerve.skills.library")
        try:
            await library.refresh()
            await library.refresh()
            gateway.status = 429
            await library.refresh()
            gateway.status = 200
            await library.refresh()
        finally:
            await library.close()
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert warnings == [
            "MCP gateway library not read: MCP gateway answered HTTP 503",
            "MCP gateway library not read: MCP gateway answered HTTP 429",
        ]
        assert any(r.getMessage() == "MCP gateway library read again" for r in caplog.records)

    @pytest.mark.asyncio
    async def test_a_call_that_waits_uses_the_read_in_progress(self, gateway, state):
        gateway.delay = 0.01
        library = gateway.library(state)
        try:
            results = await asyncio.gather(*(library.refresh() for _ in range(3)))
            assert gateway.paths() == ["/library"]
            assert all(result is results[0] for result in results)
            await library.refresh()
            assert gateway.paths() == ["/library", "/library"]
        finally:
            await library.close()

    @pytest.mark.asyncio
    async def test_the_revision_is_not_logged(self, gateway, state, caplog):
        caplog.set_level(logging.DEBUG, logger="nerve.skills.library")
        document = gateway.document()
        document["revision"] = "rev\n\x1b[31mINJECTED" + "x" * 1000
        gateway.body = json.dumps(document).encode()
        library = gateway.library(state)
        try:
            assert (await library.refresh()).revision == document["revision"]
            document["items"] = [{"id": "@nerve/x"}]
            gateway.body = json.dumps(document).encode()
            await library.refresh()
        finally:
            await library.close()
        assert library.read_revision == document["revision"]
        assert any("MCP gateway library read: 0 item(s)" in r.getMessage() for r in caplog.records)
        assert not any("INJECTED" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_the_catalog_file_is_written_only_for_a_new_revision(self, gateway, state):
        gateway.publish("deck")
        library = gateway.library(state)
        writes = []
        save = library._save
        library._save = lambda payload: (writes.append(payload), save(payload))
        try:
            await library.refresh()
            await library.refresh()
            gateway.publish("deck", version=2)
            await library.refresh()
        finally:
            await library.close()
        assert [w["items"][0]["version"] for w in writes] == [1, 2]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("next_read", ["the same revision", "the gateway does not answer"])
    async def test_a_failed_save_is_tried_again_at_the_next_read(self, gateway, state, next_read):
        gateway.publish("deck")
        library = gateway.library(state)
        saves = []
        save = library._save

        def flaky(payload):
            saves.append(payload)
            if len(saves) == 1:
                raise OSError("No space left on device")
            save(payload)

        library._save = flaky
        try:
            await library.refresh()
            assert not library.catalog_file.exists()
            if next_read == "the gateway does not answer":
                gateway.status = 503
            await library.refresh()
            await library.refresh()
        finally:
            await library.close()
        assert len(saves) == 2
        assert json.loads(library.catalog_file.read_text()) == gateway.document()
        again = GatewayLibrary(BASE, state)
        again.load()
        assert again.catalog == library.catalog

    @pytest.mark.asyncio
    async def test_a_catalog_file_that_cannot_be_written_is_logged(self, gateway, state, caplog):
        state.mkdir()
        (state / "catalog.json").mkdir()
        library = gateway.library(state)
        try:
            assert await library.refresh() is not None
        finally:
            await library.close()
        assert any("not written" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_a_failure_in_the_scan_never_raises_and_runs_again(self, gateway, state, caplog):
        calls = []

        async def on_change():
            calls.append(True)
            if len(calls) == 1:
                raise RuntimeError("database is locked")

        gateway.publish("deck")
        library = gateway.library(state, on_change=on_change)
        try:
            assert await library.refresh() is not None
            assert any(r.getMessage() == "Library refresh failed" for r in caplog.records)
            await library.refresh()
            await library.refresh()
        finally:
            await library.close()
        assert len(calls) == 2


# --- The content -----------------------------------------------------------


class TestContent:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("serve", [
        pytest.param(lambda data: data + b"\x00" * 512, id="other bytes"),
        pytest.param(lambda data: data[:-512] + b"\x01" * 512, id="same size, other bytes"),
    ])
    async def test_bytes_that_are_not_the_digest_are_refused(
        self, gateway, state, caplog, serve, unpacks,
    ):
        digest = gateway.publish("deck")
        hexdigest = digest.removeprefix("sha256:")
        gateway.blob_body[hexdigest] = serve(gateway.blobs[hexdigest])
        changes = []

        async def on_change():
            changes.append(True)

        library = gateway.library(state, on_change=on_change)
        try:
            await library.refresh()
            assert not library.cached(digest)
            assert LibrarySource(library).list_skills() == []
            assert not (state / "cache").exists()
            await library.refresh()
            # Nerve opened no archive.
            assert unpacks == []
            del gateway.blob_body[hexdigest]
            await library.refresh()
        finally:
            await library.close()
        assert library.cached(digest)
        assert len(unpacks) == 1
        # The first read (a new catalog) and the fetch that came in later.
        assert len(changes) == 2
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1 and "not fetched" in warnings[0]

    @pytest.mark.asyncio
    async def test_a_size_that_is_not_the_size_of_the_item_is_refused(self, gateway, state, unpacks):
        digest = gateway.publish("deck")
        gateway.items[DECK]["size"] += 1
        library = gateway.library(state)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert library.catalog.item(DECK).digest == digest
        assert not library.cached(digest)
        assert unpacks == []

    @pytest.mark.asyncio
    async def test_a_value_that_nerve_does_not_know_leaves_the_item_out(self, gateway, state, caplog):
        """Values of a later schema leave one item out, not the document."""
        caplog.set_level(logging.INFO, logger="nerve.skills.library")
        for slug in ("a-agent", "c-future", "d-job", "e-deck"):
            gateway.publish(slug, kind="job-template" if slug == "d-job" else "skill")
        gateway.items["@nerve/a-agent"]["installedBy"] = "agent\nINJECTED"
        gateway.items["@nerve/c-future"].update(availability="pinned", installedBy="required")
        library = gateway.library(state)
        source = LibrarySource(library)
        try:
            await library.refresh()
            await library.refresh()
        finally:
            await library.close()
        assert len(library.catalog.items) == 4
        assert gateway.paths() == [
            "/library", "/library/blobs/" + gateway.items["@nerve/e-deck"]["digest"][7:], "/library",
        ]
        assert [e.id for e in source.list_skills()] == ["@nerve/e-deck"]
        assert not source.required("@nerve/c-future")
        assert source.resolve("@nerve/a-agent") is None
        left_out = [r.getMessage() for r in caplog.records if "is left out" in r.getMessage()]
        assert left_out == [
            "Library item @nerve/a-agent is left out: Nerve does not know its installedBy",
            "Library item @nerve/c-future is left out: Nerve does not serve its availability",
            "Library item @nerve/d-job is left out: its kind is not skill",
        ]
        assert not any("INJECTED" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_an_archive_that_is_not_safe_is_not_cached(self, gateway, state):
        bad = gateway.publish("bad", archive=_raw_archive((_entry("scripts/run.sh"), b"rm")))
        good = gateway.publish("good")
        library = gateway.library(state)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert not library.cached(bad) and library.cached(good)
        assert [p.name for p in (state / "cache").iterdir()] == [good.removeprefix("sha256:")]
        assert [e.id for e in LibrarySource(library).list_skills()] == ["@nerve/good"]

    @pytest.mark.asyncio
    async def test_an_archive_over_1_mib_is_refused(self, gateway, state):
        digest = gateway.publish("deck")
        hexdigest = digest.removeprefix("sha256:")
        gateway.blob_body[hexdigest] = b"\x00" * (1024 * 1024 + 1)
        library = gateway.library(state)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert not library.cached(digest)

    @pytest.mark.asyncio
    async def test_an_archive_without_a_length_over_1_mib_is_refused(self, state):
        data = _archive({"SKILL.md": "s"})
        digest = _digest(data)
        document = FakeLibraryGateway()
        document.publish("deck", archive=data)

        sent = []

        async def chunks():
            # Without an end: Nerve stops reading after 1 MiB.
            while True:
                sent.append(64 * 1024)
                yield b"\x00" * (64 * 1024)

        def handler(request):
            if request.url.path == "/library":
                return httpx.Response(200, json=document.document())
            return httpx.Response(200, content=chunks())

        library = GatewayLibrary(BASE, state, transport=httpx.MockTransport(handler))
        try:
            await library.refresh()
        finally:
            await library.close()
        assert library.catalog is not None and not library.cached(digest)
        assert sum(sent) == 1024 * 1024 + 64 * 1024

    @pytest.mark.asyncio
    async def test_a_missing_archive_does_not_stop_the_others(self, gateway, state):
        first = gateway.publish("a-first")
        second = gateway.publish("b-second")
        gateway.blob_status[first.removeprefix("sha256:")] = 404
        library = gateway.library(state)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert not library.cached(first) and library.cached(second)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fail", [
        lambda g, hexdigest: g.blob_status.update({hexdigest: 503}),
        lambda g, hexdigest: g.blob_status.update({hexdigest: 429}),
        lambda g, hexdigest: setattr(g, "blob_error", httpx.ConnectError("refused")),
    ])
    async def test_a_gateway_that_does_not_answer_stops_the_fetches(self, gateway, state, fail):
        first = gateway.publish("a-first")
        second = gateway.publish("b-second")
        fail(gateway, first.removeprefix("sha256:"))
        library = gateway.library(state)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert gateway.paths() == ["/library", "/library/blobs/" + first.removeprefix("sha256:")]
        assert not library.cached(second)

    @pytest.mark.asyncio
    async def test_a_slow_archive_stops_the_fetches(self, gateway, state, monkeypatch):
        monkeypatch.setattr(library_module, "FETCH_TIMEOUT_SECONDS", 0.05)
        first = gateway.publish("a-first")
        gateway.publish("b-second")
        library = gateway.library(state)
        try:
            gateway.delay = 0.0
            original = gateway.__call__

            async def slow_blobs(request):
                if request.url.path.startswith("/library/blobs/"):
                    gateway.requests.append(request)
                    await asyncio.sleep(5)
                return await original(request)

            library._transport = httpx.MockTransport(slow_blobs)
            await library.refresh()
        finally:
            await library.close()
        assert gateway.paths() == ["/library", "/library/blobs/" + first.removeprefix("sha256:")]

    @pytest.mark.asyncio
    async def test_other_kinds_are_not_fetched(self, gateway, state):
        job = gateway.publish("job", kind="job-template")
        library = gateway.library(state)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert [item.id for item in library.catalog.items] == ["@nerve/job"]
        assert gateway.paths() == ["/library"]
        assert LibrarySource(library).list_skills() == []
        assert not library.folder(job).exists()

    @pytest.mark.asyncio
    async def test_a_digest_that_is_in_place_already(self, gateway, state):
        digest = gateway.publish("deck")
        library = gateway.library(state)
        data = gateway.blobs[digest.removeprefix("sha256:")]
        library.cache_dir.mkdir(parents=True)
        library.folder(digest).mkdir()
        (library.folder(digest) / "SKILL.md").write_text("in place", encoding="utf-8")
        library._unpack(digest, data)
        assert (library.folder(digest) / "SKILL.md").read_text() == "in place"
        assert [p.name for p in library.cache_dir.iterdir()] == [library.folder(digest).name]
        library.folder(digest).joinpath("SKILL.md").unlink()
        library.folder(digest).rmdir()
        library.cache_dir.joinpath(library.folder(digest).name).write_text("x")
        with pytest.raises(OSError):
            library._unpack(digest, data)
        assert [p.name for p in library.cache_dir.iterdir()] == [library.folder(digest).name]


# --- Garbage collection ----------------------------------------------------


def _age(path: Path, seconds: float = library_module.UNUSED_GRACE_SECONDS + 60) -> None:
    """Set the modification time of ``path`` ``seconds`` into the past."""
    when = time.time() - seconds
    os.utime(path, (when, when), follow_symlinks=False)


def _mtime(path: Path) -> float:
    return path.lstat().st_mtime


class TestUnusedContent:
    @pytest.mark.asyncio
    async def test_an_entry_that_nothing_names_for_a_day_is_removed(self, gateway, state):
        old = gateway.publish("deck")
        held: set[str] = set()
        library = gateway.library(state, held=lambda: held)
        try:
            await library.refresh()
            held.add(old)
            new = gateway.publish("deck", version=2)
            await library.refresh()
            assert library.cached(old) and library.cached(new)
            (state / "cache" / ".unpack-left").mkdir()
            (state / "cache" / "stray-file").write_text("x")
            (state / "cache" / ("f" * 64)).symlink_to(state)
            held.clear()
            # Younger than a day: everything stays.
            await library.refresh()
            assert len(list((state / "cache").iterdir())) == 5
            for entry in (state / "cache").iterdir():
                _age(entry)
            await library.refresh()
        finally:
            await library.close()
        assert [p.name for p in (state / "cache").iterdir()] == [new.removeprefix("sha256:")]
        assert state.exists()

    @pytest.mark.asyncio
    async def test_each_read_marks_the_folders_that_it_names(self, gateway, state):
        old = gateway.publish("deck")
        held: set[str] = set()
        library = gateway.library(state, held=lambda: held)
        try:
            await library.refresh()
            new = gateway.publish("deck", version=2)
            held.add(old)
            await library.refresh()
            for digest in (old, new):
                _age(library.folder(digest))
            # Also when the gateway does not answer.
            gateway.status = 503
            await library.refresh()
        finally:
            await library.close()
        for digest in (old, new):
            assert time.time() - _mtime(library.folder(digest)) < 60
            assert library.cached(digest)

    @pytest.mark.asyncio
    async def test_a_folder_that_another_process_marks_stays(self, gateway, state):
        """The gateway's process and a command beside it share the cache.
        Each marks the folders of its own sessions."""
        old = gateway.publish("deck")
        command_held = {old}
        daemon = gateway.library(state)
        command = gateway.library(state, held=lambda: command_held)
        try:
            await daemon.refresh()
            await command.refresh()
            gateway.publish("deck", version=2)
            _age(daemon.folder(old))
            await command.refresh()
            await daemon.refresh()
            assert daemon.cached(old)
            # The command ends: nothing marks the folder any more.
            command_held.clear()
            await command.close()
            _age(daemon.folder(old))
            await daemon.refresh()
        finally:
            await daemon.close()
            await command.close()
        assert not daemon.cached(old)

    @pytest.mark.asyncio
    async def test_a_failing_scan_still_marks_the_folders(self, gateway, state, caplog):
        """The marks keep a session's folder for another collector also while
        the scan of the holder fails."""
        old = gateway.publish("deck")

        async def failing_scan():
            raise RuntimeError("database is locked")

        holder = gateway.library(state, on_change=failing_scan, held=lambda: {old})
        collector = gateway.library(state)
        try:
            await holder.refresh()
            gateway.publish("deck", version=2)
            await collector.refresh()
            _age(holder.folder(old))
            await holder.refresh()
            assert any(r.getMessage() == "Library refresh failed" for r in caplog.records)
            assert time.time() - _mtime(holder.folder(old)) < 60
            await collector.refresh()
        finally:
            await holder.close()
            await collector.close()
        assert collector.cached(old)

    @pytest.mark.asyncio
    async def test_a_cache_step_that_fails_is_logged(self, gateway, state, caplog):
        def broken():
            raise RuntimeError("held sets are not readable")

        library = gateway.library(state, held=broken)
        try:
            assert await library.refresh() is not None
        finally:
            await library.close()
        assert any(r.getMessage() == "Library cache step failed" for r in caplog.records)

    @pytest.mark.asyncio
    async def test_a_cache_that_is_not_a_folder_is_logged(self, gateway, state, caplog):
        state.mkdir()
        (state / "cache").write_text("x")
        library = gateway.library(state)
        try:
            await library.refresh()
        finally:
            await library.close()
        assert any("Library cache" in r.getMessage() and "not read" in r.getMessage()
                   for r in caplog.records)

    @pytest.mark.asyncio
    async def test_a_folder_that_cannot_be_removed_is_logged(self, gateway, state, caplog, monkeypatch):
        digest = gateway.publish("deck")
        library = gateway.library(state)
        try:
            await library.refresh()
            gateway.items.clear()
            _age(library.folder(digest))

            def refuse(path):
                raise PermissionError("not allowed")

            monkeypatch.setattr(library_module.shutil, "rmtree", refuse)
            await library.refresh()
        finally:
            await library.close()
        assert any("not marked or removed" in r.getMessage() for r in caplog.records)


# --- The skill source ------------------------------------------------------


def _manager(tmp_path: Path, db, library: GatewayLibrary) -> SkillManager:
    (tmp_path / "ws" / "skills").mkdir(parents=True, exist_ok=True)
    return SkillManager(
        tmp_path / "ws", db, config_dir=tmp_path / "cfg", sources=[LibrarySource(library)],
    )


def _ctx(mgr: SkillManager, skill_set=None):
    from nerve.agent.tools.registry import ToolContext
    return ToolContext(session_id="test-session", skill_manager=mgr, skill_set=skill_set)


def _text(result) -> str:
    return result.content[0]["text"]


@pytest_asyncio.fixture
async def env(gateway, state, tmp_path, db, unlocked):
    """A manager with the library source. ``sets`` are the session skill
    sets whose folders stay."""
    sets: list = []
    library = gateway.library(state, held=lambda: {
        skill.digest for skill_set in sets for skill in skill_set.skills.values()
    })
    mgr = _manager(tmp_path, db, library)
    library._on_change = mgr.discover
    yield SimpleNamespace(gateway=gateway, library=library, mgr=mgr, db=db, sets=sets)
    await library.close()


class TestSource:
    @pytest.mark.asyncio
    async def test_the_catalog_names_the_skill_and_the_body_is_the_content(self, env):
        digest = env.gateway.publish("deck", {
            "SKILL.md": _skill_md("deck", 1), "references/guide.md": "Guide.",
        })
        await env.library.refresh()

        [meta] = await env.mgr.discover()
        assert (meta.id, meta.source, meta.name, meta.description, meta.version) == (
            DECK, "library", "Catalog deck", "Catalog text of deck.", "1",
        )
        assert await env.mgr.get_enabled_summaries() == [{
            "id": DECK, "name": "Catalog deck", "description": "Catalog text of deck.",
            "source": "library",
        }]
        skill = await env.mgr.get_skill(DECK)
        assert (skill.name, skill.content, skill.digest) == ("Catalog deck", "Use deck 1.", digest)
        result = _text(await skill_get_handler(_ctx(env.mgr, env.mgr.session_skill_set()), {"name": DECK}))
        assert result.startswith("# Skill: Catalog deck (v1)\n\nSource: library (read only)")
        assert "  - `references/guide.md`" in result
        [usage] = await env.db.get_skill_usage(DECK)
        assert (usage["source"], usage["version"], usage["digest"]) == ("library", "1", digest)
        assert _text(await skill_read_reference_handler(
            _ctx(env.mgr), {"name": DECK, "path": "guide.md"},
        )) == "Guide."

    @pytest.mark.asyncio
    async def test_the_tools_list_and_read_each_file_of_the_wide_version(self, env):
        """skill_get lists each file other than SKILL.md, as a path relative
        to the skill folder. skill_read_reference gives the text of a text
        file at any depth, and the path and the size of an image."""
        files = _stored(json.loads(WIDE_FILES.read_bytes()))
        digest = env.gateway.publish("deck", archive=WIDE_ARCHIVE.read_bytes())
        await env.library.refresh()
        await env.mgr.discover()
        ctx = _ctx(env.mgr, env.mgr.session_skill_set())
        result = _text(await skill_get_handler(ctx, {"name": DECK}))
        listed = [line[len("  - `"):-1] for line in result.splitlines() if line.startswith("  - `")]
        assert listed == ["assets/dot.png", "assets/logo.svg", "docs/a/b/c/deep.md", "guide.md"]

        async def read(path: str) -> str:
            return _text(await skill_read_reference_handler(ctx, {"name": DECK, "path": path}))

        for path in ("guide.md", "docs/a/b/c/deep.md", "assets/logo.svg"):
            assert await read(path) == files[path].decode("utf-8")
        image = await read("assets/dot.png")
        real = (env.library.folder(digest) / "assets" / "dot.png").resolve()
        assert f"assets/dot.png of the skill {DECK} is a binary file of 70 bytes" in image
        assert f"The file is at {real}." in image
        assert await read("../../outside.md") == f"Reference not found: {DECK}/../../outside.md"

    @pytest.mark.asyncio
    async def test_items_of_both_scopes_are_served(self, env):
        """An item of the platform and an item of the organization with the
        same slug are two skills."""
        platform = env.gateway.publish("deck")
        own = env.gateway.publish("deck", {"SKILL.md": "---\nname: x\n---\nOwn deck.\n"}, scope="org")
        await env.library.refresh()
        metas = await env.mgr.discover()
        assert [(m.id, m.source) for m in metas] == [(DECK, "library"), ("@org/deck", "library")]
        assert (await env.mgr.get_skill(DECK)).digest == platform
        skill = await env.mgr.get_skill("@org/deck")
        assert (skill.name, skill.content, skill.digest) == ("Catalog deck", "Own deck.", own)

    @pytest.mark.asyncio
    async def test_a_suspended_item_is_not_served(self, env, caplog):
        """The organization suspends an item that the agent has: Nerve
        stops serving it and keeps the reason. Resume serves it again."""
        caplog.set_level(logging.INFO, logger="nerve.skills.library")
        env.gateway.publish("deck", scope="org")
        env.gateway.publish("notes")
        await env.library.refresh()
        assert [m.id for m in await env.mgr.discover()] == ["@nerve/notes", "@org/deck"]
        assert await env.mgr.toggle_skill("@org/deck", False)

        env.gateway.suspended["@org/deck"] = "The contacts are out of date."
        await env.library.refresh()
        catalog = env.library.catalog
        assert [item.id for item in catalog.items] == ["@nerve/notes"]
        assert catalog.suspended == (
            SuspendedItem("@org/deck", "Catalog deck", "The contacts are out of date."),
        )
        assert [s.id for s in LibrarySource(env.library).list_skills()] == ["@nerve/notes"]
        assert await env.mgr.get_skill("@org/deck") is None
        assert [s["id"] for s in await env.mgr.get_enabled_summaries()] == ["@nerve/notes"]
        assert "Library item @org/deck is suspended by the organization" in caplog.messages
        # The reason is text of the organization: the log leaves it out.
        assert not any("contacts" in m for m in caplog.messages)

        del env.gateway.suspended["@org/deck"]
        await env.library.refresh()
        assert env.library.catalog.suspended == ()
        assert (await env.mgr.get_skill("@org/deck")) is not None
        # The choice of a person holds across the suspension.
        assert not await env.mgr.is_enabled("@org/deck")

    @pytest.mark.asyncio
    async def test_the_frontmatter_of_a_library_skill_is_not_parsed(self, env, monkeypatch):
        """YAML aliases expand to millions of nodes when they are encoded:
        Nerve parses no frontmatter of a library skill and uses none of its
        keys."""
        levels = ["a: &a [" + ", ".join(["x"] * 10) + "]"]
        for name, prev in zip("bcdef", "abcde"):
            levels.append(f"{name}: &{name} [" + ", ".join([f"*{prev}"] * 10) + "]")
        skill_md = (
            "---\nname: Front name\ndescription: Front text.\nversion: 9.9.9\n"
            "disable-model-invocation: true\nuser-invocable: false\nallowed-tools: Bash\n"
            + "\n".join(levels) + "\n---\n\nThe body.\n"
        )
        env.gateway.publish("deck", {"SKILL.md": skill_md})

        def no_yaml(*args, **kwargs):
            raise AssertionError("the frontmatter of a library skill is parsed")

        monkeypatch.setattr(manager_module.yaml, "safe_load", no_yaml)
        start = time.monotonic()
        await env.library.refresh()
        [meta] = await env.mgr.discover()
        assert time.monotonic() - start < 2
        assert (meta.name, meta.description, meta.version) == (
            "Catalog deck", "Catalog text of deck.", "1",
        )
        assert (meta.model_invocable, meta.user_invocable, meta.allowed_tools, meta.metadata) == (
            True, True, None, {},
        )
        row = await env.db.get_skill_row(DECK)
        assert (row["metadata"], row["allowed_tools"]) == ("{}", None)
        skill = await env.mgr.get_skill(DECK)
        assert (skill.content, skill.raw, skill.metadata) == ("The body.", skill_md, {})
        held = env.mgr.session_skill_set()
        assert held.get(DECK).model_invocable
        assert "The body." in _text(await skill_get_handler(_ctx(env.mgr, held), {"name": DECK}))

    @pytest.mark.asyncio
    async def test_a_live_read_before_the_next_scan_uses_the_catalog(self, env):
        """A new version that no scan saw yet: the values of the source."""
        env.gateway.publish("deck")
        await env.library.refresh()
        env.library._on_change = None
        new = env.gateway.publish("deck", {"SKILL.md": "---\nname: Front\n---\nNew.\n"}, version=2)
        env.gateway.items[DECK]["name"] = "Catalog deck two"
        await env.library.refresh()
        skill = await env.mgr.get_skill(DECK)
        assert (skill.name, skill.description, skill.version, skill.digest, skill.content) == (
            "Catalog deck two", "Catalog text of deck.", "2", new, "New.",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("skill_md", "content"), [
        ("Only the body.\n", "Only the body.\n"),
        ("---\nname: x\n---\nThe body.\n", "The body."),
        ("---\r\nname: x\r\n---\r\nThe body.\r\n", "The body."),
        ("---\n---\nThe body.\n", "The body."),
        # A Markdown rule or a dash run is not a delimiter line.
        ("-----\nKeep this.\n---\nAnd this.\n", "-----\nKeep this.\n---\nAnd this.\n"),
        ("---\nKeep this: a --- b.\n", "---\nKeep this: a --- b.\n"),
        ("--- \nname: x\n---\nKeep.\n", "--- \nname: x\n---\nKeep.\n"),
        ("Intro.\n---\nname: x\n---\nKeep.\n", "Intro.\n---\nname: x\n---\nKeep.\n"),
        ("---\nname: x\n--- \nKeep: a ---b.\n", "---\nname: x\n--- \nKeep: a ---b.\n"),
    ])
    async def test_only_exact_delimiter_lines_open_and_close_the_frontmatter(
        self, env, skill_md, content,
    ):
        env.gateway.publish("deck", {"SKILL.md": skill_md})
        await env.library.refresh()
        assert (await env.mgr.get_skill(DECK)).content == content

    @pytest.mark.asyncio
    async def test_qualified_ids_only_and_read_only(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        source = LibrarySource(env.library)
        assert (source.name, source.label, source.read_only) == ("library", "your organization", True)
        assert source.accepts(DECK) and not source.accepts("deck")
        assert source.resolve("deck") is None and source.resolve("@nerve/other") is None
        assert source.resolve(DECK).path == env.library.folder(env.gateway.items[DECK]["digest"])
        await env.mgr.discover()
        with pytest.raises(ReadOnlySkillError, match=READ_ONLY):
            await env.mgr.update_skill(DECK, "changed")
        with pytest.raises(ReadOnlySkillError, match=READ_ONLY):
            await env.mgr.delete_skill(DECK)
        with pytest.raises(ReadOnlySkillError):
            await env.mgr.create_skill(DECK, "x")

    @pytest.mark.asyncio
    async def test_a_failed_delete_after_a_404_is_tried_again(self, env):
        """A 404 takes the items out of the index at once, also while
        catalog.json cannot be removed."""
        env.gateway.publish("deck")
        await env.library.refresh()
        assert await env.db.get_skill_row(DECK) is not None
        forgets = []
        forget = env.library._forget

        def flaky():
            forgets.append(True)
            if len(forgets) == 1:
                raise PermissionError("Read-only file system")
            forget()

        env.library._forget = flaky
        env.gateway.status = 404
        await env.library.refresh()
        assert env.library.catalog_file.exists()
        assert await env.db.get_skill_row(DECK) is None
        assert env.mgr.session_skill_set().skills == {}
        await env.library.refresh()
        assert not env.library.catalog_file.exists()
        assert await env.db.get_skill_row(DECK) is None
        assert len(forgets) == 2
        again = GatewayLibrary(BASE, env.library.state_dir)
        again.load()
        assert again.catalog is None

    @pytest.mark.asyncio
    async def test_no_catalog_gives_no_skills(self, env):
        assert LibrarySource(env.library).list_skills() == []
        assert LibrarySource(env.library).resolve(DECK) is None
        assert await env.mgr.discover() == []

    @pytest.mark.asyncio
    async def test_a_locked_instance_reads_the_library(self, env, monkeypatch, tmp_path):
        platform = tmp_path / "cfg" / "skills" / "guide"
        platform.mkdir(parents=True)
        (platform / "SKILL.md").write_text("---\nname: guide\n---\nGuide.\n")
        env.gateway.publish("deck")
        await env.library.refresh()
        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))

        assert [s.id for s in await env.mgr.discover()] == [DECK]
        assert "Use deck" in _text(await skill_get_handler(
            _ctx(env.mgr, env.mgr.session_skill_set()), {"name": DECK},
        ))
        with pytest.raises(LockdownError):
            await env.mgr.toggle_skill(DECK, False)

    @pytest.mark.asyncio
    async def test_a_locked_instance_refuses_a_required_toggle_as_required(
        self, env, monkeypatch,
    ):
        env.gateway.publish("deck", installed_by="required")
        await env.library.refresh()
        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))
        with pytest.raises(RequiredSkillError, match="^Required by your organization$"):
            await env.mgr.toggle_skill(DECK, False)


class TestRequired:
    @pytest.mark.asyncio
    async def test_a_required_skill_is_on_and_cannot_be_toggled(self, env):
        env.gateway.publish("deck")
        await env.library.refresh()
        assert await env.mgr.toggle_skill(DECK, False) is True
        assert not await env.mgr.is_enabled(DECK)

        env.gateway.publish("deck", installed_by="required")
        await env.library.refresh()

        assert await env.mgr.is_enabled(DECK)
        assert (await env.db.get_skill_row(DECK))["enabled"]
        assert env.mgr._cache[DECK].enabled
        assert [s["id"] for s in await env.mgr.get_enabled_summaries()] == [DECK]
        held = env.mgr.session_skill_set()
        assert [s["id"] for s in await env.mgr.session_summaries(held)] == [DECK]
        for enabled in (False, True):
            with pytest.raises(RequiredSkillError, match="^Required by your organization$"):
                await env.mgr.toggle_skill(DECK, enabled)
        assert "Use deck" in _text(await skill_get_handler(_ctx(env.mgr, held), {"name": DECK}))

        # Back to Installed by default: the person's off choice applies again.
        env.gateway.publish("deck", installed_by="default")
        await env.library.refresh()
        assert not await env.mgr.is_enabled(DECK)
        assert not (await env.db.get_skill_row(DECK))["enabled"]
        assert await env.mgr.get_enabled_summaries() == []
        assert "turned off" in _text(await skill_get_handler(_ctx(env.mgr, held), {"name": DECK}))

    @pytest.mark.asyncio
    async def test_required_holds_while_the_current_content_is_missing(self, env):
        """The catalog says Required; the content of the current version
        does not come in. A session holds the older version."""
        env.gateway.publish("deck")
        await env.library.refresh()
        assert await env.mgr.toggle_skill(DECK, False)
        env.gateway.publish("deck", installed_by="required")
        await env.library.refresh()
        held = env.mgr.session_skill_set()
        env.sets.append(held)
        missing = env.gateway.publish("deck", version=2, installed_by="required")
        env.gateway.blob_status[missing.removeprefix("sha256:")] = 404
        await env.library.refresh()

        assert not env.library.cached(missing)
        assert await env.mgr.discover() == []
        assert await env.mgr.is_enabled(DECK)
        for enabled in (False, True):
            with pytest.raises(RequiredSkillError):
                await env.mgr.toggle_skill(DECK, enabled)
        assert "Use deck 1." in _text(await skill_get_handler(_ctx(env.mgr, held), {"name": DECK}))
        assert (await env.db.get_skill_preferences())[DECK] is False

        # Installed by default again, the content still missing: the off
        # choice applies again.
        env.gateway.publish("deck", version=2, installed_by="default")
        await env.library.refresh()
        assert not await env.mgr.is_enabled(DECK)
        assert "turned off" in _text(await skill_get_handler(_ctx(env.mgr, held), {"name": DECK}))

    @pytest.mark.asyncio
    async def test_the_skills_page_gets_409(self, env, monkeypatch, bypass_auth):
        from nerve.gateway import server
        from nerve.gateway.routes import _deps as deps_module

        env.gateway.publish("deck", installed_by="required")
        await env.library.refresh()

        @asynccontextmanager
        async def no_lifespan(_app):
            yield

        monkeypatch.setattr(
            deps_module, "_deps",
            deps_module.RouteDeps(engine=SimpleNamespace(_skill_manager=env.mgr), db=env.db),
        )
        monkeypatch.setattr(server, "lifespan", no_lifespan)
        app = bypass_auth(server.create_app())
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
        ) as http:
            toggle = await http.patch(f"/api/skills/{DECK}/toggle", json={"enabled": False})
            listed = (await http.get("/api/skills")).json()["skills"]
            put = await http.put(f"/api/skills/{DECK}", json={"content": "x"})
        assert (toggle.status_code, toggle.json()) == (409, {"detail": "Required by your organization"})
        assert [(s["id"], s["source"], bool(s["enabled"])) for s in listed] == [(DECK, "library", True)]
        assert (put.status_code, put.json()["detail"]) == (403, READ_ONLY)

    @pytest.mark.asyncio
    async def test_a_string_that_is_not_an_id_is_never_required(self, env):
        assert env.mgr._required_by("../x") is None


class TestSessionSet:
    @pytest.mark.asyncio
    async def test_overlapping_turns_distinguish_releases_with_the_same_files(self, env):
        files = {"SKILL.md": "Shared body."}
        digest = env.gateway.publish("deck", files)
        await env.library.refresh()
        first = env.mgr.session_skill_set()
        assert env.gateway.publish("deck", files, version=2) == digest
        env.gateway.items[DECK].update(name="Renamed", description="New prompt text.")
        await env.library.refresh()
        second = env.mgr.session_skill_set()
        assert sum("/blobs/" in req.url.path for req in env.gateway.requests) == 1
        for held, version, name, description in [
            (first, "1", "Catalog deck", "Catalog text of deck."),
            (second, "2", "Renamed", "New prompt text."),
        ]:
            [prompt] = await env.mgr.session_summaries(held)
            assert (prompt["name"], prompt["description"]) == (name, description)
            result = _text(await skill_get_handler(_ctx(env.mgr, held), {"name": DECK}))
            assert result.startswith(f"# Skill: {name} (v{version})")
        usage = await env.db.get_skill_usage(DECK)
        assert {(u["version"], u["digest"]) for u in usage} == {("1", digest), ("2", digest)}

    @pytest.mark.asyncio
    async def test_an_old_session_keeps_its_version(self, env):
        old = env.gateway.publish("deck", {
            "SKILL.md": "---\nname: x\n---\nOld body.\n", "references/r.md": "Old ref.",
        })
        await env.library.refresh()
        old_set = env.mgr.session_skill_set()
        env.sets.append(old_set)
        new = env.gateway.publish("deck", {"SKILL.md": "New body.\n"}, version=2)
        env.gateway.items[DECK]["name"] = "Catalog deck two"
        await env.library.refresh()
        new_set = env.mgr.session_skill_set()

        assert old_set.get(DECK).path == env.library.folder(old)
        assert new_set.get(DECK).path == env.library.folder(new)
        old_result = _text(await skill_get_handler(_ctx(env.mgr, old_set), {"name": DECK}))
        new_result = _text(await skill_get_handler(_ctx(env.mgr, new_set), {"name": DECK}))
        assert old_result.startswith("# Skill: Catalog deck (v1)") and "Old body." in old_result
        assert new_result.startswith("# Skill: Catalog deck two (v2)") and "New body." in new_result
        assert _text(await skill_read_reference_handler(
            _ctx(env.mgr, old_set), {"name": DECK, "path": "r.md"},
        )) == "Old ref."
        usage = sorted(
            (u["version"], u["digest"]) for u in await env.db.get_skill_usage(DECK)
        )
        assert usage == [("1", old), ("2", new)]

    @pytest.mark.asyncio
    async def test_a_session_that_holds_a_suspended_skill_does_not_get_it(self, env):
        """The organization suspends an enabled skill during a session. The
        session holds the release, but its tools refuse the skill until the
        organization resumes it. The person's on or off choice stays."""
        org = "@org/deck"
        env.gateway.publish("deck", {
            "SKILL.md": "Org body.\n", "references/r.md": "Org ref.",
        }, scope="org")
        env.gateway.publish("notes")
        await env.library.refresh()
        held = env.mgr.session_skill_set()
        env.sets.append(held)
        assert await env.mgr.is_enabled(org)

        env.gateway.suspended[org] = "The contacts are out of date."
        await env.library.refresh()
        assert held.get(org) is not None
        got = _text(await skill_get_handler(_ctx(env.mgr, held), {"name": org}))
        reference = _text(await skill_read_reference_handler(
            _ctx(env.mgr, held), {"name": org, "path": "r.md"},
        ))
        listed = _text(await skill_list_handler(_ctx(env.mgr, held), {}))
        for text in (got, reference):
            assert text == f"Skill {org} is not available. {SUSPENDED_MESSAGE}"
        assert org not in listed and "@nerve/notes" in listed
        assert await env.db.get_skill_usage(org) == []
        # Another skill of the same set works as before.
        assert "# Skill: Catalog notes" in _text(
            await skill_get_handler(_ctx(env.mgr, held), {"name": "@nerve/notes"}),
        )
        assert await env.mgr.is_enabled(org)

        del env.gateway.suspended[org]
        await env.library.refresh()
        assert "Org body." in _text(await skill_get_handler(_ctx(env.mgr, held), {"name": org}))
        assert org in _text(await skill_list_handler(_ctx(env.mgr, held), {}))

    @pytest.mark.asyncio
    async def test_a_suspended_skill_stays_held_back_after_its_install_is_removed(self, env):
        """The organization suspends an installed skill, then a person
        removes the install: the item is in neither member of the document,
        and the session that holds it still does not get it. A document
        that delivers the item again ends the hold."""
        org = "@org/deck"
        env.gateway.publish("deck", {
            "SKILL.md": "Org body.\n", "references/r.md": "Org ref.",
        }, installed_by="available", scope="org")
        env.gateway.installs[org] = "console"
        await env.library.refresh()
        held = env.mgr.session_skill_set()
        env.sets.append(held)

        env.gateway.suspended[org] = "Under review."
        await env.library.refresh()
        del env.gateway.installs[org]
        await env.library.refresh()
        catalog = env.library.catalog
        assert (catalog.item(org), catalog.suspended) == (None, ())
        listed = _text(await skill_list_handler(_ctx(env.mgr, held), {}))
        got = _text(await skill_get_handler(_ctx(env.mgr, held), {"name": org}))
        reference = _text(await skill_read_reference_handler(
            _ctx(env.mgr, held), {"name": org, "path": "r.md"},
        ))
        assert org not in listed
        for text in (got, reference):
            assert text == f"Skill {org} is not available. {SUSPENDED_MESSAGE}"

        # The organization resumes it and a person installs it again.
        del env.gateway.suspended[org]
        env.gateway.installs[org] = "agent"
        await env.library.refresh()
        assert "Org body." in _text(await skill_get_handler(_ctx(env.mgr, held), {"name": org}))
        assert _text(await skill_read_reference_handler(
            _ctx(env.mgr, held), {"name": org, "path": "r.md"},
        )) == "Org ref."
        assert org in _text(await skill_list_handler(_ctx(env.mgr, held), {}))

    @pytest.mark.asyncio
    async def test_a_suspension_in_the_saved_catalog_holds_the_skill_back(self, env, tmp_path):
        """A catalog that Nerve reads from catalog.json counts too."""
        org = "@org/deck"
        env.gateway.publish("deck", scope="org")
        env.gateway.suspended[org] = "Under review."
        await env.library.refresh()
        other = GatewayLibrary(BASE, env.library.state_dir)
        other.load()
        assert other.suspended_seen == {org}
        assert LibrarySource(other).withheld(org) == SUSPENDED_MESSAGE
        assert LibrarySource(other).withheld("@nerve/deck") is None

    @pytest.mark.asyncio
    async def test_the_list_without_a_session_leaves_out_a_suspended_skill_before_the_scan(self, env):
        env.gateway.publish("deck", scope="org")
        await env.library.refresh()
        await env.mgr.discover()
        env.library._on_change = None
        env.gateway.suspended["@org/deck"] = "Under review."
        await env.library.refresh()
        assert "@org/deck" in {row["id"] for row in await env.db.list_skills()}
        assert "@org/deck" not in {s["id"] for s in await env.mgr.get_enabled_summaries()}


# --- The engine ------------------------------------------------------------


@pytest.fixture
def external(monkeypatch):
    monkeypatch.setenv(AUTH_MODE_ENV, "external")


def _engine(
    tmp_path: Path, db, gateway: FakeLibraryGateway, *, offers: bool = False,
) -> tuple[AgentEngine, _RecordingBackend]:
    """An engine of external mode on the fake gateway. Without ``offers`` it
    does not read the skills that are not on the agent: that read runs in the
    background, so its request can arrive at any time in a test."""
    (tmp_path / "ws").mkdir(exist_ok=True)
    config = NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "codex": {"home_dir": str(tmp_path / "codex-home"), "model": "gpt-6-sol"},
        "mcp_gateway_url": BASE,
    })
    config.config_dir = tmp_path / "cfg"
    engine = AgentEngine(config, db)
    transport = httpx.MockTransport(gateway)
    engine._mcp_gateway = McpGatewayCatalog(BASE, transport=transport)
    engine._library._transport = transport
    if not offers:
        engine._library_offers = None
    backend = engine._backends["codex"] = _RecordingBackend(engine)
    return engine, backend


def _platform_skill(tmp_path: Path, slug: str, name: str) -> Path:
    """A platform skill in ``<tmp>/cfg/skills/<slug>``."""
    folder = tmp_path / "cfg" / "skills" / slug
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: The {slug} skill.\n---\n\nUse {slug}.\n",
        encoding="utf-8",
    )
    return folder


class _RebuildClient:
    """A client that the engine can build again: no buffered output."""

    def is_alive(self) -> bool:
        return True

    def buffer_used(self) -> int:
        return 0

    async def disconnect(self) -> None:
        pass


class _RebuildBackend(_RecordingBackend):
    async def create_client(self, spec):
        await super().create_client(spec)
        return _RebuildClient()


async def _initialize(engine: AgentEngine, **kwargs) -> None:
    with patch("nerve.memory.memu_bridge.MemUBridge", _NoMemory), \
         patch("nerve.memory.xmemory_bridge.XmemoryBridge", _NoMemory):
        await engine.initialize(**kwargs)


async def _session(engine: AgentEngine, db, session_id: str) -> None:
    await db.create_session(session_id, source="web", backend="codex", actor=None)
    await engine._get_or_create_client(session_id, "web", None)


class TestEngine:
    @pytest.mark.asyncio
    async def test_a_new_version_in_a_new_session(self, tmp_path, db, gateway, external, unlocked):
        from nerve.paths import library_dir

        old = gateway.publish("deck")
        engine, backend = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        try:
            assert engine._library.state_dir == library_dir()
            await _session(engine, db, "s1")
            assert "**Catalog deck** (`@nerve/deck`)" in backend.specs[0].system_prompt

            new = gateway.publish("deck", {"SKILL.md": "New body.\n"}, version=2)
            await _session(engine, db, "s2")
            first, second = backend.tool_contexts
            assert first.skill_set.get(DECK).digest == old
            assert second.skill_set.get(DECK).digest == new
            # The first session holds the old folder.
            assert engine._library.cached(old) and engine._library.cached(new)
            assert "Use deck 1." in _text(await skill_get_handler(first, {"name": DECK}))
            assert "New body." in _text(await skill_get_handler(second, {"name": DECK}))

            # An idle conversation no longer retains a released client's files.
            await engine._discard_client("s1")
            assert engine.session_skill_set("s1") is None
            _age(engine._library.folder(old))
            await engine._refresh_library()
            assert not engine._library.cached(old) and engine._library.cached(new)
        finally:
            await engine.shutdown()
        assert engine._library._client is None

    @pytest.mark.asyncio
    async def test_the_next_turn_adopts_synced_releases_in_the_same_chat(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        digest = gateway.publish("deck")
        engine, _ = _engine(tmp_path, db, gateway)
        backend = engine._backends["codex"] = _RebuildBackend(engine)
        await _initialize(engine)
        try:
            await _session(engine, db, "chat")
            first = backend.tool_contexts[0]
            client = engine.sessions.get_client("chat")
            gateway.items[DECK].update(version=2, name="Corrected deck")
            await engine._refresh_library()
            assert engine.sessions.get_client("chat") is client
            assert "Catalog deck (v1)" in _text(await skill_get_handler(first, {"name": DECK}))

            await engine._get_or_create_client("chat", "web", None)
            current = backend.tool_contexts[1]
            assert current.skill_set.get(DECK).digest == digest
            assert "**Corrected deck**" in backend.specs[1].system_prompt
            assert "Corrected deck (v2)" in _text(await skill_get_handler(current, {"name": DECK}))
            # Identical polls and a failed poll keep the current client.
            await engine._refresh_library()
            gateway.status = 503
            await engine._refresh_library()
            await engine._get_or_create_client("chat", "web", None)
            assert len(backend.specs) == 2

            gateway.status = 200
            del gateway.items[DECK]
            gateway.publish("notes")
            await engine._refresh_library()
            assert "Corrected deck (v2)" in _text(await skill_get_handler(current, {"name": DECK}))
            assert "next turn" in _text(await skill_get_handler(current, {"name": "@nerve/notes"}))
            await engine._get_or_create_client("chat", "web", None)
            assert DECK not in backend.specs[-1].system_prompt
            assert "@nerve/notes" in backend.specs[-1].system_prompt
            assert "Skill not found" in _text(await skill_get_handler(backend.tool_contexts[-1], {"name": DECK}))
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_an_archive_arriving_later_refreshes_the_client_after_background_work(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        digest = gateway.publish("deck")
        gateway.blob_status[digest.removeprefix("sha256:")] = 503
        engine, _ = _engine(tmp_path, db, gateway)
        backend = engine._backends["codex"] = _RebuildBackend(engine)
        await _initialize(engine)
        try:
            await _session(engine, db, "chat")
            assert DECK not in backend.specs[0].system_prompt
            revision = engine._library.catalog.revision
            gateway.blob_status.clear()
            await engine._refresh_library()
            assert engine._library.catalog.revision == revision
            await engine.agents.on_system_event("chat", SystemEvent("task_started", {
                "task_id": "bg", "task_type": "local_bash", "description": "build",
            }))
            await engine._get_or_create_client("chat", "web", None)
            assert len(backend.specs) == 1
            await engine.agents.on_system_event("chat", SystemEvent("task_notification", {
                "task_id": "bg", "status": "completed",
            }))
            await engine._get_or_create_client("chat", "web", None)
            assert DECK in backend.specs[1].system_prompt
            await engine._discard_client("chat", reason="idle_reap")
            assert engine.session_skill_set("chat") is None
            gateway.status = 404
            await engine._get_or_create_client("chat", "web", None)
            assert DECK not in backend.specs[2].system_prompt
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_failed_client_build_does_not_keep_a_release(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        gateway.publish("deck")
        engine, backend = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        try:
            with patch.object(backend, "create_client", side_effect=RuntimeError("unavailable")):
                with pytest.raises(RuntimeError, match="unavailable"):
                    await _session(engine, db, "chat")
            assert engine.session_skill_set("chat") is None
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_the_library_is_read_before_the_set_is_taken(self, tmp_path, db, gateway, external, unlocked):
        engine, backend = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        try:
            gateway.publish("deck")
            await _session(engine, db, "s1")
        finally:
            await engine.shutdown()
        assert set(backend.tool_contexts[0].skill_set.skills) == {DECK}

    @pytest.mark.asyncio
    async def test_startup_without_the_gateway_uses_the_last_good_catalog(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        gateway.publish("deck")
        engine, _ = _engine(tmp_path, db, gateway)
        await _initialize(engine)
        await engine.shutdown()

        gateway.error = httpx.ConnectError("refused")
        again, backend = _engine(tmp_path, db, gateway)
        await _initialize(again)
        try:
            await _session(again, db, "s1")
        finally:
            await again.shutdown()
        assert "`@nerve/deck`" in backend.specs[0].system_prompt

    @pytest.mark.asyncio
    async def test_the_periodic_read(self, tmp_path, db, gateway, external, unlocked):
        gateway.status = 503
        engine, _ = _engine(tmp_path, db, gateway)
        engine._MCP_CATALOG_REFRESH_SECONDS = 0.01
        await _initialize(engine)
        try:
            assert engine._library.catalog is None
            gateway.status = 200
            gateway.publish("deck")
            async with asyncio.timeout(2):
                while DECK not in engine._skill_manager._cache:
                    await asyncio.sleep(0.005)
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_a_command_beside_the_gateway_keeps_its_folder(
        self, tmp_path, db, gateway, external, unlocked,
    ):
        old = gateway.publish("deck")
        daemon, _ = _engine(tmp_path, db, gateway)
        command, command_backend = _engine(tmp_path, db, gateway)
        await _initialize(daemon)
        await _initialize(command, reconcile_agents=False, report_library=False)
        try:
            assert daemon._library.state_dir == command._library.state_dir
            await _session(command, db, "c1")
            gateway.publish("deck", {"SKILL.md": "New body.\n"}, version=2)
            await _session(daemon, db, "d1")
            _age(daemon._library.folder(old))
            # The command's read marks the folder of its session.
            await command._refresh_library()
            await daemon._refresh_library()
            assert daemon._library.cached(old)
            assert "Use deck 1." in _text(await skill_get_handler(
                command_backend.tool_contexts[0], {"name": DECK},
            ))
        finally:
            await command.shutdown()
            await daemon.shutdown()

    def test_local_mode_has_no_library(self, tmp_path, db, monkeypatch):
        monkeypatch.delenv(AUTH_MODE_ENV, raising=False)
        config = NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"), "mcp_gateway_url": BASE,
        })
        assert AgentEngine(config, db)._library is None

    @pytest.mark.asyncio
    async def test_local_mode_rebuild_takes_the_current_platform_skills(
        self, tmp_path, db, monkeypatch, unlocked,
    ):
        """Without the library, a new client of a session takes a new set."""
        monkeypatch.delenv(AUTH_MODE_ENV, raising=False)
        guide = _platform_skill(tmp_path, "guide", "Guide one")
        (tmp_path / "ws" / "skills").mkdir(parents=True)
        config = NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"),
            "codex": {"home_dir": str(tmp_path / "codex-home"), "model": "gpt-6-sol"},
        })
        engine = AgentEngine(config, db)
        engine._skill_manager = SkillManager(tmp_path / "ws", db, config_dir=tmp_path / "cfg")
        await engine._skill_manager.discover()
        backend = engine._backends["codex"] = _RebuildBackend(engine)
        assert engine._library is None
        await _session(engine, db, "s1")
        _platform_skill(tmp_path, "guide", "Guide two")
        _platform_skill(tmp_path, "notes", "Notes")
        await engine._skill_manager.discover()

        # A model change builds the client again.
        await engine._get_or_create_client("s1", "web", "gpt-6-luna")
        first, rebuilt = backend.tool_contexts
        assert rebuilt.skill_set is not first.skill_set
        assert set(rebuilt.skill_set.skills) == {"guide", "notes"}
        assert rebuilt.skill_set.get("guide").name == "Guide two"
        assert rebuilt.skill_set.get("guide").path == guide
        assert "**Guide two** (`guide`)" in backend.specs[1].system_prompt
        assert "**Notes** (`notes`)" in backend.specs[1].system_prompt
        # A discarded client keeps nothing, as before the library.
        await engine._discard_client("s1", reason="process_exit")
        assert engine.session_skill_set("s1") is None

    def test_external_mode_without_a_gateway_url_has_no_library(self, tmp_path, db, external):
        config = NerveConfig.from_dict({"workspace": str(tmp_path / "ws")})
        assert AgentEngine(config, db)._library is None

    @pytest.mark.asyncio
    async def test_held_digests(self, tmp_path, db, gateway, external, unlocked):
        digest = gateway.publish("deck")
        engine, _ = _engine(tmp_path, db, gateway)
        assert engine._held_library_digests() == set()
        await _initialize(engine)
        try:
            assert engine._held_library_digests() == {digest}
            engine._skill_manager._entries.clear()
            assert engine._held_library_digests() == set()
            await engine._skill_manager.discover()
            await _session(engine, db, "s1")
            engine._skill_manager._entries.clear()
            assert engine._held_library_digests() == {digest}
        finally:
            await engine.shutdown()

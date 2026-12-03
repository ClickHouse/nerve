"""Skills from the library of the MCP gateway, for external mode.

In external mode (``NERVE_AUTH_MODE=external``) with ``mcp_gateway_url`` set,
the organization that runs the agent can give it skills from its library.
Nerve reads ``GET <mcp_gateway_url>/library`` when it starts, before each new
session, and at the interval of the MCP catalog. The gateway identifies the
agent from the connection, so the request carries no credential. A self-hosted
instance does not read the library.

- The document lists the agent's items, sorted by id. Nerve refuses a whole
  document that is not valid and keeps the last good one. It ignores unknown
  members. HTTP 404 means that the gateway offers no library: no items.
- Nerve keeps the last good document in ``<NERVE_HOME>/library/catalog.json``
  and reads it at start, so a restart while the gateway does not answer keeps
  the skills.
- The content of each version is one uncompressed tar archive at
  ``GET <mcp_gateway_url>/library/blobs/<64 hex>``. Nerve checks its size and
  its SHA-256 against the item before it opens the archive, checks each
  entry, and unpacks it into ``<NERVE_HOME>/library/cache/<64 hex>/``. The
  files are read only, and the folder never changes after it is in place.
- :class:`LibrarySource` serves the items of kind ``skill`` whose content is
  in the cache, as read-only skills with qualified ids. The name, the
  description and the version come from the document. Nerve does not parse
  the frontmatter of a library ``SKILL.md``.
- An item with a kind, an availability or an ``installedBy`` that Nerve does
  not serve is left out; the rest of the document applies.

docs/config.md, "Skills from the MCP gateway", has the protocol.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import ipaddress
import json
import logging
import os
import re
import shutil
import tarfile
import tempfile
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx

from nerve.skills.sources import SkillEntry, SkillSource, is_qualified_id
from nerve.utils.fs import atomic_write_text

logger = logging.getLogger(__name__)

SOURCE_LIBRARY = "library"

LIBRARY_PATH = "/library"
BLOB_PATH = "/library/blobs/"
CATALOG_FILE = "catalog.json"
CACHE_DIR = "cache"
# The prefix of a folder that an unpack writes before it is in place.
UNPACK_PREFIX = ".unpack-"

SCHEMA_VERSION = 1
KIND_SKILL = "skill"
INSTALLED_BY_REQUIRED = "required"
INSTALLED_BY_DEFAULT = "default"
INSTALLED_BY_VALUES = frozenset({INSTALLED_BY_REQUIRED, INSTALLED_BY_DEFAULT})
# The availability values of an item that the agent gets.
DELIVERED_AVAILABILITY = frozenset({"default", "required"})

# A cache entry that no process of the instance marked for this time is
# removed. Each read of a process marks the folders that it names.
UNUSED_GRACE_SECONDS = 24 * 60 * 60

# The time limit of one request (the document or one archive), from the
# connection to the last byte. A new session waits for the read.
FETCH_TIMEOUT_SECONDS = 5.0

# Bounds of the document.
MAX_DOCUMENT_BYTES = 4 * 1024 * 1024
MAX_ITEMS = 200
MAX_SLUG_BYTES = 64
MAX_NAME_BYTES = 256
MAX_DESCRIPTION_BYTES = 1024
MAX_TAGS = 5
MAX_YANKED = 64
MAX_MANAGED_BY_NAME_BYTES = 256
MAX_MANAGED_BY_URL_BYTES = 2048

# Bounds of the content of one version.
MAX_ARCHIVE_BYTES = 1024 * 1024
MAX_FILES = 64
MAX_FILE_BYTES = 128 * 1024
MAX_PATH_BYTES = 100
# A file under references/ has 1 to 4 segments after "references".
MAX_REFERENCE_SEGMENTS = 4
SKILL_FILE = "SKILL.md"
REFERENCES_DIR = "references"
REFERENCE_SUFFIX = ".md"
READ_ONLY_FILE_MODE = 0o444

DIGEST_PREFIX = "sha256:"
DIGEST_RE = re.compile(r"sha256:[0-9a-f]{64}")
HEX_RE = re.compile(r"[0-9a-f]{64}")
SLUG_RE = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")
# ``@<scope>/<slug>``: the scope of a qualified skill id and a library slug.
ITEM_ID_RE = re.compile(r"@[a-z0-9][a-z0-9-]{0,62}/(?P<slug>[a-z0-9]+(-[a-z0-9]+)*)")
# MAJOR.MINOR.PATCH: digits, no leading zero except "0", at most 9 digits each.
VERSION_RE = re.compile(r"(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})")
# One segment of an archive path: no leading dot, so never "." or "..".
SEGMENT_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]*")

LOOPBACK_NAME = "localhost"


class LibraryError(Exception):
    """The gateway gave no document or archive, or one that is not valid.

    The message names the problem only. It never holds the response body or a
    path from an archive.
    """


@dataclass(frozen=True)
class ManagedBy:
    """Who manages the library of the agent, and where."""

    name: str
    url: str


@dataclass(frozen=True)
class LibraryItem:
    """One item of the document: its current version."""

    id: str
    kind: str
    name: str
    description: str
    tags: tuple[str, ...]
    availability: str
    installed_by: str
    version: str
    digest: str
    size: int
    yanked: tuple[str, ...]

    @property
    def required(self) -> bool:
        return self.installed_by == INSTALLED_BY_REQUIRED

    @property
    def usable(self) -> bool:
        """Whether Nerve serves the item as a skill. Nerve leaves out an item
        for which :attr:`left_out` gives a reason."""
        return self.left_out is None

    @property
    def left_out(self) -> str | None:
        """Why Nerve does not serve the item, ``None`` when it does: a kind,
        an availability or an ``installedBy`` that Nerve does not serve (a
        value of a later schema, for example), or a yanked current digest."""
        if self.kind != KIND_SKILL:
            return "its kind is not skill"
        if self.availability not in DELIVERED_AVAILABILITY:
            return "Nerve does not serve its availability"
        if self.installed_by not in INSTALLED_BY_VALUES:
            return "Nerve does not know its installedBy"
        if self.digest in self.yanked:
            return "its current version is yanked"
        return None


@dataclass(frozen=True)
class LibraryCatalog:
    """A valid document: the agent's items, in id order."""

    revision: str
    managed_by: ManagedBy | None
    items: tuple[LibraryItem, ...]

    def item(self, item_id: str) -> LibraryItem | None:
        return next((item for item in self.items if item.id == item_id), None)


# --- The document -------------------------------------------------------------


def _object(value: Any, field: str) -> dict:
    if not isinstance(value, dict):
        raise LibraryError(f"library {field} is not an object")
    return value


def _member(data: dict, key: str, field: str) -> Any:
    if key not in data:
        raise LibraryError(f"library {field}.{key} is missing")
    return data[key]


def _text(value: Any, field: str, *, min_bytes: int, max_bytes: int) -> str:
    if not isinstance(value, str):
        raise LibraryError(f"library {field} is not a string")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError:
        raise LibraryError(f"library {field} is not valid UTF-8") from None
    if not min_bytes <= size <= max_bytes:
        raise LibraryError(f"library {field} is not {min_bytes} to {max_bytes} bytes")
    return value


def _list(value: Any, field: str, max_len: int | None = None) -> list:
    if not isinstance(value, list):
        raise LibraryError(f"library {field} is not a list")
    if max_len is not None and len(value) > max_len:
        raise LibraryError(f"library {field} has more than {max_len} entries")
    return value


def _digest(value: Any, field: str) -> str:
    if not isinstance(value, str) or not DIGEST_RE.fullmatch(value):
        raise LibraryError(f"library {field} is not a sha256 digest")
    return value


def _console_url(value: Any, field: str) -> str:
    """An absolute ``https`` URL, or ``http`` for a loopback host."""
    url = _text(value, field, min_bytes=1, max_bytes=MAX_MANAGED_BY_URL_BYTES)
    if any(ch <= " " or ch == "\x7f" for ch in url):
        raise LibraryError(f"library {field} is not a URL")
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
    except ValueError:
        raise LibraryError(f"library {field} is not a URL") from None
    if parts.username is not None or parts.password is not None or not host:
        raise LibraryError(f"library {field} is not a URL with a host and no user")
    if parts.scheme == "https":
        return url
    if parts.scheme == "http" and _is_loopback(host):
        return url
    raise LibraryError(f"library {field} is not an https URL")


def _is_loopback(host: str) -> bool:
    """``localhost``, a name under ``.localhost``, or a loopback address."""
    if host == LOOPBACK_NAME or host.endswith("." + LOOPBACK_NAME):
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _managed_by(value: Any) -> ManagedBy | None:
    if value is None:
        return None
    data = _object(value, "managedBy")
    return ManagedBy(
        name=_text(
            _member(data, "name", "managedBy"), "managedBy.name",
            min_bytes=1, max_bytes=MAX_MANAGED_BY_NAME_BYTES,
        ),
        url=_console_url(_member(data, "url", "managedBy"), "managedBy.url"),
    )


def _ascending(values: list[str], field: str) -> tuple[str, ...]:
    """The values in strict ascending order, which also refuses a repeat."""
    for earlier, later in zip(values, values[1:]):
        if earlier >= later:
            raise LibraryError(f"library {field} is not in ascending order")
    return tuple(values)


def _item(value: Any, field: str) -> LibraryItem:
    data = _object(value, field)
    item_id = _member(data, "id", field)
    match = ITEM_ID_RE.fullmatch(item_id) if isinstance(item_id, str) else None
    if match is None or len(match["slug"]) > MAX_SLUG_BYTES:
        raise LibraryError(f"library {field}.id is not a valid item id")
    kind = _member(data, "kind", field)
    if not isinstance(kind, str) or not kind:
        raise LibraryError(f"library {field}.kind is not a non-empty string")
    tags = _list(_member(data, "tags", field), f"{field}.tags", MAX_TAGS)
    for index, tag in enumerate(tags):
        if not isinstance(tag, str) or not SLUG_RE.fullmatch(tag) or len(tag) > MAX_SLUG_BYTES:
            raise LibraryError(f"library {field}.tags[{index}] is not a valid tag")
    # A value that Nerve does not know leaves the item out (LibraryItem.left_out).
    availability = _member(data, "availability", field)
    if not isinstance(availability, str):
        raise LibraryError(f"library {field}.availability is not a string")
    installed_by = _member(data, "installedBy", field)
    if not isinstance(installed_by, str):
        raise LibraryError(f"library {field}.installedBy is not a string")
    version = _member(data, "version", field)
    if not isinstance(version, str) or not VERSION_RE.fullmatch(version):
        raise LibraryError(f"library {field}.version is not MAJOR.MINOR.PATCH")
    size = _member(data, "size", field)
    if type(size) is not int or not 1 <= size <= MAX_ARCHIVE_BYTES:
        raise LibraryError(f"library {field}.size is not 1 to {MAX_ARCHIVE_BYTES}")
    yanked = _list(_member(data, "yanked", field), f"{field}.yanked", MAX_YANKED)
    return LibraryItem(
        id=item_id,
        kind=kind,
        name=_text(
            _member(data, "name", field), f"{field}.name",
            min_bytes=1, max_bytes=MAX_NAME_BYTES,
        ),
        description=_text(
            _member(data, "description", field), f"{field}.description",
            min_bytes=0, max_bytes=MAX_DESCRIPTION_BYTES,
        ),
        tags=tuple(tags),
        availability=availability,
        installed_by=installed_by,
        version=version,
        digest=_digest(_member(data, "digest", field), f"{field}.digest"),
        size=size,
        yanked=_ascending(
            [_digest(d, f"{field}.yanked[{i}]") for i, d in enumerate(yanked)],
            f"{field}.yanked",
        ),
    )


def parse_library(payload: Any) -> LibraryCatalog:
    """Check a decoded document and return it.

    Raises :class:`LibraryError` for a document with a member that is missing
    or not valid, an id that repeats, or a value outside its bounds. Unknown
    members are ignored, ``supersedes`` too.
    """
    data = _object(payload, "document")
    schema = _member(data, "schemaVersion", "document")
    if type(schema) is not int or schema != SCHEMA_VERSION:
        raise LibraryError(f"library schemaVersion is not {SCHEMA_VERSION}")
    revision = _member(data, "revision", "document")
    if not isinstance(revision, str) or not revision:
        raise LibraryError("library revision is not a non-empty string")
    managed_by = _managed_by(_member(data, "managedBy", "document"))
    raw_items = _list(_member(data, "items", "document"), "items", MAX_ITEMS)
    items = tuple(_item(raw, f"items[{index}]") for index, raw in enumerate(raw_items))
    _ascending([item.id for item in items], "items")
    if managed_by is None and items:
        raise LibraryError("library managedBy is null, but items is not empty")
    return LibraryCatalog(revision=revision, managed_by=managed_by, items=items)


# --- The archive --------------------------------------------------------------


def _path_allowed(name: str, *, folder: bool) -> bool:
    """``SKILL.md``, or a ``.md`` file under ``references/`` (1 to 4
    segments under it). A folder is ``references`` or a folder under it that
    such a file can be in."""
    if len(name.encode("utf-8", "surrogateescape")) > MAX_PATH_BYTES:
        return False
    segments = name.split("/")
    if not all(SEGMENT_RE.fullmatch(segment) for segment in segments):
        return False
    if segments[0] != REFERENCES_DIR:
        return not folder and name == SKILL_FILE
    if folder:
        return len(segments) <= MAX_REFERENCE_SEGMENTS
    return 2 <= len(segments) <= 1 + MAX_REFERENCE_SEGMENTS and name.endswith(REFERENCE_SUFFIX)


def _checked_files(members: list[tarfile.TarInfo]) -> list[tarfile.TarInfo]:
    """The regular files of an archive, after the checks of every entry."""
    names: set[str] = set()
    files: list[tarfile.TarInfo] = []
    for index, member in enumerate(members):
        entry = f"archive entry {index}"
        if member.type in (tarfile.REGTYPE, tarfile.AREGTYPE):
            if not _path_allowed(member.name, folder=False):
                raise LibraryError(f"{entry} is not SKILL.md or a .md file under references/")
            if member.size > MAX_FILE_BYTES:
                raise LibraryError(f"{entry} is larger than {MAX_FILE_BYTES} bytes")
            files.append(member)
            if len(files) > MAX_FILES:
                raise LibraryError(f"archive has more than {MAX_FILES} files")
        elif member.type == tarfile.DIRTYPE:
            if not _path_allowed(member.name, folder=True):
                raise LibraryError(f"{entry} is not a folder under references/")
        else:
            raise LibraryError(f"{entry} is not a regular file or a folder")
        if member.name in names:
            raise LibraryError(f"{entry} repeats a path")
        names.add(member.name)
    file_names = {member.name for member in files}
    if SKILL_FILE not in file_names:
        raise LibraryError(f"archive has no {SKILL_FILE}")
    folders = {
        name.rsplit("/", depth)[0] for name in names for depth in range(1, name.count("/") + 1)
    }
    if folders & file_names:
        raise LibraryError("archive has a file with the path of a folder")
    return files


def unpack_archive(data: bytes, target: Path) -> None:
    """Check the archive ``data`` and unpack its files into ``target``, an
    empty folder. Blocking.

    Only regular files and folders, at the allowed paths, within the limits;
    each file valid UTF-8 with no NUL byte. A folder entry is checked and
    gives no folder of its own. The files are read only. Raises
    :class:`LibraryError` before it writes anything when a check fails.
    """
    if len(data) > MAX_ARCHIVE_BYTES:
        raise LibraryError(f"archive is larger than {MAX_ARCHIVE_BYTES} bytes")
    try:
        # "r:" reads an uncompressed archive only.
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tar:
            files = _checked_files(tar.getmembers())
            for index, member in enumerate(files):
                content = tar.extractfile(member).read()
                try:
                    content.decode("utf-8")
                except UnicodeDecodeError:
                    raise LibraryError(f"archive file {index} is not valid UTF-8") from None
                if b"\x00" in content:
                    raise LibraryError(f"archive file {index} has a NUL byte")
            tar.extractall(target, members=files, filter="data")
    except tarfile.TarError:
        raise LibraryError("archive is not a valid uncompressed tar archive") from None
    for member in files:
        os.chmod(target / member.name, READ_ONLY_FILE_MODE)


# --- The reader and the cache -------------------------------------------------


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def _decode_json(data: bytes) -> Any:
    """Strict UTF-8 JSON: no other encoding, no NaN or Infinity."""
    try:
        return json.loads(data.decode("utf-8"), parse_constant=_no_constant)
    except ValueError:
        # UnicodeDecodeError is a ValueError too.
        raise LibraryError("library document is not UTF-8 JSON") from None


async def _read_body(response: httpx.Response, max_bytes: int, what: str) -> bytes:
    """The body of a streamed response, refused when it is larger than
    ``max_bytes`` or has a content coding."""
    coding = response.headers.get("Content-Encoding", "identity").strip().lower()
    if coding != "identity":
        raise LibraryError(f"MCP gateway sent the {what} with a content coding")
    body = bytearray()
    # With no content coding, these are the bytes as sent.
    async for chunk in response.aiter_bytes():
        body += chunk
        if len(body) > max_bytes:
            raise LibraryError(f"MCP gateway {what} is larger than {max_bytes} bytes")
    return bytes(body)


class _NoLibrary(Exception):
    """The gateway answered 404: it offers no library."""


# The write of catalog.json that a read asks for and that waits: the decoded
# document to save, or _FORGET to remove the file.
_FORGET = object()


class _BlobError(LibraryError):
    """An archive that was not fetched. ``stop`` says that the gateway did
    not answer for this archive alone, so the read fetches no more."""

    def __init__(self, message: str, *, stop: bool):
        super().__init__(message)
        self.stop = stop


class GatewayLibrary:
    """Read the agent's library from the MCP gateway and keep its content.

    ``catalog`` is the last good document, ``None`` when there is none or the
    gateway offers no library. ``read_revision`` is the revision of the last
    document read, accepted or refused (``""`` for none), and ``refusal`` the
    reason when Nerve refused it (``""`` when it accepted it).

    After each read, :meth:`refresh` calls ``on_change`` when the items that
    it can serve changed. Then it marks the cache folder of each digest that
    the catalog or ``held()`` names (the digests that sessions and the last
    scan of the skills use), and removes each cache entry that no process
    marked for :data:`UNUSED_GRACE_SECONDS`. Another process that shares the
    cache (a command that runs beside the gateway) marks the folders of its
    own sessions at each of its reads.
    """

    def __init__(
        self,
        base_url: str,
        state_dir: Path,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        on_change: Callable[[], Awaitable[None]] | None = None,
        held: Callable[[], Iterable[str]] = tuple,
    ):
        base = base_url.rstrip("/")
        self.library_url = base + LIBRARY_PATH
        self._blob_url = base + BLOB_PATH
        self.state_dir = Path(state_dir)
        self.catalog_file = self.state_dir / CATALOG_FILE
        self.cache_dir = self.state_dir / CACHE_DIR
        self.catalog: LibraryCatalog | None = None
        self.read_revision = ""
        self.refusal = ""
        self._on_change = on_change
        self._held = held
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._lock = asyncio.Lock()
        self._reads = 0  # completed or failed reads
        self._error: str | None = None
        self._blob_errors: dict[str, str] = {}
        self._scan_due = False
        self._pending_write: Any = None
        self._write_error: str | None = None

    # The cache.

    def folder(self, digest: str) -> Path:
        """The cache folder of a digest."""
        return self.cache_dir / digest.removeprefix(DIGEST_PREFIX)

    def cached(self, digest: str) -> bool:
        """Whether the content of ``digest`` is in the cache. Blocking."""
        return os.path.isfile(self.folder(digest) / SKILL_FILE)

    def load(self) -> None:
        """Read the last good document from ``catalog.json``. Blocking.

        A file that is missing gives no catalog; a file that Nerve cannot
        read or that is not valid is logged and not used.
        """
        try:
            raw = self.catalog_file.read_bytes()
        except FileNotFoundError:
            return
        except OSError as e:
            logger.warning("Library catalog %s not read: %s", self.catalog_file, e)
            return
        try:
            catalog = parse_library(_decode_json(raw))
        except LibraryError as e:
            logger.warning("Library catalog %s not used: %s", self.catalog_file, e)
            return
        self.catalog = catalog
        self.read_revision = catalog.revision

    def _save(self, payload: Any) -> None:
        self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        atomic_write_text(self.catalog_file, json.dumps(payload), mode=0o600)

    def _forget(self) -> None:
        self.catalog_file.unlink(missing_ok=True)

    # The read.

    async def refresh(self) -> LibraryCatalog | None:
        """Read the document now, fetch the archives that the cache does not
        have, and return the last good catalog.

        A failure keeps the last good catalog. One read runs at a time. A
        call that waits while another call reads returns the result of that
        read, so a call waits for at most one read. Never raises.
        """
        reads = self._reads
        async with self._lock:
            if self._reads != reads:
                return self.catalog
            try:
                try:
                    changed = await self._read()
                    if self.catalog is not None:
                        changed = await self._fetch_missing(self.catalog) or changed
                    if (changed or self._scan_due) and self._on_change is not None:
                        # A scan that fails runs again at the next read.
                        self._scan_due = True
                        await self._on_change()
                        self._scan_due = False
                except Exception:  # noqa: BLE001 - a new session must not fail
                    logger.exception("Library refresh failed")
                await self._write_pending()
                # After every read, also when the scan failed: the marks keep
                # the folders of this process's sessions for other processes.
                try:
                    named = self._named()
                    await asyncio.to_thread(self._remove_unused, named)
                except Exception:  # noqa: BLE001 - the next read tries again
                    logger.exception("Library cache step failed")
            finally:
                self._reads += 1
            return self.catalog

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            # The gateway is at the link end of the machine. Nerve does not
            # reach it through a proxy, so the client ignores the proxy
            # environment variables.
            self._client = httpx.AsyncClient(
                transport=self._transport,
                timeout=FETCH_TIMEOUT_SECONDS,
                trust_env=False,
            )
        return self._client

    async def _read(self) -> bool:
        """Read the document. True when the catalog changed."""
        previous = self.catalog
        try:
            async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
                payload = await self._fetch_document()
        except _NoLibrary:
            if self._error is not None:
                logger.info("MCP gateway library read again")
                self._error = None
            logger.debug("MCP gateway offers no library (HTTP 404)")
            self.catalog = None
            self.read_revision = ""
            self.refusal = ""
            if previous is not None:
                self._pending_write = _FORGET
            return previous is not None
        except Exception as e:  # noqa: BLE001 - a failure keeps the last catalog
            self._failed(str(e) if isinstance(e, LibraryError) else (
                f"MCP gateway library request failed ({type(e).__name__})"
            ))
            return False
        try:
            catalog = parse_library(payload)
        except LibraryError as e:
            revision = payload.get("revision") if isinstance(payload, dict) else None
            self.read_revision = revision if isinstance(revision, str) else ""
            self.refusal = str(e)
            self._failed(f"document refused: {e}")
            return False
        if self._error is not None:
            logger.info("MCP gateway library read again")
            self._error = None
        self.read_revision = catalog.revision
        self.refusal = ""
        self.catalog = catalog
        if previous is not None and previous.revision == catalog.revision:
            return False
        self._pending_write = payload
        # The revision is opaque text of the gateway, so the log leaves it out.
        logger.info(
            "MCP gateway library read: %d item(s) (%s)",
            len(catalog.items), ", ".join(item.id for item in catalog.items) or "none",
        )
        for item in catalog.items:
            if item.left_out is not None:
                logger.info("Library item %s is left out: %s", item.id, item.left_out)
        return True

    async def _write_pending(self) -> None:
        """Save or remove ``catalog.json`` as a read asked. A write that fails
        waits, and each later read tries it again until it succeeds. Never
        raises."""
        pending = self._pending_write
        if pending is None:
            return
        forget = pending is _FORGET
        try:
            if forget:
                await asyncio.to_thread(self._forget)
            else:
                await asyncio.to_thread(self._save, pending)
        except Exception as e:  # noqa: BLE001 - the next read tries again
            error = f"{'not removed' if forget else 'not written'}: {e}"
            log = logger.debug if error == self._write_error else logger.warning
            log("Library catalog %s %s", self.catalog_file, error)
            self._write_error = error
            return
        self._pending_write = None
        if self._write_error is not None:
            logger.info("Library catalog %s is up to date again", self.catalog_file)
            self._write_error = None

    def _failed(self, error: str) -> None:
        # One warning for each new problem.
        log = logger.debug if error == self._error else logger.warning
        log("MCP gateway library not read: %s", error)
        self._error = error

    async def _fetch_document(self) -> Any:
        async with self._http().stream(
            "GET", self.library_url,
            headers={"Accept": "application/json", "Accept-Encoding": "identity"},
        ) as response:
            if response.status_code == 404:
                raise _NoLibrary()
            if response.status_code != 200:
                raise LibraryError(f"MCP gateway answered HTTP {response.status_code}")
            body = await _read_body(response, MAX_DOCUMENT_BYTES, "library document")
        return _decode_json(body)

    async def _fetch_missing(self, catalog: LibraryCatalog) -> bool:
        """Fetch the archive of each usable item that the cache does not
        have. True when one came in. A failed archive is left out until the
        next read."""
        fetched = False
        for item in catalog.items:
            if not item.usable or await asyncio.to_thread(self.cached, item.digest):
                continue
            try:
                async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
                    data = await self._fetch_blob(item)
                await asyncio.to_thread(self._unpack, item.digest, data)
            except Exception as e:  # noqa: BLE001 - the item is left out
                error = str(e) if isinstance(e, LibraryError) else (
                    f"request failed ({type(e).__name__})"
                )
                repeated = self._blob_errors.get(item.digest) == error
                log = logger.debug if repeated else logger.warning
                log("Library item %s %s not fetched: %s", item.id, item.version, error)
                self._blob_errors[item.digest] = error
                if not isinstance(e, LibraryError) or (isinstance(e, _BlobError) and e.stop):
                    # The gateway did not answer: the next read tries again.
                    break
                continue
            self._blob_errors.pop(item.digest, None)
            logger.info("Library item %s %s is in the cache", item.id, item.version)
            fetched = True
        return fetched

    async def _fetch_blob(self, item: LibraryItem) -> bytes:
        url = self._blob_url + item.digest.removeprefix(DIGEST_PREFIX)
        async with self._http().stream(
            "GET", url,
            headers={"Accept": "application/x-tar", "Accept-Encoding": "identity"},
        ) as response:
            if response.status_code != 200:
                raise _BlobError(
                    f"MCP gateway answered HTTP {response.status_code}",
                    stop=response.status_code == 429 or response.status_code >= 500,
                )
            data = await _read_body(response, MAX_ARCHIVE_BYTES, "archive")
        if len(data) != item.size:
            raise LibraryError("archive size is not the size of the item")
        if DIGEST_PREFIX + hashlib.sha256(data).hexdigest() != item.digest:
            raise LibraryError("archive SHA-256 is not the digest of the item")
        return data

    def _unpack(self, digest: str, data: bytes) -> None:
        """Unpack into a new folder in the cache, then rename it into place."""
        self.cache_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix=UNPACK_PREFIX, dir=self.cache_dir))
        try:
            unpack_archive(data, staging)
            try:
                os.rename(staging, self.folder(digest))
            except OSError:
                # Another process can have put the same digest in place.
                if not self.cached(digest):
                    raise
        finally:
            shutil.rmtree(staging, ignore_errors=True)

    def _named(self) -> set[str]:
        """The hex digests that the catalog or ``held()`` names. On the event
        loop, which owns the sets that ``held()`` reads."""
        named = {digest.removeprefix(DIGEST_PREFIX) for digest in self._held()}
        if self.catalog is not None:
            named.update(item.digest.removeprefix(DIGEST_PREFIX) for item in self.catalog.items)
        return named

    def _remove_unused(self, named: set[str]) -> None:
        """Mark the cache folder of each digest of ``named`` (set its
        modification time), and remove each other cache entry, also a folder
        that an unpack left behind, that no process marked for
        :data:`UNUSED_GRACE_SECONDS`. Blocking."""
        try:
            entries = list(self.cache_dir.iterdir())
        except FileNotFoundError:
            return
        except OSError as e:
            logger.warning("Library cache %s not read: %s", self.cache_dir, e)
            return
        oldest = time.time() - UNUSED_GRACE_SECONDS
        for entry in entries:
            try:
                if HEX_RE.fullmatch(entry.name) and entry.name in named:
                    os.utime(entry, follow_symlinks=False)
                    continue
                if entry.lstat().st_mtime > oldest:
                    continue
                if entry.is_dir() and not entry.is_symlink():
                    shutil.rmtree(entry)
                else:
                    entry.unlink()
            except OSError as e:
                logger.warning("Library cache entry %s not marked or removed: %s", entry.name, e)
                continue
            logger.info("Library cache: removed %s, which nothing used for a day", entry.name)


# --- The skill source ---------------------------------------------------------


class LibrarySource(SkillSource):
    """The items of the library as read-only skills: qualified ids, of kind
    ``skill``, current digest not yanked, content in the cache. A locked
    instance reads them too: each version passed the review of the
    organization."""

    name = SOURCE_LIBRARY
    label = "your organization"
    unavailable_hint = "Try again on the next turn after the library updates."
    read_only = True
    # The catalog gives the name, the description and the version; Nerve
    # does not parse the frontmatter of a library SKILL.md.
    reads_frontmatter = False

    def __init__(self, library: GatewayLibrary):
        self.library = library

    def accepts(self, skill_id: str) -> bool:
        return is_qualified_id(skill_id)

    def required(self, skill_id: str) -> bool:
        """From the catalog, also while the content of the current version
        is not in the cache."""
        catalog = self.library.catalog
        item = catalog.item(skill_id) if catalog is not None else None
        return item is not None and item.usable and item.required

    def _entry(self, item: LibraryItem) -> SkillEntry | None:
        if not item.usable or not self.library.cached(item.digest):
            return None
        return SkillEntry(
            item.id, self.name, self.library.folder(item.digest), item.digest,
            name=item.name, description=item.description, version=item.version,
            required=item.required,
        )

    def list_skills(self) -> list[SkillEntry]:
        catalog = self.library.catalog
        if catalog is None:
            return []
        return [entry for item in catalog.items if (entry := self._entry(item))]

    def resolve(self, skill_id: str) -> SkillEntry | None:
        catalog = self.library.catalog
        item = catalog.item(skill_id) if catalog is not None and self.accepts(skill_id) else None
        return self._entry(item) if item is not None else None

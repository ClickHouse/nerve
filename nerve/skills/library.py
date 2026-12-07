"""Skills from the library of the MCP gateway, for external mode.

In external mode (``NERVE_AUTH_MODE=external``) with ``mcp_gateway_url`` set,
the organization that runs the agent can give it skills from its library.
Nerve reads ``GET <mcp_gateway_url>/library`` when it starts, before each new
session, and at the interval of the MCP catalog. The gateway identifies the
agent from the connection, so the request carries no credential. A self-hosted
instance does not read the library.

- The document lists the agent's items, sorted by id. An item id is
  ``@nerve/<slug>`` for an item of the platform, or ``@org/<slug>`` for an
  item of the organization that runs the agent. The control plane keeps
  the installs and the pins of the agent and computes the document; Nerve
  stores no library state of its own. Nerve refuses a whole document that is
  not valid and keeps the last good one. It ignores unknown members. HTTP 404
  means that the gateway offers no library: no items.
- Each document has a ``generation`` that only goes up. Nerve keeps the
  document that it holds when a read or a write answer gives a lower
  generation, and sends the generation that it holds in ``min``.
- A person installs or removes an item, pins it to its current release, or
  makes it follow updates again through the write routes of the gateway
  (:meth:`GatewayLibrary.install`, :meth:`GatewayLibrary.remove`,
  :meth:`GatewayLibrary.pin`, :meth:`GatewayLibrary.follow`). The answer
  is the new document, which Nerve takes as the answer of a read. The
  control plane keeps the pins and decides at each read whether a pin is
  in effect; the document names the release that Nerve serves, and the
  current release that a pinned item offers (``latest``).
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
  not serve is left out; the rest of the document applies. An item id of
  another scope than ``nerve`` or ``org``, and an item with the availability
  ``suspended``, refuse the whole document.
- ``suspended`` lists the items that the agent would get if the
  organization had not suspended them, each with the reason of the
  organization. Such an item is not in ``items``, so Nerve does not serve it,
  also not to a session that holds it (:meth:`LibrarySource.withheld`); the
  Skills page shows the reason.
- ``proposals`` lists the decisions of the people of the organization on
  the proposals of the agent (``nerve/skills/library_proposals.py``). Nerve
  puts each decision into the session that made the proposal, one time.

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
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

import httpx

from nerve.skills.sources import SkillEntry, SkillSource
from nerve.utils.fs import atomic_write_text

logger = logging.getLogger(__name__)

SOURCE_LIBRARY = "library"

LIBRARY_PATH = "/library"
BLOB_PATH = "/library/blobs/"
CATALOG_FILE = "catalog.json"
# The lock of the save of catalog.json, beside it: one process at a time
# from the check of the saved generation to the rename.
CATALOG_LOCK_FILE = "catalog.lock"
# A save tries the lock this many times, with this wait between two tries
# (at most about 1 second), then leaves the document for the next read.
CATALOG_LOCK_ATTEMPTS = 10
CATALOG_LOCK_RETRY_SECONDS = 0.1
CACHE_DIR = "cache"
# The prefix of a folder that an unpack writes before it is in place.
UNPACK_PREFIX = ".unpack-"

SCHEMA_VERSION = 2
KIND_SKILL = "skill"
AVAILABILITY_REQUIRED = "required"
AVAILABILITY_DEFAULT = "default"
AVAILABILITY_AVAILABLE = "available"
# Levels that the contract never puts in an item of a document.
AVAILABILITY_NOT_AVAILABLE = "not_available"
AVAILABILITY_SUSPENDED = "suspended"
REFUSED_AVAILABILITY = frozenset({AVAILABILITY_NOT_AVAILABLE, AVAILABILITY_SUSPENDED})
INSTALLED_BY_REQUIRED = "required"
INSTALLED_BY_DEFAULT = "default"
# A member of the organization installed the item on this agent in the console.
INSTALLED_BY_CONSOLE = "console"
# A person installed the item on this agent from Nerve.
INSTALLED_BY_AGENT = "agent"
# The availability that each installedBy value goes with.
INSTALLED_BY_AVAILABILITY = {
    INSTALLED_BY_REQUIRED: AVAILABILITY_REQUIRED,
    INSTALLED_BY_DEFAULT: AVAILABILITY_DEFAULT,
    INSTALLED_BY_CONSOLE: AVAILABILITY_AVAILABLE,
    INSTALLED_BY_AGENT: AVAILABILITY_AVAILABLE,
}
INSTALLED_BY_VALUES = frozenset(INSTALLED_BY_AVAILABILITY)
# The availability values of an item that the agent gets.
DELIVERED_AVAILABILITY = frozenset(INSTALLED_BY_AVAILABILITY.values())

# The query parameter of the document request: the generation that Nerve
# holds.
GENERATION_PARAM = "min"
# The largest generation: the largest signed 64-bit value.
MAX_GENERATION = 2**63 - 1
# The scopes of the item ids: the items of the platform, and the items of
# the organization that runs the agent.
SCOPE_NERVE = "nerve"
SCOPE_ORG = "org"
LIBRARY_SCOPES = frozenset({SCOPE_NERVE, SCOPE_ORG})

# The reason of a pin that is not in effect, or "" for a pin in effect.
PIN_REASON_NONE = ""
# The pinned release is withdrawn.
PIN_REASON_WITHDRAWN = "withdrawn"
# The organization made the item Required.
PIN_REASON_REQUIRED = "required"
PIN_REASONS = frozenset({PIN_REASON_NONE, PIN_REASON_WITHDRAWN, PIN_REASON_REQUIRED})

# The write routes of the gateway: the item id is the rest of the path.
INSTALLS_PATH = "/library/installs/"
PINS_PATH = "/library/pins/"
# The route that takes a proposal of the agent (``POST``, a JSON body).
PROPOSALS_PATH = "/library/proposals"
# The query parameters of a pin: the release that the person saw, which
# must be the current release of the item.
PIN_DIGEST_PARAM = "digest"
PIN_VERSION_PARAM = "version"
# The person who makes a write: one canonical lower-case UUID, as for the
# inference principal header.
PRINCIPAL_HEADER = "X-Nerve-Library-Principal"
# A write has this media type and no body. A web page in the VM cannot send
# such a request without a CORS preflight, which the gateway does not answer.
WRITE_MEDIA_TYPE = "application/json"
# The most bytes of an error body of the gateway that Nerve reads.
MAX_ERROR_BYTES = 4096

# The reasons of an error answer of a write route (``{"reason": ...}``).
REASON_INVALID_REQUEST = "invalid_request"
REASON_PRINCIPAL_REFUSED = "principal_refused"
REASON_ITEM_NOT_AVAILABLE = "item_not_available"
REASON_ITEM_REQUIRED = "item_required"
REASON_RELEASE_CHANGED = "release_changed"
REASON_NOT_INSTALLED = "not_installed"
REASON_NOT_PINNED = "not_pinned"
REASON_LIMIT_EXCEEDED = "library_limit_exceeded"
REASON_WRITE_RATE_LIMITED = "write_rate_limited"
REASON_UNAVAILABLE = "library_unavailable"
# The per-agent limit of requests in progress of the gateway.
REASON_AGENT_REQUEST_LIMIT = "agent_request_limit"
# The gateway offers no library (HTTP 404). Nerve's own reason: a 404 of
# the gateway has no reason of the write table.
REASON_NO_LIBRARY = "no_library"
# Nerve's own reason: the install is done, and Nerve could not turn the
# skill on.
REASON_NOT_TURNED_ON = "not_turned_on"
GATEWAY_BAD_REQUEST = 400
GATEWAY_REFUSED = 403
GATEWAY_NOT_FOUND = 404
GATEWAY_CONFLICT = 409
GATEWAY_RATE_LIMITED = 429
GATEWAY_UNAVAILABLE = 503
# Each reason of a write route, with the only status that it goes with.
WRITE_REASON_STATUS = {
    REASON_INVALID_REQUEST: GATEWAY_BAD_REQUEST,
    REASON_PRINCIPAL_REFUSED: GATEWAY_REFUSED,
    REASON_ITEM_NOT_AVAILABLE: GATEWAY_CONFLICT,
    REASON_ITEM_REQUIRED: GATEWAY_CONFLICT,
    REASON_RELEASE_CHANGED: GATEWAY_CONFLICT,
    REASON_NOT_INSTALLED: GATEWAY_CONFLICT,
    REASON_NOT_PINNED: GATEWAY_CONFLICT,
    REASON_LIMIT_EXCEEDED: GATEWAY_CONFLICT,
    REASON_WRITE_RATE_LIMITED: GATEWAY_RATE_LIMITED,
    REASON_AGENT_REQUEST_LIMIT: GATEWAY_RATE_LIMITED,
    REASON_UNAVAILABLE: GATEWAY_UNAVAILABLE,
}
WRITE_REASONS = frozenset(WRITE_REASON_STATUS)
# The wait after a write that the gateway limited, in seconds: its
# Retry-After within these bounds, else the default.
DEFAULT_RETRY_AFTER_SECONDS = 1
MAX_RETRY_AFTER_SECONDS = 60
RETRY_AFTER_RE = re.compile(r"[0-9]{1,3}")
# The most objects and lists inside each other in a message of the gateway.
MAX_JSON_DEPTH = 4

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
MAX_MANAGED_BY_NAME_BYTES = 256
MAX_MANAGED_BY_URL_BYTES = 2048
MAX_SUSPEND_REASON_BYTES = 512
# The member ``proposals``: the decisions on the proposals of the agent.
MAX_DOCUMENT_PROPOSALS = 50
MAX_COMMENT_BYTES = 2000
PROPOSAL_APPROVED = "approved"
PROPOSAL_REJECTED = "rejected"
PROPOSAL_CHANGES_REQUESTED = "changes_requested"
PROPOSAL_DRAFTED = "drafted"
# The states of a decision. A document has no other state.
DECIDED_STATES = frozenset({
    PROPOSAL_APPROVED, PROPOSAL_REJECTED, PROPOSAL_CHANGES_REQUESTED, PROPOSAL_DRAFTED,
})
# The states of a decision that has a comment of 1 or more bytes.
COMMENTED_STATES = frozenset({PROPOSAL_REJECTED, PROPOSAL_CHANGES_REQUESTED})
# The time of a decision: RFC 3339 in UTC, in whole seconds.
DECIDED_AT_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
DECIDED_AT_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")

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
ITEM_ID_RE = re.compile(r"@(?P<scope>[a-z0-9][a-z0-9-]{0,62})/(?P<slug>[a-z0-9]+(-[a-z0-9]+)*)")
# The highest version number: the highest PostgreSQL integer. The control
# plane gives each version of an item the next number, from 1.
MAX_VERSION = 2**31 - 1
# The text form of a version number, as a query parameter holds it: decimal
# digits without a sign or a leading zero.
VERSION_TEXT_RE = re.compile(r"[1-9][0-9]{0,9}")
# One segment of an archive path: no leading dot, so never "." or "..".
SEGMENT_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]*")

LOOPBACK_NAME = "localhost"

# The answer of a skill tool for a skill that the organization suspended.
SUSPENDED_MESSAGE = (
    "Your organization suspended this skill. It is not available until the"
    " organization resumes it."
)


def is_library_item_id(value: object) -> bool:
    """Whether ``value`` is the id of a library item: ``@nerve/<slug>`` (an
    item of the platform) or ``@org/<slug>`` (an item of the organization
    that runs the agent), with a slug of at most :data:`MAX_SLUG_BYTES`
    bytes."""
    match = ITEM_ID_RE.fullmatch(value) if isinstance(value, str) else None
    return (
        match is not None
        and match["scope"] in LIBRARY_SCOPES
        and len(match["slug"]) <= MAX_SLUG_BYTES
    )


def is_org_item_id(value: object) -> bool:
    """Whether ``value`` is the id of an item of the organization:
    ``@org/<slug>``, with the rules of :func:`is_library_item_id`."""
    return is_library_item_id(value) and value.startswith(f"@{SCOPE_ORG}/")  # type: ignore[union-attr]


def item_slug(item_id: str) -> str:
    """The slug of a library item id: ``@org/deck`` gives ``deck``."""
    return item_id.split("/", 1)[1]


def is_proposal_id(value: object) -> bool:
    """Whether ``value`` is the id of a proposal: a canonical lower-case
    UUID other than the nil UUID."""
    return is_principal(value)


def is_principal(value: object) -> bool:
    """Whether ``value`` names a person for a write: a canonical lower-case
    UUID other than the nil UUID."""
    try:
        return isinstance(value, str) and str(UUID(value)) == value and UUID(value).int != 0
    except ValueError:
        return False


def is_version(value: object) -> bool:
    """Whether ``value`` is a version number: an ``int`` (not a ``bool``)
    from 1 to :data:`MAX_VERSION`."""
    return type(value) is int and 1 <= value <= MAX_VERSION


def parse_version(value: object) -> int | None:
    """The version number of its text form ``value`` (:data:`VERSION_TEXT_RE`),
    ``None`` for any other value."""
    if not isinstance(value, str) or not VERSION_TEXT_RE.fullmatch(value):
        return None
    number = int(value)
    return number if number <= MAX_VERSION else None


class LibraryError(Exception):
    """The gateway gave no document or archive, or one that is not valid.

    The message names the problem only. It never holds the response body or a
    path from an archive.
    """


class LibraryWriteError(Exception):
    """A write that the gateway did not take, or whose answer Nerve did not
    take. ``reason`` is one of :data:`WRITE_REASONS`,
    :data:`REASON_NO_LIBRARY` or :data:`REASON_NOT_TURNED_ON`: a reason of
    the gateway that Nerve does not know, a reason with another status than
    its own, or a failure without a reason, is :data:`REASON_UNAVAILABLE`.
    ``retry_after`` is the wait in seconds after a rate-limited write. Nothing
    else of the answer is kept."""

    def __init__(self, reason: str, *, retry_after: int | None = None):
        super().__init__(reason)
        self.reason = reason
        self.retry_after = retry_after


@dataclass(frozen=True)
class ManagedBy:
    """Who manages the library of the agent, and where."""

    name: str
    url: str


@dataclass(frozen=True)
class Pin:
    """The pin of an item on the agent. The control plane decides at each
    read whether it is in effect; ``reason`` says why it is not
    (:data:`PIN_REASON_WITHDRAWN`, :data:`PIN_REASON_REQUIRED`), ``""``
    while it is."""

    version: int
    in_effect: bool
    reason: str


@dataclass(frozen=True)
class Release:
    """A release of an item: the current release that a pinned item offers
    (``latest``)."""

    version: int
    digest: str
    size: int
    name: str
    description: str


@dataclass(frozen=True)
class LibraryItem:
    """One item of the document: the release that Nerve serves (the pinned
    one while the pin is in effect, else the current one)."""

    id: str
    kind: str
    name: str
    description: str
    tags: tuple[str, ...]
    availability: str
    installed_by: str
    version: int
    digest: str
    size: int
    pin: Pin | None = None
    # The current release while the pin is in effect and the current release
    # is higher; else None.
    latest: Release | None = None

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
        value of a later schema, for example)."""
        if self.kind != KIND_SKILL:
            return "its kind is not skill"
        if self.availability not in DELIVERED_AVAILABILITY:
            return "Nerve does not serve its availability"
        if self.installed_by not in INSTALLED_BY_VALUES:
            return "Nerve does not know its installedBy"
        return None


@dataclass(frozen=True)
class SuspendedItem:
    """An item that the organization suspended: the agent does not get it.
    ``reason`` is the text of the organization, which the Skills page shows
    as plain text."""

    id: str
    name: str
    reason: str


@dataclass(frozen=True)
class ProposalDecision:
    """The decision of a person of the organization on a proposal of the
    agent. It names no person. ``comment`` is the text of the reviewer
    (``""`` for none), which Nerve gives only as quoted text. ``version``
    is the version that an approval made, else ``None``."""

    id: str
    item: str
    state: str
    comment: str
    version: int | None
    decided_at: str


@dataclass(frozen=True)
class LibraryCatalog:
    """A valid document: the agent's items, in id order."""

    revision: str
    managed_by: ManagedBy | None
    items: tuple[LibraryItem, ...]
    # Only goes up. A document with a lower generation is older.
    generation: int = 0

    # The items that the agent would get if the organization had not
    # suspended them, in id order. Nerve does not serve them.
    suspended: tuple[SuspendedItem, ...] = ()

    # The decisions on the proposals of the agent of the last 14 days, the
    # newest first.
    proposals: tuple[ProposalDecision, ...] = ()

    def item(self, item_id: str) -> LibraryItem | None:
        return next((item for item in self.items if item.id == item_id), None)

    def is_suspended(self, item_id: str) -> bool:
        return any(entry.id == item_id for entry in self.suspended)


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


def _ascending(values: list[str], field: str) -> None:
    """The values in strict ascending order, which also refuses a repeat."""
    for earlier, later in zip(values, values[1:]):
        if earlier >= later:
            raise LibraryError(f"library {field} is not in ascending order")


def _tags(value: Any, field: str) -> tuple[str, ...]:
    """At most :data:`MAX_TAGS` slugs, in strict ascending order."""
    tags = _list(value, field, MAX_TAGS)
    for index, tag in enumerate(tags):
        if not isinstance(tag, str) or not SLUG_RE.fullmatch(tag) or len(tag) > MAX_SLUG_BYTES:
            raise LibraryError(f"library {field}[{index}] is not a valid tag")
    _ascending(tags, field)
    return tuple(tags)


def _version(value: Any, field: str) -> int:
    if not is_version(value):
        raise LibraryError(f"library {field} is not a version number 1 to {MAX_VERSION}")
    return value


def _size(value: Any, field: str) -> int:
    if type(value) is not int or not 1 <= value <= MAX_ARCHIVE_BYTES:
        raise LibraryError(f"library {field} is not 1 to {MAX_ARCHIVE_BYTES}")
    return value


def _name(data: dict, field: str) -> str:
    return _text(_member(data, "name", field), f"{field}.name", min_bytes=1, max_bytes=MAX_NAME_BYTES)


def _description(data: dict, field: str) -> str:
    return _text(
        _member(data, "description", field), f"{field}.description",
        min_bytes=0, max_bytes=MAX_DESCRIPTION_BYTES,
    )


def _pin(value: Any, version: int, availability: str, field: str) -> Pin | None:
    """``null``, or a pin with the rules of the contract: in effect without
    a reason and at the served ``version``; not in effect with the reason
    ``required`` exactly when the item is Required, or ``withdrawn`` at
    another version."""
    if value is None:
        return None
    data = _object(value, field)
    pin_version = _version(_member(data, "version", field), f"{field}.version")
    in_effect = _member(data, "inEffect", field)
    if not isinstance(in_effect, bool):
        raise LibraryError(f"library {field}.inEffect is not true or false")
    reason = _member(data, "reason", field)
    if not isinstance(reason, str) or reason not in PIN_REASONS:
        raise LibraryError(f"library {field}.reason is not a reason of a pin")
    if in_effect != (reason == PIN_REASON_NONE):
        raise LibraryError(f"library {field} has a reason exactly when it is not in effect")
    if in_effect and pin_version != version:
        raise LibraryError(f"library {field} is in effect at another version than the item")
    if (reason == PIN_REASON_REQUIRED) != (availability == AVAILABILITY_REQUIRED):
        raise LibraryError(f"library {field}.reason does not go with the availability")
    if reason == PIN_REASON_WITHDRAWN and pin_version == version:
        raise LibraryError(f"library {field} is withdrawn at the version of the item")
    return Pin(version=pin_version, in_effect=in_effect, reason=reason)


def _latest(value: Any, version: int, pin: Pin | None, field: str) -> Release | None:
    """``null``, or the current release of an item whose pin is in effect,
    higher than the served ``version``."""
    if value is None:
        return None
    if pin is None or not pin.in_effect:
        raise LibraryError(f"library {field} is set without a pin in effect")
    data = _object(value, field)
    latest_version = _version(_member(data, "version", field), f"{field}.version")
    if latest_version <= version:
        raise LibraryError(f"library {field}.version is not higher than the version")
    return Release(
        version=latest_version,
        digest=_digest(_member(data, "digest", field), f"{field}.digest"),
        size=_size(_member(data, "size", field), f"{field}.size"),
        name=_name(data, field),
        description=_description(data, field),
    )


def _item(value: Any, field: str) -> LibraryItem:
    data = _object(value, field)
    item_id = _member(data, "id", field)
    if not is_library_item_id(item_id):
        raise LibraryError(f"library {field}.id is not the id of a library item")
    kind = _member(data, "kind", field)
    if not isinstance(kind, str) or not kind:
        raise LibraryError(f"library {field}.kind is not a non-empty string")
    tags = _tags(_member(data, "tags", field), f"{field}.tags")
    # A value that Nerve does not know leaves the item out (LibraryItem.left_out).
    availability = _member(data, "availability", field)
    if not isinstance(availability, str):
        raise LibraryError(f"library {field}.availability is not a string")
    installed_by = _member(data, "installedBy", field)
    if not isinstance(installed_by, str):
        raise LibraryError(f"library {field}.installedBy is not a string")
    # A level that a document never has, and two values that Nerve knows
    # and that do not agree, break a rule of the contract: they refuse the
    # whole document.
    if availability in REFUSED_AVAILABILITY:
        raise LibraryError(f"library {field}.availability is {availability}")
    if (
        installed_by in INSTALLED_BY_VALUES
        and availability in DELIVERED_AVAILABILITY
        and INSTALLED_BY_AVAILABILITY[installed_by] != availability
    ):
        raise LibraryError(f"library {field}.installedBy does not go with its availability")
    version = _version(_member(data, "version", field), f"{field}.version")
    pin = _pin(_member(data, "pin", field), version, availability, f"{field}.pin")
    return LibraryItem(
        id=item_id,
        kind=kind,
        name=_name(data, field),
        description=_description(data, field),
        tags=tuple(tags),
        availability=availability,
        installed_by=installed_by,
        version=version,
        digest=_digest(_member(data, "digest", field), f"{field}.digest"),
        size=_size(_member(data, "size", field), f"{field}.size"),
        pin=pin,
        latest=_latest(_member(data, "latest", field), version, pin, f"{field}.latest"),
    )


def _suspended(value: Any) -> tuple[SuspendedItem, ...]:
    """The member ``suspended``: at most :data:`MAX_ITEMS` entries with a
    library item id, a name and a reason, in strict ascending id order."""
    entries = _list(value, "suspended", MAX_ITEMS)
    suspended = []
    for index, raw in enumerate(entries):
        field = f"suspended[{index}]"
        data = _object(raw, field)
        item_id = _member(data, "id", field)
        if not is_library_item_id(item_id):
            raise LibraryError(f"library {field}.id is not the id of a library item")
        suspended.append(SuspendedItem(
            id=item_id,
            name=_name(data, field),
            reason=_text(
                _member(data, "reason", field), f"{field}.reason",
                min_bytes=1, max_bytes=MAX_SUSPEND_REASON_BYTES,
            ),
        ))
    _ascending([entry.id for entry in suspended], "suspended")
    return tuple(suspended)


def _decided_at(value: Any, field: str) -> str:
    """A time in the format :data:`DECIDED_AT_FORMAT` that names a real time."""
    if not isinstance(value, str) or not DECIDED_AT_RE.fullmatch(value):
        raise LibraryError(f"library {field} is not a time YYYY-MM-DDTHH:MM:SSZ")
    try:
        datetime.strptime(value, DECIDED_AT_FORMAT)
    except ValueError:
        raise LibraryError(f"library {field} is not a time YYYY-MM-DDTHH:MM:SSZ") from None
    return value


def _decision(value: Any, field: str) -> ProposalDecision:
    data = _object(value, field)
    proposal_id = _member(data, "id", field)
    if not is_proposal_id(proposal_id):
        raise LibraryError(f"library {field}.id is not the id of a proposal")
    item = _member(data, "item", field)
    if not is_org_item_id(item):
        raise LibraryError(f"library {field}.item is not the id of an item of the organization")
    state = _member(data, "state", field)
    if not isinstance(state, str) or state not in DECIDED_STATES:
        raise LibraryError(f"library {field}.state is not the state of a decision")
    comment = _text(
        _member(data, "comment", field), f"{field}.comment",
        min_bytes=1 if state in COMMENTED_STATES else 0, max_bytes=MAX_COMMENT_BYTES,
    )
    version = _member(data, "version", field)
    if state == PROPOSAL_APPROVED:
        version = _version(version, f"{field}.version")
    elif version is not None:
        raise LibraryError(f"library {field}.version is set for a decision that is not approved")
    return ProposalDecision(
        id=proposal_id, item=item, state=state, comment=comment, version=version,
        decided_at=_decided_at(_member(data, "decidedAt", field), f"{field}.decidedAt"),
    )


def _proposals(value: Any) -> tuple[ProposalDecision, ...]:
    """The member ``proposals``: at most :data:`MAX_DOCUMENT_PROPOSALS`
    decisions, each proposal once, the newest ``decidedAt`` first, then
    the ids in ascending order."""
    entries = _list(value, "proposals", MAX_DOCUMENT_PROPOSALS)
    decisions = tuple(_decision(raw, f"proposals[{index}]") for index, raw in enumerate(entries))
    if len({decision.id for decision in decisions}) != len(decisions):
        raise LibraryError("library proposals has a proposal more than once")
    for earlier, later in zip(decisions, decisions[1:]):
        if (earlier.decided_at, later.id) < (later.decided_at, earlier.id):
            raise LibraryError("library proposals is not in the order newest first, then id")
    return decisions


def parse_library(payload: Any) -> LibraryCatalog:
    """Check a decoded document and return it.

    Raises :class:`LibraryError` for a document with a member that is missing
    or not valid, an id that repeats, or a value outside its bounds. The
    members ``suspended`` and ``proposals`` can be absent. Unknown members
    are ignored.
    """
    data = _object(payload, "document")
    schema = _member(data, "schemaVersion", "document")
    if type(schema) is not int or schema != SCHEMA_VERSION:
        raise LibraryError(f"library schemaVersion is not {SCHEMA_VERSION}")
    generation = _member(data, "generation", "document")
    if type(generation) is not int or not 0 <= generation <= MAX_GENERATION:
        raise LibraryError(f"library generation is not 0 to {MAX_GENERATION}")
    revision = _member(data, "revision", "document")
    if not isinstance(revision, str) or not revision:
        raise LibraryError("library revision is not a non-empty string")
    managed_by = _managed_by(_member(data, "managedBy", "document"))
    raw_items = _list(_member(data, "items", "document"), "items", MAX_ITEMS)
    items = tuple(_item(raw, f"items[{index}]") for index, raw in enumerate(raw_items))
    _ascending([item.id for item in items], "items")
    suspended = _suspended(data["suspended"]) if "suspended" in data else ()
    if len(items) + len(suspended) > MAX_ITEMS:
        raise LibraryError(f"library items and suspended have more than {MAX_ITEMS} entries")
    if {item.id for item in items} & {entry.id for entry in suspended}:
        raise LibraryError("library suspended has an item of items")
    if managed_by is None and (items or suspended):
        raise LibraryError("library managedBy is null, but items or suspended is not empty")
    # Generation 0 is a tenant that never changed its library.
    if (generation == 0) != (managed_by is None):
        raise LibraryError("library generation is 0 exactly when managedBy is null")
    proposals = _proposals(data["proposals"]) if "proposals" in data else ()
    return LibraryCatalog(
        revision=revision, managed_by=managed_by, items=items, generation=generation,
        suspended=suspended, proposals=proposals,
    )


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


def _no_repeats(pairs: list[tuple[str, Any]]) -> dict:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise LibraryError("library message repeats a member name")
    return data


def _too_deep(value: Any, depth: int = 1) -> bool:
    """Whether ``value`` has more than :data:`MAX_JSON_DEPTH` objects and
    lists inside each other. The walk stops at that depth."""
    if isinstance(value, dict):
        children = value.values()
    elif isinstance(value, list):
        children = value
    else:
        return False
    return depth > MAX_JSON_DEPTH or any(_too_deep(child, depth + 1) for child in children)


def _decode_json(data: bytes) -> Any:
    """Strict UTF-8 JSON: no other encoding, no NaN or Infinity, no repeated
    member name, at most :data:`MAX_JSON_DEPTH` levels."""
    try:
        value = json.loads(
            data.decode("utf-8"), parse_constant=_no_constant, object_pairs_hook=_no_repeats,
        )
    except (ValueError, RecursionError):
        # UnicodeDecodeError is a ValueError too. A nesting deeper than the
        # decoder takes is a RecursionError.
        raise LibraryError("library document is not UTF-8 JSON") from None
    if _too_deep(value):
        raise LibraryError(f"library message is deeper than {MAX_JSON_DEPTH} levels")
    return value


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


# The reasons of a write that the gateway refused as the contract says: an
# answer for the person, not a failure of Nerve or of the gateway.
_REFUSALS = WRITE_REASONS - {REASON_INVALID_REQUEST, REASON_UNAVAILABLE}


async def _error_reason(response: httpx.Response) -> str:
    """The reason of an error answer of a write route, when it is one of
    :data:`WRITE_REASONS` and goes with the status of the answer. Else
    :data:`REASON_AGENT_REQUEST_LIMIT` for a 429, and
    :data:`REASON_UNAVAILABLE` for another status."""
    try:
        body = await _read_body(response, MAX_ERROR_BYTES, "error answer")
        reason = _decode_json(body).get("reason")
    except (LibraryError, AttributeError, httpx.HTTPError):
        reason = None
    if isinstance(reason, str) and WRITE_REASON_STATUS.get(reason) == response.status_code:
        return reason
    if response.status_code == GATEWAY_RATE_LIMITED:
        return REASON_AGENT_REQUEST_LIMIT
    return REASON_UNAVAILABLE


def _retry_after(response: httpx.Response) -> int:
    """The ``Retry-After`` of a rate-limited answer in seconds, from 1 to
    :data:`MAX_RETRY_AFTER_SECONDS`; :data:`DEFAULT_RETRY_AFTER_SECONDS`
    when it is missing or not a number of seconds."""
    value = response.headers.get("Retry-After", "").strip()
    if not RETRY_AFTER_RE.fullmatch(value):
        return DEFAULT_RETRY_AFTER_SECONDS
    return min(max(int(value), 1), MAX_RETRY_AFTER_SECONDS)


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
    """Read the agent's library from the MCP gateway, write its installs, and
    keep its content.

    ``catalog`` is the last good document, ``None`` when there is none or the
    gateway offers no library. ``read_revision`` is the revision of the last
    document read, accepted or refused (``""`` for none), and ``refusal`` the
    reason when Nerve refused it (``""`` when it accepted it). A document with
    a lower generation than ``catalog`` is not taken, and is not a refusal.

    ``scanned()`` gives the library skills of the last scan of the process
    (id to digest): a read that finds a served release in the cache that the
    last scan does not hold (an archive that another process fetched, a
    failed scan, a scan that could not write an index row) makes a scan due.

    After each read and each write, :meth:`refresh` and the writes call
    ``on_change`` when the items that Nerve can serve changed.
    ``on_change`` gives False when the scan could not write the index of a
    library item; the scan is then due again. Then the read marks
    the cache folder of each digest that the catalog or ``held()`` names (the
    digests that sessions and the last scan of the skills use), and removes
    each cache entry that no process marked for
    :data:`UNUSED_GRACE_SECONDS`. Another process that shares the cache (a
    command that runs beside the gateway) marks the folders of its own
    sessions at each of its reads.
    """

    def __init__(
        self,
        base_url: str,
        state_dir: Path,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        on_change: Callable[[], Awaitable[bool | None]] | None = None,
        held: Callable[[], Iterable[str]] = tuple,
        scanned: Callable[[], Mapping[str, str | None]] | None = None,
    ):
        base = base_url.rstrip("/")
        self.library_url = base + LIBRARY_PATH
        self._blob_url = base + BLOB_PATH
        self.proposals_url = base + PROPOSALS_PATH
        self._base_url = base
        self.state_dir = Path(state_dir)
        self.catalog_file = self.state_dir / CATALOG_FILE
        self.catalog_lock_file = self.state_dir / CATALOG_LOCK_FILE
        self.cache_dir = self.state_dir / CACHE_DIR
        self.catalog: LibraryCatalog | None = None
        # The ids that a catalog of this process listed as suspended, until
        # a later catalog has the item in items again. A session that holds
        # such an item does not get it, also after the item left the
        # document (a remove of its install, for example). Process memory
        # only: a restart also drops the sessions that hold an item.
        self.suspended_seen: set[str] = set()
        self.read_revision = ""
        self.refusal = ""
        self._on_change = on_change
        self._held = held
        self._scanned = scanned
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        # One read or write at a time, with its scan.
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
        self._set_catalog(catalog)
        self.read_revision = catalog.revision

    def _set_catalog(self, catalog: LibraryCatalog) -> None:
        """Take ``catalog`` as the catalog, and update
        :attr:`suspended_seen`: add each suspended id, remove each id of
        ``items``."""
        self.catalog = catalog
        self.suspended_seen.update(entry.id for entry in catalog.suspended)
        self.suspended_seen.difference_update(item.id for item in catalog.items)

    def _save(self, payload: Any) -> None:
        """Write ``catalog.json``, unless it holds a document of a higher
        generation: another process of the instance (the gateway, or a
        command beside it) can have saved a newer one. An exclusive lock on
        ``catalog.lock`` holds from the check to the rename, so two
        processes cannot both pass the check and then write in the wrong
        order. When another process holds the lock for longer than the
        tries of :data:`CATALOG_LOCK_ATTEMPTS`, raises
        :class:`BlockingIOError`: the write waits for the next read, and a
        stopped process cannot stop the reads of this one. Blocking."""
        import fcntl

        self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        lock = os.open(self.catalog_lock_file, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
        try:
            for attempt in range(1, CATALOG_LOCK_ATTEMPTS + 1):
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if attempt == CATALOG_LOCK_ATTEMPTS:
                        raise BlockingIOError(
                            f"{self.catalog_lock_file.name} is held by another process"
                        ) from None
                    time.sleep(CATALOG_LOCK_RETRY_SECONDS)
            saved = self._saved()
            if saved is not None and saved[1] > payload["generation"]:
                logger.debug(
                    "Library catalog %s has generation %d, above %d; kept",
                    self.catalog_file, saved[1], payload["generation"],
                )
                return
            atomic_write_text(self.catalog_file, json.dumps(payload), mode=0o600)
        finally:
            # Closing the file releases the lock.
            os.close(lock)

    def _saved(self) -> tuple[Any, int] | None:
        """The decoded document in ``catalog.json`` and its generation;
        ``None`` when there is no file or no valid document. Another read
        error raises: the write then waits for a later read. Blocking."""
        try:
            payload = _decode_json(self.catalog_file.read_bytes())
            return payload, parse_library(payload).generation
        except (FileNotFoundError, LibraryError):
            return None

    def _newest(self, payload: Any) -> Any:
        """``payload``, or the saved document when it has a higher
        generation: another process of the instance saved a newer one, which
        the scan and the index then get. Blocking."""
        generation = payload.get("generation") if isinstance(payload, dict) else None
        try:
            saved = self._saved() if type(generation) is int else None
        except OSError:
            saved = None
        if saved is None or saved[1] <= generation:
            return payload
        logger.debug("Library catalog %s is newer than the document read; taken", self.catalog_file)
        return saved[0]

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
                except Exception:  # noqa: BLE001 - a new session must not fail
                    logger.exception("Library refresh failed")
                    changed = False
                await self._apply(changed)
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

    async def _apply(self, changed: bool) -> None:
        """After a read or a write answer: fetch the archives that the cache
        does not have, scan the skills when the catalog changed or a scan is
        due, and save ``catalog.json``. Under the lock. Never raises."""
        try:
            if self.catalog is not None:
                changed = await self._fetch_missing(self.catalog) or changed
            if await self.scan_lacks_cached():
                # Another process put a release in the cache, or a scan
                # failed: the last scan does not hold it.
                self._scan_due = True
            if (changed or self._scan_due) and self._on_change is not None:
                # A scan that fails, or that gives False (it could not write
                # the index of a library item), runs again at the next read.
                self._scan_due = True
                done = await self._on_change()
                self._scan_due = done is False
        except Exception:  # noqa: BLE001 - a new session must not fail
            logger.exception("Library refresh failed")
        await self._write_pending()

    async def scan_lacks_cached(self) -> bool:
        """Whether an item that Nerve serves has its release in the cache,
        and the last skill scan (``scanned()``: id to digest) does not hold
        it with that digest. Then a scan is due."""
        catalog = self.catalog
        if catalog is None or self._scanned is None:
            return False
        scanned = dict(self._scanned())
        candidates = [
            item for item in catalog.items
            if item.usable and scanned.get(item.id) != item.digest
        ]
        if not candidates:
            return False
        return await asyncio.to_thread(
            lambda: any(self.cached(item.digest) for item in candidates)
        )

    async def rescan(self) -> None:
        """Run the scan of ``on_change`` now, under the read lock. The scan
        is due until it succeeds: when it fails or gives False, the next
        read runs it again. Never raises."""
        async with self._lock:
            self._scan_due = True
            if self._on_change is None:
                return
            try:
                done = await self._on_change()
            except Exception:  # noqa: BLE001 - the next read tries again
                logger.exception("Library scan failed")
                return
            self._scan_due = done is False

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
        try:
            async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
                body = await self._fetch_document()
        except _NoLibrary:
            if self._error is not None:
                logger.info("MCP gateway library read again")
                self._error = None
            logger.debug("MCP gateway offers no library (HTTP 404)")
            previous = self.catalog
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
            return await self._accept(body)
        except LibraryError as e:
            self._failed(f"document refused: {e}")
            return False

    async def _accept(self, body: bytes) -> bool:
        """Take the body of a document of a read or of a write answer: the
        decode, the saved document when it is newer (:meth:`_newest`), then
        :meth:`_take`. A body that is not valid JSON is a refusal with an
        empty revision. Raises :class:`LibraryError`."""
        try:
            payload = _decode_json(body)
        except LibraryError as e:
            self.read_revision = ""
            self.refusal = str(e)
            raise
        generation = payload.get("generation") if isinstance(payload, dict) else None
        held = self.catalog.generation if self.catalog is not None else -1
        if type(generation) is int and generation > held:
            # The document changes what this process applies.
            payload = await asyncio.to_thread(self._newest, payload)
        return self._take(payload)

    def _take(self, payload: Any) -> bool:
        """Take a decoded document of a read or of a write answer. True when
        the items or the revision changed.

        A document with a lower generation than the catalog is older: the
        catalog stays, and it is not a refusal. Raises :class:`LibraryError`
        for a document that is not valid, after it records the refusal."""
        try:
            document = parse_library(payload)
        except LibraryError as e:
            revision = payload.get("revision") if isinstance(payload, dict) else None
            self.read_revision = revision if isinstance(revision, str) else ""
            self.refusal = str(e)
            raise
        if self._error is not None:
            logger.info("MCP gateway library read again")
            self._error = None
        previous = self.catalog
        if previous is not None and document.generation < previous.generation:
            # Another replica of the gateway can hold an older document.
            logger.debug(
                "MCP gateway library document of generation %d is older than %d; kept",
                document.generation, previous.generation,
            )
            return False
        self.read_revision = document.revision
        self.refusal = ""
        if previous == document:
            return False
        self._set_catalog(document)
        self._pending_write = payload
        if (
            previous is not None
            and previous.revision == document.revision
            and previous.items == document.items
        ):
            # Only the generation is new.
            return False
        # The revision is opaque text of the gateway, so the log leaves it out.
        logger.info(
            "MCP gateway library read: %d item(s) (%s)",
            len(document.items), ", ".join(item.id for item in document.items) or "none",
        )
        for item in document.items:
            if item.left_out is not None:
                logger.info("Library item %s is left out: %s", item.id, item.left_out)
        for entry in document.suspended:
            logger.info("Library item %s is suspended by the organization", entry.id)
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

    async def _fetch_document(self) -> bytes:
        # The parameter is not part of library_url, because the report URL
        # is built from it.
        held = self.catalog.generation if self.catalog is not None else 0
        async with self._http().stream(
            "GET", self.library_url, params={GENERATION_PARAM: str(held)},
            headers={"Accept": "application/json", "Accept-Encoding": "identity"},
        ) as response:
            if response.status_code == GATEWAY_NOT_FOUND:
                raise _NoLibrary()
            if response.status_code != 200:
                raise LibraryError(f"MCP gateway answered HTTP {response.status_code}")
            return await _read_body(response, MAX_DOCUMENT_BYTES, "library document")

    # The writes.

    async def install(self, item_id: str, principal: str) -> LibraryCatalog | None:
        """Install the item ``item_id`` on the agent in the name of the
        person ``principal``. Gives the catalog after the write answer.
        Raises :class:`LibraryWriteError`."""
        return await self._write("PUT", INSTALLS_PATH, item_id, principal)

    async def remove(self, item_id: str, principal: str) -> LibraryCatalog | None:
        """Remove the install of the item ``item_id`` (of either source) in
        the name of the person ``principal``. Gives the catalog after the
        write answer. Raises :class:`LibraryWriteError`."""
        return await self._write("DELETE", INSTALLS_PATH, item_id, principal)

    async def pin(
        self, item_id: str, version: int, digest: str, principal: str,
    ) -> LibraryCatalog | None:
        """Pin the item ``item_id`` to its current release, which the
        version number ``version`` and ``digest`` name as the person saw
        it, in the name of the person ``principal``: "Pin this version", and
        "Update" of a pinned item. The query holds the version in its text
        form. The gateway refuses another release with
        :data:`REASON_RELEASE_CHANGED`. Gives the catalog after the write
        answer. Raises :class:`LibraryWriteError`."""
        if not (is_version(version) and isinstance(digest, str) and DIGEST_RE.fullmatch(digest)):
            raise LibraryWriteError(REASON_INVALID_REQUEST)
        return await self._write(
            "PUT", PINS_PATH, item_id, principal,
            {PIN_DIGEST_PARAM: digest, PIN_VERSION_PARAM: str(version)},
        )

    async def follow(self, item_id: str, principal: str) -> LibraryCatalog | None:
        """Remove the pin of the item ``item_id`` in the name of the person
        ``principal``: "Follow updates". Gives the catalog after the write
        answer. Raises :class:`LibraryWriteError`."""
        return await self._write("DELETE", PINS_PATH, item_id, principal)

    async def _write(
        self, method: str, route: str, item_id: str, principal: str,
        params: Mapping[str, str] | None = None,
    ) -> LibraryCatalog | None:
        """Send one write, and take its answer, the new document, as the
        answer of a read: the parse, the generation rule, the archives and
        the scan. Under the lock of the reads."""
        if not is_library_item_id(item_id):
            raise LibraryWriteError(REASON_INVALID_REQUEST)
        if not is_principal(principal):
            raise LibraryWriteError(REASON_PRINCIPAL_REFUSED)
        url = self._base_url + route + item_id
        async with self._lock:
            try:
                async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
                    body = await self._send_write(method, url, principal, params)
            except LibraryWriteError:
                raise
            except Exception as e:  # noqa: BLE001 - the page shows an error
                logger.warning(
                    "MCP gateway library %s failed (%s)", method,
                    str(e) if isinstance(e, LibraryError) else type(e).__name__,
                )
                raise LibraryWriteError(REASON_UNAVAILABLE) from None
            try:
                changed = await self._accept(body)
            except LibraryError as e:
                # The write can be done: the next read shows it.
                self._failed(f"document of a write answer refused: {e}")
                raise LibraryWriteError(REASON_UNAVAILABLE) from None
            await self._apply(changed)
            return self.catalog

    async def _send_write(
        self, method: str, url: str, principal: str, params: Mapping[str, str] | None,
    ) -> bytes:
        async with self._http().stream(
            method, url, params=params,
            headers={
                PRINCIPAL_HEADER: principal,
                "Content-Type": WRITE_MEDIA_TYPE,
                "Accept": "application/json",
                "Accept-Encoding": "identity",
            },
        ) as response:
            status = response.status_code
            if status == 200:
                return await _read_body(response, MAX_DOCUMENT_BYTES, "write answer")
            if status == GATEWAY_NOT_FOUND:
                raise LibraryWriteError(REASON_NO_LIBRARY)
            reason = await _error_reason(response)
            log = logger.info if reason in _REFUSALS else logger.warning
            log("MCP gateway library %s answered HTTP %d (%s)", method, status, reason)
            retry_after = _retry_after(response) if status == GATEWAY_RATE_LIMITED else None
            raise LibraryWriteError(reason, retry_after=retry_after)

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
                    data = await self._fetch_blob(item.digest, item.size)
                await asyncio.to_thread(self._unpack, item.digest, data)
            except Exception as e:  # noqa: BLE001 - the item is left out
                error = str(e) if isinstance(e, LibraryError) else (
                    f"request failed ({type(e).__name__})"
                )
                repeated = self._blob_errors.get(item.digest) == error
                log = logger.debug if repeated else logger.warning
                log("Library item %s version %d not fetched: %s", item.id, item.version, error)
                self._blob_errors[item.digest] = error
                if not isinstance(e, LibraryError) or (isinstance(e, _BlobError) and e.stop):
                    # The gateway did not answer: the next read tries again.
                    break
                continue
            self._blob_errors.pop(item.digest, None)
            logger.info("Library item %s version %d is in the cache", item.id, item.version)
            fetched = True
        return fetched

    async def fetch_content(self, digest: str, size: int) -> Path:
        """The cache folder of the archive ``digest``, fetched and unpacked
        when the cache does not have it. For an item that is not in the
        document: the archive gets the same checks (its size and SHA-256,
        then each entry). Raises :class:`LibraryError`."""
        if not DIGEST_RE.fullmatch(digest) or not 1 <= size <= MAX_ARCHIVE_BYTES:
            raise LibraryError("archive digest or size is not valid")
        if not await asyncio.to_thread(self.cached, digest):
            try:
                async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
                    data = await self._fetch_blob(digest, size)
            except TimeoutError:
                raise LibraryError("MCP gateway did not send the archive in time") from None
            except httpx.HTTPError as e:
                raise LibraryError(f"archive request failed ({type(e).__name__})") from None
            await asyncio.to_thread(self._unpack, digest, data)
        return self.folder(digest)

    async def _fetch_blob(self, digest: str, size: int) -> bytes:
        url = self._blob_url + digest.removeprefix(DIGEST_PREFIX)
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
        if len(data) != size:
            raise LibraryError("archive size is not the size of the item")
        if DIGEST_PREFIX + hashlib.sha256(data).hexdigest() != digest:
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
    ``skill`` with content in the cache. A locked instance reads them too:
    the control plane keeps the installs, and each version passed the review
    of the organization."""

    name = SOURCE_LIBRARY
    label = "your organization"
    unavailable_hint = "Try again on the next turn after the library updates."
    read_only = True
    # The catalog gives the name, the description and the version (the
    # text form of the number, as a skill holds a version); Nerve does not
    # parse the frontmatter of a library SKILL.md.
    reads_frontmatter = False

    def __init__(self, library: GatewayLibrary):
        self.library = library

    def accepts(self, skill_id: str) -> bool:
        return is_library_item_id(skill_id)

    def withheld(self, skill_id: str) -> str | None:
        """The organization suspended the item, and no later catalog has it
        in items again: a session that holds it does not get it either."""
        return SUSPENDED_MESSAGE if skill_id in self.library.suspended_seen else None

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
            name=item.name, description=item.description, version=str(item.version),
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

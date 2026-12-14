"""The library browser of the MCP gateway, for external mode.

``GET <mcp_gateway_url>/library/browse`` searches every item that the
organization offers to the agent, also the items that the agent does not
have. The gateway runs the search. Nerve passes the query of a person on the
Skills page (``q``, ``tags``, ``page``), checks the answer, and never passes
a body of the gateway to the browser: each failure becomes a
:class:`BrowseError` with a code of Nerve.

The detail of an item that is not in the agent's document comes from its
archive: :meth:`GatewayLibrary.fetch_content` gives it the checks of an item
of the document (size, SHA-256, then each entry) and keeps it in the cache.

docs/config.md, "Skills from the MCP gateway", has the protocol.
"""

from __future__ import annotations

import asyncio
import logging
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx

from nerve.skills.library import (
    DELIVERED_AVAILABILITY,
    FETCH_TIMEOUT_SECONDS,
    KIND_SKILL,
    MAX_ARCHIVE_BYTES,
    MAX_DESCRIPTION_BYTES,
    MAX_NAME_BYTES,
    MAX_SLUG_BYTES,
    MAX_TAGS,
    SCHEMA_VERSION,
    SKILL_FILE,
    SLUG_RE,
    GatewayLibrary,
    LibraryError,
    is_library_item_id,
    _decode_json,
    _digest,
    _list,
    _member,
    _object,
    _read_body,
    _tags,
    _text,
    _version,
)
from nerve.skills.library_files import KIND_IMAGE, file_kind

logger = logging.getLogger(__name__)

BROWSE_PATH_SUFFIX = "/browse"

# Bounds of the query, as the gateway checks them.
MAX_QUERY_BYTES = 128
MAX_QUERY_TERMS = 8
MAX_TAG_FILTER = MAX_TAGS
TAG_SEPARATOR = ","
FIRST_PAGE = 1
# The most bytes of a raw query that the gateway takes.
MAX_RAW_QUERY_BYTES = 16 * 1024
# A % that does not start an escape of two hex digits.
BAD_ESCAPE_RE = re.compile(rb"%(?![0-9A-Fa-f]{2})")
# The platform publishes at most 1000 items, and the organization has at
# most 1000 items of its own: an organization offers at most this many.
MAX_OFFERED_ITEMS = 2000
BROWSE_PAGE_SIZE = 50
# The highest page that the gateway takes.
MAX_PAGE = 1000
# A page in decimal digits, no sign, no leading zero, at most the digits of
# MAX_PAGE.
PAGE_RE = re.compile(rf"[1-9][0-9]{{0,{len(str(MAX_PAGE)) - 1}}}")

# Bounds of the answer.
MAX_BROWSE_BYTES = 4 * 1024 * 1024
MAX_RESULT_TAGS = MAX_OFFERED_ITEMS * MAX_TAGS


# The codes of a BrowseError, with the HTTP status of Nerve's answer.
CODE_NO_LIBRARY = "no_library"
CODE_INVALID_REQUEST = "invalid_request"
CODE_RATE_LIMITED = "rate_limited"
CODE_UNAVAILABLE = "library_unavailable"
CODE_NOT_FOUND = "not_found"
STATUS_OF_CODE = {
    CODE_NO_LIBRARY: 404,
    CODE_INVALID_REQUEST: 400,
    CODE_RATE_LIMITED: 429,
    CODE_UNAVAILABLE: 502,
    CODE_NOT_FOUND: 404,
}
GATEWAY_NOT_FOUND = 404
GATEWAY_BAD_REQUEST = 400
GATEWAY_RATE_LIMITED = 429
# The wait that Nerve tells the browser after a 429 of the gateway.
RETRY_AFTER_SECONDS = 1


class BrowseError(Exception):
    """A browse or a detail that did not succeed. ``code`` is one of the
    ``CODE_*`` values. The message is a sentence of Nerve; it never holds a
    body of the gateway."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message

    @property
    def status(self) -> int:
        return STATUS_OF_CODE[self.code]


@dataclass(frozen=True)
class BrowseQuery:
    """A checked query: the text, the tag filter and the page; or ``id``
    alone, which gives only that item when the organization offers it."""

    q: str = ""
    tags: tuple[str, ...] = ()
    page: int = FIRST_PAGE
    id: str = ""

    def params(self) -> dict[str, str]:
        if self.id:
            return {"id": self.id}
        params: dict[str, str] = {}
        if self.q:
            params["q"] = self.q
        if self.tags:
            params["tags"] = TAG_SEPARATOR.join(self.tags)
        if self.page != FIRST_PAGE:
            params["page"] = str(self.page)
        return params


@dataclass(frozen=True)
class BrowseItem:
    """One result: the current release of an item that the organization
    offers, and the number of agents of the organization whose last report
    has it on."""

    id: str
    kind: str
    name: str
    description: str
    tags: tuple[str, ...]
    availability: str
    version: int
    digest: str
    size: int
    agents: int


@dataclass(frozen=True)
class BrowseResult:
    items: tuple[BrowseItem, ...]
    # (tag, count) of all results, highest count first.
    tags: tuple[tuple[str, int], ...]
    total: int
    page: int
    pages: int


def query_words(text: str) -> list[str]:
    """The words of ``text``: its longest runs of letters and digits, in
    lowercase. The gateway takes the terms of ``q`` with this rule. The runs
    are taken before the lowercase step: Python's lowercase of a letter can
    give more than one character, Go's gives one."""
    words: list[str] = []
    current: list[str] = []
    for ch in text:
        category = unicodedata.category(ch)
        if category.startswith("L") or category == "Nd":
            current.append(ch)
        elif current:
            words.append("".join(current).lower())
            current = []
    if current:
        words.append("".join(current).lower())
    return words


def parse_raw_query(raw: bytes) -> dict[str, list[str]]:
    """The parameters of a raw browse query, with the rules of the gateway:
    at most :data:`MAX_RAW_QUERY_BYTES`, form encoded (ASCII, no ``;``, each
    ``%`` followed by two hex digits), values valid UTF-8 after the
    decoding. Raises :class:`BrowseError` with ``invalid_request``."""
    if len(raw) > MAX_RAW_QUERY_BYTES:
        raise _invalid(f"The query is longer than {MAX_RAW_QUERY_BYTES} bytes.")
    if not raw.isascii() or b";" in raw or BAD_ESCAPE_RE.search(raw):
        raise _invalid("The query is not form encoded.")
    try:
        return parse_qs(raw.decode("ascii"), keep_blank_values=True, errors="strict")
    except UnicodeDecodeError:
        raise _invalid("The query is not valid UTF-8.") from None


def _invalid(message: str) -> BrowseError:
    return BrowseError(CODE_INVALID_REQUEST, message)


def check_query(q: str | None, tags: str | None, page: str | int | None) -> BrowseQuery:
    """The query of a person, checked with the rules of the gateway. Raises
    :class:`BrowseError` with ``invalid_request``."""
    text = q or ""
    if len(text.encode("utf-8", "surrogatepass")) > MAX_QUERY_BYTES:
        raise _invalid(f"The search text is longer than {MAX_QUERY_BYTES} bytes.")
    if any(unicodedata.category(ch) in ("Cc", "Cs") for ch in text):
        raise _invalid("The search text has a control character.")
    if len(query_words(text)) > MAX_QUERY_TERMS:
        raise _invalid(f"The search text has more than {MAX_QUERY_TERMS} words.")
    tag_list: list[str] = tags.split(TAG_SEPARATOR) if tags else []
    if len(tag_list) > MAX_TAG_FILTER:
        raise _invalid(f"Choose at most {MAX_TAG_FILTER} tags.")
    if len(set(tag_list)) != len(tag_list):
        raise _invalid("A tag is in the filter twice.")
    for tag in tag_list:
        if not SLUG_RE.fullmatch(tag) or len(tag) > MAX_SLUG_BYTES:
            raise _invalid("A tag of the filter is not a valid tag.")
    if page is None:
        number = FIRST_PAGE
    else:
        # Decimal digits without a sign or a leading zero, checked before
        # the conversion.
        text_page = str(page)
        if (
            not PAGE_RE.fullmatch(text_page)
            or not FIRST_PAGE <= int(text_page) <= MAX_PAGE
        ):
            raise _invalid(f"The page is not a number from {FIRST_PAGE} to {MAX_PAGE}.")
        number = int(text_page)
    return BrowseQuery(q=text, tags=tuple(tag_list), page=number)


def _count(value: Any, field: str, *, minimum: int) -> int:
    if type(value) is not int or value < minimum:
        raise LibraryError(f"library browse {field} is not an integer from {minimum}")
    return value


def _browse_item(value: Any, field: str) -> BrowseItem:
    data = _object(value, field)
    item_id = _member(data, "id", field)
    if not is_library_item_id(item_id):
        raise LibraryError(f"library {field}.id is not the id of a library item")
    kind = _member(data, "kind", field)
    if not isinstance(kind, str) or not kind:
        raise LibraryError(f"library {field}.kind is not a non-empty string")
    availability = _member(data, "availability", field)
    if not isinstance(availability, str):
        raise LibraryError(f"library {field}.availability is not a string")
    version = _version(_member(data, "version", field), f"{field}.version")
    size = _member(data, "size", field)
    if type(size) is not int or not 1 <= size <= MAX_ARCHIVE_BYTES:
        raise LibraryError(f"library {field}.size is not 1 to {MAX_ARCHIVE_BYTES}")
    return BrowseItem(
        id=item_id,
        kind=kind,
        name=_text(_member(data, "name", field), f"{field}.name", min_bytes=1, max_bytes=MAX_NAME_BYTES),
        description=_text(
            _member(data, "description", field), f"{field}.description",
            min_bytes=0, max_bytes=MAX_DESCRIPTION_BYTES,
        ),
        tags=_tags(_member(data, "tags", field), f"{field}.tags"),
        availability=availability,
        version=version,
        digest=_digest(_member(data, "digest", field), f"{field}.digest"),
        size=size,
        agents=_count(_member(data, "agents", field), f"{field}.agents", minimum=0),
    )


def _served(item: BrowseItem) -> bool:
    """Whether Nerve shows the result: of kind ``skill``, with an
    availability that the organization offers. Another value (of a later
    version of the protocol, for example) leaves the result out, as the
    document reader leaves out such an item."""
    return item.kind == KIND_SKILL and item.availability in DELIVERED_AVAILABILITY


def parse_browse(payload: Any) -> BrowseResult:
    """Check a decoded browse answer with the rules of the contract and
    return it. Raises :class:`LibraryError` for a member of the wrong type
    or out of its bounds, or an answer that contradicts itself: ``pages``
    that is not the number of pages of ``total``, a page with another number
    of items than ``total`` gives it, or tag counts that are not the highest
    count first, then by tag. A result with an unknown kind or availability
    is left out after these checks. Unknown members are ignored."""
    data = _object(payload, "browse answer")
    schema = _member(data, "schemaVersion", "browse")
    if type(schema) is not int or schema != SCHEMA_VERSION:
        raise LibraryError(f"library browse schemaVersion is not {SCHEMA_VERSION}")
    raw_items = _list(_member(data, "items", "browse"), "browse items", BROWSE_PAGE_SIZE)
    items = tuple(_browse_item(raw, f"browse items[{index}]") for index, raw in enumerate(raw_items))
    if len({item.id for item in items}) != len(items):
        raise LibraryError("library browse items repeat an id")
    raw_tags = _list(_member(data, "tags", "browse"), "browse tags", MAX_RESULT_TAGS)
    tags: list[tuple[str, int]] = []
    for index, raw in enumerate(raw_tags):
        field = f"browse tags[{index}]"
        entry = _object(raw, field)
        tag = _member(entry, "tag", field)
        if not isinstance(tag, str) or not SLUG_RE.fullmatch(tag) or len(tag) > MAX_SLUG_BYTES:
            raise LibraryError(f"library {field}.tag is not a valid tag")
        tags.append((tag, _count(_member(entry, "count", field), f"{field}.count", minimum=1)))
    if len({tag for tag, _ in tags}) != len(tags):
        raise LibraryError("library browse tags repeat a tag")
    total = _count(_member(data, "total", "browse"), "total", minimum=0)
    page = _count(_member(data, "page", "browse"), "page", minimum=FIRST_PAGE)
    pages = _count(_member(data, "pages", "browse"), "pages", minimum=FIRST_PAGE)
    if total > MAX_OFFERED_ITEMS or page > MAX_PAGE:
        raise LibraryError("library browse total or page is out of its bounds")
    if pages != max(FIRST_PAGE, -(-total // BROWSE_PAGE_SIZE)):
        raise LibraryError("library browse pages is not the number of pages of total")
    if len(items) != max(0, min(BROWSE_PAGE_SIZE, total - (page - 1) * BROWSE_PAGE_SIZE)):
        raise LibraryError("library browse has another number of items than its page")
    if len(tags) > total * MAX_TAGS or any(count > total for _, count in tags):
        raise LibraryError("library browse has tag counts above total")
    for (tag, count), (next_tag, next_count) in zip(tags, tags[1:]):
        if count < next_count or (count == next_count and tag.encode() >= next_tag.encode()):
            raise LibraryError("library browse tags are not in the order of the contract")
    # The tag counts are of all results; the items of the page are some of
    # them. Checked on the answer as received, before results are left out.
    if sum(count for _, count in tags) > total * MAX_TAGS:
        raise LibraryError("library browse has more tag counts than its results have tags")
    counts = dict(tags)
    on_page: dict[str, int] = {}
    for item in items:
        for tag in item.tags:
            on_page[tag] = on_page.get(tag, 0) + 1
    if any(counts.get(tag, 0) < number for tag, number in on_page.items()):
        raise LibraryError("library browse has a tag of an item that its tag counts do not cover")
    return BrowseResult(
        items=tuple(item for item in items if _served(item)),
        tags=tuple(tags),
        total=total,
        page=page,
        pages=pages,
    )


@dataclass(frozen=True)
class ContentFile:
    """A file of a version: the text of a text file, the bytes of an image
    (:func:`~nerve.skills.library_files.file_kind`)."""

    path: str
    content: str | bytes


def content_files(folder: Path) -> list[ContentFile]:
    """The files of a cache folder: ``SKILL.md`` first, then every other
    file in byte order of its path. Each file is read by its kind, so an
    image never fails the read. Blocking."""
    files = [ContentFile(SKILL_FILE, (folder / SKILL_FILE).read_text(encoding="utf-8"))]
    for path in sorted(folder.rglob("*"), key=lambda p: p.as_posix().encode()):
        rel = path.relative_to(folder).as_posix()
        if rel == SKILL_FILE or not path.is_file() or path.is_symlink():
            continue
        if file_kind(rel) == KIND_IMAGE:
            files.append(ContentFile(rel, path.read_bytes()))
        else:
            files.append(ContentFile(rel, path.read_text(encoding="utf-8")))
    return files


class LibraryBrowser:
    """Browse the library of the gateway, and get the content of an item.

    It keeps no item between requests: the detail of an item that is not in
    the agent's set asks the gateway each time whether the organization
    offers it. The archive cache holds bytes only, never an offer.
    """

    def __init__(self, library: GatewayLibrary):
        self.library = library
        self.browse_url = library.library_url + BROWSE_PATH_SUFFIX

    async def browse(self, query: BrowseQuery) -> BrowseResult:
        """One page of results. Raises :class:`BrowseError`."""
        try:
            async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
                async with self.library._http().stream(
                    "GET", self.browse_url, params=query.params(),
                    headers={"Accept": "application/json", "Accept-Encoding": "identity"},
                ) as response:
                    status = response.status_code
                    if status == GATEWAY_NOT_FOUND:
                        raise BrowseError(CODE_NO_LIBRARY, "The MCP gateway offers no library.")
                    if status == GATEWAY_RATE_LIMITED:
                        raise BrowseError(
                            CODE_RATE_LIMITED, "Too many searches. Wait a moment and try again.",
                        )
                    if status == GATEWAY_BAD_REQUEST:
                        raise _invalid("The MCP gateway refused the search.")
                    if status != 200:
                        logger.warning("MCP gateway library browse answered HTTP %d", status)
                        raise BrowseError(CODE_UNAVAILABLE, "The library is not available now.")
                    body = await _read_body(response, MAX_BROWSE_BYTES, "browse answer")
            result = parse_browse(_decode_json(body))
        except BrowseError:
            raise
        except LibraryError as e:
            logger.warning("MCP gateway library browse answer not used: %s", e)
            raise BrowseError(CODE_UNAVAILABLE, "The library is not available now.") from None
        except (TimeoutError, httpx.HTTPError) as e:
            logger.warning("MCP gateway library browse failed (%s)", type(e).__name__)
            raise BrowseError(CODE_UNAVAILABLE, "The library is not available now.") from None
        return result

    async def find(self, item_id: str) -> BrowseItem | None:
        """The item ``item_id`` as the gateway offers it now: a browse
        request with ``id``. ``None`` when the library does not offer it.
        Raises :class:`BrowseError` when the request fails."""
        if not is_library_item_id(item_id):
            return None
        result = await self.browse(BrowseQuery(id=item_id))
        return next((item for item in result.items if item.id == item_id), None)

    async def content(self, digest: str, size: int) -> list[ContentFile]:
        """The files of the archive ``digest`` (:func:`content_files`).
        Raises :class:`BrowseError`."""
        try:
            folder = await self.library.fetch_content(digest, size)
            return await asyncio.to_thread(content_files, folder)
        except LibraryError as e:
            logger.warning("Library archive %s not fetched: %s", digest, e)
            raise BrowseError(CODE_UNAVAILABLE, "Nerve could not get the files of this item.") from None
        except (OSError, UnicodeDecodeError) as e:
            logger.warning("Library archive %s not read: %s", digest, type(e).__name__)
            raise BrowseError(CODE_UNAVAILABLE, "Nerve could not read the files of this item.") from None

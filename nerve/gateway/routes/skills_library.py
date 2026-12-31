"""Routes of the library of the MCP gateway, for the Skills page.

External mode with a gateway that offers ``/library`` only. A person
browses the items that the organization offers, opens the files of one,
installs or removes an item on this agent, pins an item to its current
release or makes it follow updates, sees the changes of a newer release,
and makes an own copy of an item. Each install, remove, pin and follow goes
through the write routes of the gateway to the control plane, in the name of
the person of the request; Nerve then serves what the new document says. An
own copy is local: it makes no request to the gateway. Each failure is an
answer of Nerve, ``{"detail": {"code": ..., "message": ...}}``: no body of
the gateway reaches the browser.

The router comes before the skill routes, whose
``/api/skills/{skill_id:path}`` takes any rest of the path.
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from nerve.config import ensure_not_locked
from nerve.gateway.auth import refuse_non_person, require_auth
from nerve.gateway.diff import compute_binary_file_diff, compute_file_diff
from nerve.gateway.routes._deps import get_deps
from nerve.gateway.routes.skills import SHADOWED_SKILL_IDS
from nerve.identity import Actor
from nerve.skills import install_offers
from nerve.skills.library import (
    DIGEST_RE,
    REASON_AGENT_REQUEST_LIMIT,
    REASON_INVALID_REQUEST,
    REASON_ITEM_NOT_AVAILABLE,
    REASON_ITEM_REQUIRED,
    REASON_LIMIT_EXCEEDED,
    REASON_NO_LIBRARY,
    REASON_NOT_INSTALLED,
    REASON_NOT_PINNED,
    REASON_NOT_TURNED_ON,
    REASON_PRINCIPAL_REFUSED,
    REASON_RELEASE_CHANGED,
    REASON_UNAVAILABLE,
    REASON_WRITE_RATE_LIMITED,
    SKILL_FILE,
    LibraryCatalog,
    LibraryItem,
    LibraryWriteError,
    Release,
    is_library_item_id,
    item_slug,
    parse_version,
)
from nerve.skills.library_browse import (
    CODE_INVALID_REQUEST,
    CODE_NO_LIBRARY,
    CODE_NOT_FOUND,
    CODE_RATE_LIMITED,
    CODE_UNAVAILABLE,
    RETRY_AFTER_SECONDS,
    STATUS_OF_CODE,
    BrowseError,
    BrowseItem,
    ContentFile,
    LibraryBrowser,
    check_query,
    parse_raw_query,
)
from nerve.skills.manager import (
    ReadOnlySkillError,
    RequiredSkillError,
    SkillCopyError,
    SkillExistsError,
)

router = APIRouter(dependencies=[Depends(require_auth)])

PREFIX = "/api/skills/library"
# The query parameters of the browse route.
BROWSE_PARAMS = ("q", "tags", "page")

CODE_INVALID_ITEM = "invalid_item_id"
CODE_NOT_PERSON = "not_a_person"
# ``version`` or ``digest`` of the request is missing or not valid.
CODE_INVALID_RELEASE = "invalid_release"
# The item is not in the agent's set, or Nerve does not serve it.
CODE_NOT_ON_AGENT = "not_on_agent"
# The item has no pin in effect with a higher current release.
CODE_NO_OFFER = "no_offer"
# The files of the release that Nerve serves are not in the cache.
CODE_NO_FILES = "no_files"
# ``skills/<slug>/`` exists, or a read-only source has the bare id.
CODE_SKILL_EXISTS = "skill_exists"
CODE_COPY_NOT_POSSIBLE = "copy_not_possible"
STATUS_INVALID_ITEM = 400
STATUS_INVALID_RELEASE = 400
STATUS_NOT_FOUND = 404
STATUS_COPY_NOT_POSSIBLE = 422
# The person may not make the change.
STATUS_REFUSED = 403
# The state of the library does not allow the change.
STATUS_CONFLICT = 409
# Nerve's own step after the write did not succeed.
STATUS_NERVE_FAILED = 500

# Nerve's answer for each reason of a write that did not succeed: the
# status, the code and the sentence for the page.
WRITE_ERRORS: dict[str, tuple[int, str, str]] = {
    REASON_NO_LIBRARY: (
        STATUS_OF_CODE[CODE_NO_LIBRARY], CODE_NO_LIBRARY, "This agent has no skills library.",
    ),
    REASON_PRINCIPAL_REFUSED: (
        STATUS_REFUSED, "not_allowed",
        "The organization does not let you change the skills of this agent.",
    ),
    REASON_ITEM_NOT_AVAILABLE: (
        STATUS_CONFLICT, "not_offered", "The organization does not offer this skill to this agent now.",
    ),
    REASON_ITEM_REQUIRED: (STATUS_CONFLICT, "item_required", "The organization requires this skill."),
    REASON_RELEASE_CHANGED: (
        STATUS_CONFLICT, "release_changed",
        "The library has another version of this skill now. If you still see the previous"
        " version, open the skill again after the next library refresh.",
    ),
    REASON_NOT_INSTALLED: (STATUS_CONFLICT, "not_installed", "This skill is not installed on this agent."),
    REASON_NOT_PINNED: (STATUS_CONFLICT, "not_pinned", "This skill is not pinned on this agent."),
    REASON_LIMIT_EXCEEDED: (
        STATUS_CONFLICT, "too_many_skills",
        "This agent has the most library skills that it can have. Remove one first.",
    ),
    REASON_WRITE_RATE_LIMITED: (
        STATUS_OF_CODE[CODE_RATE_LIMITED], CODE_RATE_LIMITED,
        "Too many changes. Wait a moment and try again.",
    ),
    REASON_AGENT_REQUEST_LIMIT: (
        STATUS_OF_CODE[CODE_RATE_LIMITED], CODE_RATE_LIMITED,
        "Too many requests. Wait a moment and try again.",
    ),
    # The gateway refused the form of Nerve's request.
    REASON_INVALID_REQUEST: (
        STATUS_OF_CODE[CODE_UNAVAILABLE], CODE_UNAVAILABLE, "The library did not take the change.",
    ),
    REASON_UNAVAILABLE: (
        STATUS_OF_CODE[CODE_UNAVAILABLE], CODE_UNAVAILABLE,
        "The library is not available now. Try again later.",
    ),
    REASON_NOT_TURNED_ON: (
        STATUS_NERVE_FAILED, "installed_not_on",
        "The skill is installed, but Nerve could not turn it on. Add it again,"
        " or turn it on with its switch.",
    ),
}


def _error(status: int, code: str, message: str, headers: dict[str, str] | None = None) -> HTTPException:
    return HTTPException(status_code=status, detail={"code": code, "message": message}, headers=headers)


def _retry_after(code: str, seconds: int | None = None) -> dict[str, str] | None:
    if code != CODE_RATE_LIMITED:
        return None
    return {"Retry-After": str(seconds or RETRY_AFTER_SECONDS)}


def _browse_error(e: BrowseError) -> HTTPException:
    return _error(e.status, e.code, e.message, _retry_after(e.code))


def _write_error(e: LibraryWriteError) -> HTTPException:
    status, code, message = WRITE_ERRORS.get(e.reason, WRITE_ERRORS[REASON_UNAVAILABLE])
    return _error(status, code, message, _retry_after(code, e.retry_after))


def _engine():
    return get_deps().engine


def _browser() -> LibraryBrowser:
    """The browser of the agent's library. 404 ``no_library`` without a
    library, and while Nerve has no current or last good library document
    (the gateway offers no library, or no read succeeded): then each route
    reads and changes nothing."""
    engine = _engine()
    browser = getattr(engine, "library_browser", None) if engine is not None else None
    if browser is None or browser.library.catalog is None:
        raise _error(
            STATUS_OF_CODE[CODE_NO_LIBRARY], CODE_NO_LIBRARY, "This agent has no skills library.",
        )
    return browser


def _item_id(item_id: str) -> str:
    if not is_library_item_id(item_id):
        raise _error(
            STATUS_INVALID_ITEM, CODE_INVALID_ITEM, "This is not the id of a library item.",
        )
    return item_id


def _installed_by(catalog: LibraryCatalog | None, item_id: str) -> str | None:
    """How the item is in the agent's set, ``None`` when it is not."""
    item = catalog.item(item_id) if catalog is not None else None
    return item.installed_by if item is not None and item.usable else None


def _result_item(item: BrowseItem, catalog: LibraryCatalog | None) -> dict:
    return {
        "id": item.id,
        "kind": item.kind,
        "name": item.name,
        "description": item.description,
        "tags": list(item.tags),
        "availability": item.availability,
        "version": item.version,
        "digest": item.digest,
        "size": item.size,
        "agents": item.agents,
        "installed_by": _installed_by(catalog, item.id),
    }


@router.get(f"{PREFIX}/browse")
async def browse_library(
    request: Request,
    # Declared for the API schema only: the raw query below is the one that
    # the route reads and checks.
    q: str | None = Query(default=None, description="The search text."),
    tags: str | None = Query(default=None, description="At most 5 tags, joined by commas."),
    page: str | None = Query(default=None, description="The page, 1 to 1000."),
):
    """One page of the items that the organization offers, with the tags
    of all results and how each item is in this agent's set. The query
    (``q``, ``tags``, ``page``) gets the rules of the gateway: a raw query
    above 16 KiB or not form encoded, any parameter given twice, or an empty
    ``page`` is ``400 invalid_request``. Another parameter given once is
    ignored and not sent to the gateway."""
    browser = _browser()
    try:
        values = parse_raw_query(request.scope.get("query_string", b""))
        if any(len(given) > 1 for given in values.values()):
            raise BrowseError(CODE_INVALID_REQUEST, "A parameter is in the request twice.")
        q, tags, page = (values[name][0] if name in values else None for name in BROWSE_PARAMS)
        result = await browser.browse(check_query(q, tags, page))
    except BrowseError as e:
        raise _browse_error(e) from None
    catalog = browser.library.catalog
    return {
        "items": [_result_item(item, catalog) for item in result.items],
        "tags": [{"tag": tag, "count": count} for tag, count in result.tags],
        "total": result.total,
        "page": result.page,
        "pages": result.pages,
    }


def _item_file(file: ContentFile) -> dict:
    """A file of the item detail: ``{path, content}`` for a text file,
    ``{path, size, binary: true}`` with no content for an image."""
    if isinstance(file.content, bytes):
        return {"path": file.path, "size": len(file.content), "binary": True}
    return {"path": file.path, "content": file.content}


@router.get(f"{PREFIX}/items/{{item_id:path}}")
async def library_item(item_id: str):
    """One item with its files: from the cache for an item of the agent's
    set, else from its archive, which Nerve fetches by digest, checks and
    keeps in the cache. A text file has its text; an image has its size and
    no content (:func:`_item_file`). For an item that is not in the set,
    Nerve asks the gateway each time whether the organization offers it.
    The detail of an item of the set has no use count (``agents`` null)."""
    item_id = _item_id(item_id)
    browser = _browser()
    catalog = browser.library.catalog
    in_set = catalog.item(item_id) if catalog is not None else None
    try:
        found = await browser.find(item_id) if in_set is None or not in_set.usable else None
    except BrowseError as e:
        raise _browse_error(e) from None
    source = in_set if in_set is not None and in_set.usable else found
    if source is None:
        raise _error(
            STATUS_OF_CODE[CODE_NOT_FOUND], CODE_NOT_FOUND,
            "The library does not offer this item to this agent.",
        )
    try:
        files = await browser.content(source.digest, source.size)
    except BrowseError as e:
        raise _browse_error(e) from None
    # The files of an item of the current document are in the cache now. When
    # the last scan does not hold that release (a fetch here, a fetch of
    # another process, or a scan that failed), scan again.
    await _engine().library_content_arrived(source.digest)
    return {
        "id": source.id,
        "name": source.name,
        "description": source.description,
        "tags": list(source.tags),
        "version": source.version,
        "digest": source.digest,
        "size": source.size,
        "agents": found.agents if found is not None else None,
        "installed_by": _installed_by(browser.library.catalog, item_id),
        "files": [_item_file(f) for f in files],
    }


def _person(actor: Actor) -> str:
    """The principal of a write: the actor of the request, who must be a
    person. The gateway names this person to the control plane, which
    checks that the person can make the change in the console."""
    refuse_non_person(actor, {
        "code": CODE_NOT_PERSON,
        "message": "Only a person can change the library skills of this agent.",
    })
    return actor.actor_id


async def _change_answer(engine, item_id: str) -> dict:
    """The answer of an install or a remove: ``installed_by`` of the
    catalog after the write, and ``enabled``, whether the item is on now
    (``null`` when it is not in the agent's set)."""
    installed_by = _installed_by(engine.library.catalog, item_id)
    enabled = None
    if installed_by is not None and engine._skill_manager is not None:
        enabled = await engine._skill_manager.is_enabled(item_id)
    return {"id": item_id, "installed_by": installed_by, "enabled": enabled}


@router.put(f"{PREFIX}/installs/{{item_id:path}}")
async def install_library_item(item_id: str, actor: Actor = Depends(require_auth)):
    """Install an item on this agent, in the name of the person of the
    request, and turn it on. The organization must offer the item as
    Available."""
    item_id = _item_id(item_id)
    principal = _person(actor)
    _browser()  # 404 when the agent has no library
    ensure_not_locked("install a library skill")
    engine = _engine()
    try:
        await engine.install_library_item(item_id, principal)
    except LibraryWriteError as e:
        raise _write_error(e) from None
    await install_offers.settle(engine.notification_service, item_id, actor)
    return await _change_answer(engine, item_id)


@router.delete(f"{PREFIX}/installs/{{item_id:path}}")
async def remove_library_item(item_id: str, actor: Actor = Depends(require_auth)):
    """Remove the install of an item from this agent, from the console or
    from Nerve, in the name of the person of the request. The on or off
    choice of the item stays. When the agent has no install of the item,
    the remove is done already."""
    item_id = _item_id(item_id)
    principal = _person(actor)
    _browser()  # 404 when the agent has no library
    ensure_not_locked("remove a library skill")
    engine = _engine()
    try:
        await engine.remove_library_item(item_id, principal)
    except LibraryWriteError as e:
        raise _write_error(e) from None
    return await _change_answer(engine, item_id)


def _release_query(version: str | None, digest: str | None) -> tuple[int, str]:
    """The release that the page showed, from the query: ``version`` (the
    version number in decimal digits, without a sign or a leading zero) and
    ``digest`` (``sha256:<64 hex>``)."""
    number = parse_version(version)
    if number is None or digest is None or not DIGEST_RE.fullmatch(digest):
        raise _error(
            STATUS_INVALID_RELEASE, CODE_INVALID_RELEASE,
            "The request does not name a valid version and digest.",
        )
    return number, digest


@router.put(f"{PREFIX}/pins/{{item_id:path}}")
async def pin_library_item(
    item_id: str,
    version: str | None = Query(default=None, description="The version number that the page showed."),
    digest: str | None = Query(default=None, description="The digest that the page showed."),
    actor: Actor = Depends(require_auth),
):
    """Pin an item to its current release, in the name of the person of the
    request: "Pin this version", and "Update" of a pinned item. ``version``
    and ``digest`` name the release that the page showed; the library
    refuses another release with ``409 release_changed``, and a Required
    item with ``409 item_required``."""
    item_id = _item_id(item_id)
    principal = _person(actor)
    _browser()  # 404 when the agent has no library
    ensure_not_locked("pin a library skill")
    version, digest = _release_query(version, digest)
    engine = _engine()
    try:
        await engine.pin_library_item(item_id, version, digest, principal)
    except LibraryWriteError as e:
        raise _write_error(e) from None
    return await _change_answer(engine, item_id)


@router.delete(f"{PREFIX}/pins/{{item_id:path}}")
async def follow_library_item(item_id: str, actor: Actor = Depends(require_auth)):
    """Remove the pin of an item, in the name of the person of the request:
    "Follow updates". When the item has no pin, the change is done
    already."""
    item_id = _item_id(item_id)
    principal = _person(actor)
    _browser()  # 404 when the agent has no library
    ensure_not_locked("change a library skill")
    engine = _engine()
    try:
        await engine.follow_library_item(item_id, principal)
    except LibraryWriteError as e:
        raise _write_error(e) from None
    return await _change_answer(engine, item_id)


def _release(release: LibraryItem | Release) -> dict:
    return {
        "version": release.version, "digest": release.digest,
        "name": release.name, "description": release.description,
    }


def _diff_files(served: list[ContentFile], latest: list[ContentFile]) -> list[dict]:
    """The diff of each file of two releases: ``SKILL.md`` first, then the
    other paths in byte order. An image gives a diff with ``binary`` true
    and no lines; it is ``unchanged`` when its bytes are the same. Blocking."""
    old = {f.path: f.content for f in served}
    new = {f.path: f.content for f in latest}
    paths = sorted(old.keys() | new.keys(), key=lambda p: (p != SKILL_FILE, p.encode()))
    diffs = []
    for path in paths:
        before, after = old.get(path), new.get(path)
        if isinstance(before, bytes) or isinstance(after, bytes):
            diffs.append(compute_binary_file_diff(before, after, path))
            continue
        diff = compute_file_diff(before, after, path)
        # The page shows the patch only.
        diff.pop("markdown_content", None)
        diff.pop("markdown_truncated", None)
        diffs.append(diff)
    return diffs


@router.get(f"{PREFIX}/offers/{{item_id:path}}")
async def library_offer(item_id: str):
    """The current release that a pinned item offers (``latest`` of the
    document): its name, its description, and the diff of each file
    against the release that Nerve serves. ``404 no_offer`` when the item
    has no pin in effect with a higher current release."""
    item_id = _item_id(item_id)
    browser = _browser()
    catalog = browser.library.catalog
    item = catalog.item(item_id) if catalog is not None else None
    if item is None or not item.usable or item.latest is None:
        raise _error(STATUS_NOT_FOUND, CODE_NO_OFFER, "This library skill has no newer version.")
    latest = item.latest
    try:
        served_files = await browser.content(item.digest, item.size)
        latest_files = await browser.content(latest.digest, latest.size)
    except BrowseError as e:
        raise _browse_error(e) from None
    return {
        "id": item_id,
        "served": _release(item),
        "latest": _release(latest),
        "files": await asyncio.to_thread(_diff_files, served_files, latest_files),
    }


@router.post(f"{PREFIX}/copies/{{item_id:path}}")
async def copy_library_item(
    item_id: str,
    version: str | None = Query(default=None, description="The version number that the page showed."),
    digest: str | None = Query(default=None, description="The digest that the page showed."),
    actor: Actor = Depends(require_auth),
):
    """"Make own copy": the workspace skill ``<slug>`` with the files of the
    release that Nerve serves, which ``version`` and ``digest`` name as the
    page showed it; then the library skill is off. Nerve writes the
    frontmatter of the copy from the name, the description and the version
    of the release, the number as a quoted string (``version: "3"``). The
    copy has no link to the library, and the request makes no request to
    the gateway. The install of the item stays. The Skills library offers
    Remove for an install from the console or from this agent, when changes
    are allowed.

    ``409 release_changed`` when Nerve serves another release now, ``409
    item_required`` for a Required item, ``409 skill_exists`` when
    ``skills/<slug>/`` exists."""
    item_id = _item_id(item_id)
    _person(actor)
    library = _browser().library
    ensure_not_locked("make an own copy of a library skill")
    shown = _release_query(version, digest)
    engine = _engine()
    mgr = getattr(engine, "_skill_manager", None)
    if mgr is None:
        raise HTTPException(status_code=503, detail="Skills system not available")
    catalog = library.catalog
    item = catalog.item(item_id) if catalog is not None else None
    if item is None or not item.usable:
        raise _error(STATUS_NOT_FOUND, CODE_NOT_ON_AGENT, "This library skill is not on this agent.")
    if item.required:
        raise _write_error(LibraryWriteError(REASON_ITEM_REQUIRED))
    if shown != (item.version, item.digest):
        raise _write_error(LibraryWriteError(REASON_RELEASE_CHANGED))
    if not await asyncio.to_thread(library.cached, item.digest):
        raise _error(
            STATUS_CONFLICT, CODE_NO_FILES,
            "Nerve does not have the files of this version yet. Try again later.",
        )
    copy_id = item_slug(item_id)
    if copy_id in SHADOWED_SKILL_IDS:
        raise _error(
            STATUS_COPY_NOT_POSSIBLE, CODE_COPY_NOT_POSSIBLE,
            f"A skill of this agent cannot have the id {copy_id}: the Skills page cannot open it.",
        )
    try:
        await mgr.make_own_copy(
            item_id, copy_id, library.folder(item.digest),
            name=item.name, description=item.description, version=str(item.version),
        )
    except (SkillExistsError, ReadOnlySkillError):
        raise _error(
            STATUS_CONFLICT, CODE_SKILL_EXISTS,
            f"This agent has a skill {copy_id} already. Nerve does not change it.",
        ) from None
    except SkillCopyError as e:
        raise _error(STATUS_COPY_NOT_POSSIBLE, CODE_COPY_NOT_POSSIBLE, str(e)) from None
    except RequiredSkillError:
        # The organization made the item Required after the check above.
        raise _write_error(LibraryWriteError(REASON_ITEM_REQUIRED)) from None
    # The new workspace skill gets its index row. A scan that fails runs
    # again at the next read of the library.
    await library.rescan()
    return {**await _change_answer(engine, item_id), "copy_id": copy_id}

"""Skill routes."""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from nerve.config import is_locked
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.skills.library import (
    SOURCE_LIBRARY,
    GatewayLibrary,
    LibraryCatalog,
    LibrarySource,
    parse_version,
)
from nerve.skills.manager import (
    SOURCE_WORKSPACE,
    SessionSkill,
    SessionSkillSet,
    SkillContentError,
    SkillManager,
    validate_skill_id,
)
from nerve.skills.sources import is_qualified_id

router = APIRouter(dependencies=[Depends(require_auth)])


class SkillCreateRequest(BaseModel):
    name: str
    description: str
    content: str = ""
    version: str = "1.0.0"


class SkillUpdateRequest(BaseModel):
    content: str


class SkillToggleRequest(BaseModel):
    enabled: bool


# The answer of the list. The route names it with ``responses``, as in tasks.py.


class SkillLibraryManager(BaseModel):
    name: str
    url: str


class SkillPin(BaseModel):
    version: int
    in_effect: bool
    reason: Literal["", "withdrawn", "required"]


class SkillRelease(BaseModel):
    version: int
    digest: str
    name: str
    description: str


class Skill(BaseModel):
    """The row of a skill. Only a library skill that is in the library document
    has the fields from ``digest`` on."""

    id: str
    name: str
    description: str
    version: str | int = Field(description="A number only for a library skill")
    source: str = Field(description="workspace, platform, library or another read-only source")
    enabled: int | bool = Field(description="1 or 0. true or false when failed is true")
    user_invocable: int | bool = Field(description="As enabled")
    model_invocable: int | bool = Field(description="As enabled")
    allowed_tools: list[str] | None
    metadata: dict[str, Any]
    created_at: str | None
    updated_at: str | None
    total_invocations: int
    success_count: int
    avg_duration_ms: float | None
    last_used: str | None
    digest: str | None = None
    installed_by: Literal["required", "default", "console", "agent"] | None = None
    locked: bool | None = None
    managed_by: SkillLibraryManager | None = None
    failed: bool | None = None
    pin: SkillPin | None = None
    latest: SkillRelease | None = None


class SkillSuspension(BaseModel):
    id: str
    name: str
    reason: str


class SkillLibrary(BaseModel):
    offered: bool
    managed_by: SkillLibraryManager | None
    changes_allowed: bool
    suspended: list[SkillSuspension]


class SkillList(BaseModel):
    skills: list[Skill]
    library: SkillLibrary | None = Field(None, description="Only with a library document")


def _require_skill_manager():
    deps = get_deps()
    if not deps.engine or not hasattr(deps.engine, '_skill_manager') or not deps.engine._skill_manager:
        raise HTTPException(status_code=503, detail="Skills system not available")
    return deps.engine._skill_manager


def _library_source(mgr: SkillManager | None) -> LibrarySource | None:
    for source in mgr.sources if mgr is not None else ():
        if isinstance(source, LibrarySource):
            return source
    return None


def _managed_by(catalog: LibraryCatalog | None) -> dict | None:
    managed_by = catalog.managed_by if catalog is not None else None
    return {"name": managed_by.name, "url": managed_by.url} if managed_by is not None else None


def _library_fields(catalog: LibraryCatalog | None, skill_id: str, *, failed: bool = False) -> dict:
    """What the Skills page shows of a library skill, from one document:
    how it got on the agent (``required``, ``default``, ``console`` or
    ``agent``), whether a person cannot turn it off, who manages the library
    and where, whether Nerve could not get its content (``failed``), the
    release that Nerve serves (``version``, its number, ``name``,
    ``description`` and ``digest``), its ``pin`` (``null``, or the pinned
    version, whether the pin is in effect, and the reason when it is not),
    and the current release that a pinned item offers (``latest``)."""
    item = catalog.item(skill_id) if catalog is not None else None
    if item is None or not item.usable:
        return {}
    pin, latest = item.pin, item.latest
    return {
        "version": item.version,
        "name": item.name,
        "description": item.description,
        "digest": item.digest,
        "installed_by": item.installed_by,
        "locked": item.required,
        "managed_by": _managed_by(catalog),
        "failed": failed,
        "pin": (
            {"version": pin.version, "in_effect": pin.in_effect, "reason": pin.reason}
            if pin is not None else None
        ),
        "latest": (
            {
                "version": latest.version, "digest": latest.digest,
                "name": latest.name, "description": latest.description,
            }
            if latest is not None else None
        ),
    }


def _library_skill_set(
    library: GatewayLibrary, catalog: LibraryCatalog | None, skill_id: str,
) -> SessionSkillSet | None:
    """The release of a library skill that Nerve serves in ``catalog``, as
    a skill set of one skill, so that the text, the references and the
    fields of one answer are all of one release. ``None`` for another
    skill."""
    item = catalog.item(skill_id) if catalog is not None else None
    if item is None or not item.usable:
        return None
    return SessionSkillSet({skill_id: SessionSkill(
        id=skill_id, source=SOURCE_LIBRARY, path=library.folder(item.digest),
        version=str(item.version), digest=item.digest, name=item.name,
        description=item.description, model_invocable=True,
    )})


def _failed_rows(
    catalog: LibraryCatalog | None, listed: set[str], preferences: dict[str, bool],
) -> list[dict]:
    """A row for each item that Nerve serves but whose content is not in
    the cache: the scan does not index it, and the page shows it as
    failed."""
    rows = []
    for item in catalog.items if catalog is not None else ():
        if not item.usable or item.id in listed:
            continue
        rows.append({
            "id": item.id, "name": item.name, "description": item.description,
            "version": item.version,
            "enabled": item.required or preferences.get(item.id, True),
            "user_invocable": True, "model_invocable": True, "allowed_tools": None,
            "metadata": {}, "created_at": None, "updated_at": None,
            "total_invocations": 0, "success_count": 0, "avg_duration_ms": None,
            "last_used": None, "source": SOURCE_LIBRARY,
            **_library_fields(catalog, item.id, failed=True),
        })
    return rows


def _library_state(catalog: LibraryCatalog) -> dict:
    """The library of the agent for the Skills page: who manages it,
    whether a person can install, remove, pin and copy items (not on a
    locked instance), and the items that the organization suspended, with
    its reason."""
    return {
        "offered": True,
        "managed_by": _managed_by(catalog),
        "changes_allowed": not is_locked(),
        "suspended": [
            {"id": entry.id, "name": entry.name, "reason": entry.reason}
            for entry in catalog.suspended
        ],
    }


@router.get("/api/skills", responses={200: {"model": SkillList}})
async def list_skills():
    """List all skills with usage stats and where each one comes from."""
    deps = get_deps()
    skills = await deps.db.get_all_skills_with_stats()
    mgr = getattr(deps.engine, "_skill_manager", None) if deps.engine else None
    source = _library_source(mgr)
    catalog = source.library.catalog if source is not None else None
    rows = []
    for skill in skills:
        skill["source"] = mgr.source(skill["id"]) if mgr else SOURCE_WORKSPACE
        if skill["source"] == SOURCE_LIBRARY:
            # A row of an earlier scan can have no fields in this document.
            # The answer gives a library version as a number: the number of
            # the stored text, and no row when that text is not a number.
            fields = _library_fields(catalog, skill["id"]) or {
                "version": parse_version(skill.get("version")),
            }
            if fields["version"] is None:
                continue
            skill.update(fields)
        rows.append(skill)
    skills = rows
    if catalog is None:
        # No library document (local mode, no mcp_gateway_url, or the
        # gateway offers no library): the answer has no library member.
        return {"skills": skills}
    # The index can still hold a skill that the organization suspended,
    # until the scan after the read: the page shows it as suspended only.
    skills = [skill for skill in skills if not catalog.is_suspended(skill["id"])]
    listed = {skill["id"] for skill in skills}
    skills.extend(_failed_rows(catalog, listed, await deps.db.get_skill_preferences()))
    return {"skills": skills, "library": _library_state(catalog)}


# The bare skill ids whose ``GET /api/skills/<id>`` a route above the detail
# route answers: a skill with such an id has no detail view.
SHADOWED_SKILL_IDS = frozenset({"stats"})


@router.get("/api/skills/stats")
async def skill_stats():
    """Aggregate usage stats across all skills."""
    deps = get_deps()
    stats = await deps.db.get_skill_stats()
    return {"stats": stats}


@router.post("/api/skills/sync")
async def sync_skills():
    """Re-scan filesystem and sync skills to DB."""
    mgr = _require_skill_manager()
    skills = await mgr.discover()
    return {
        "synced": len(skills),
        "skills": [{"id": s.id, "name": s.name, "source": s.source} for s in skills],
    }


# A skill id is bare (``deploy``) or qualified (``@scope/deploy``), so the
# routes take it with Starlette's ``path`` converter. The routes with a suffix
# come before ``GET /api/skills/{skill_id:path}``, which matches any rest.


def _scope_only(skill_id: str) -> bool:
    """``@scope`` with no slug: the first half of a qualified id."""
    return skill_id.startswith("@") and "/" not in skill_id


@router.get("/api/skills/{skill_id:path}/usage")
async def get_skill_usage(skill_id: str, limit: int = 50):
    """Get usage history for a skill."""
    if _scope_only(skill_id) and is_qualified_id(f"{skill_id}/usage"):
        # ``GET /api/skills/@scope/usage`` is the detail of ``@scope/usage``.
        return await get_skill_detail(f"{skill_id}/usage")
    validate_skill_id(skill_id)
    deps = get_deps()
    usage = await deps.db.get_skill_usage(skill_id, limit=min(limit, 200))
    stats = await deps.db.get_skill_stats(skill_id)
    return {
        "usage": usage,
        "stats": stats[0] if stats else {"total_invocations": 0, "success_count": 0, "avg_duration_ms": None, "last_used": None},
    }


@router.patch("/api/skills/{skill_id:path}/toggle")
async def toggle_skill(skill_id: str, req: SkillToggleRequest):
    """Enable or disable a skill."""
    mgr = _require_skill_manager()
    success = await mgr.toggle_skill(skill_id, req.enabled)
    if not success:
        raise HTTPException(status_code=404, detail="Skill not found")
    return {"id": skill_id, "enabled": req.enabled}


@router.get("/api/skills/{skill_id:path}")
async def get_skill_detail(skill_id: str):
    """Get full skill content + metadata + usage stats.

    ``references`` are the files under ``references/``, as paths relative
    to it. ``files`` are the files that ``skill_get`` lists: each file of
    the skill folder other than ``SKILL.md`` and ``scripts/``, as paths
    relative to the skill folder, at most 200 in path order.

    A library skill is answered from one document, read before the first
    ``await``: the text, the files and the library fields are of the
    release that Nerve served at that moment."""
    deps = get_deps()
    mgr = _require_skill_manager()
    source = _library_source(mgr)
    catalog = source.library.catalog if source is not None else None
    skill_set = _library_skill_set(source.library, catalog, skill_id) if source is not None else None
    skill = await mgr.get_skill(skill_id, skill_set)
    if not skill:
        raise HTTPException(status_code=404, detail="Skill not found")

    db_row = await deps.db.get_skill_row(skill_id)
    stats = await deps.db.get_skill_stats(skill_id)
    usage = await deps.db.get_skill_usage(skill_id, limit=20)
    refs = await mgr.list_references(skill_id, skill_set)
    files = (await mgr.list_files(skill_id, skill_set)).paths
    library = (
        {**_library_fields(catalog, skill.id), "changes_allowed": not is_locked()}
        if skill.source == SOURCE_LIBRARY else {}
    )

    return {
        "id": skill.id,
        "name": skill.name,
        "description": skill.description,
        "version": skill.version,
        "enabled": db_row.get("enabled", True) if db_row else True,
        "user_invocable": skill.user_invocable,
        "model_invocable": skill.model_invocable,
        "allowed_tools": skill.allowed_tools,
        "has_references": skill.has_references,
        "has_scripts": skill.has_scripts,
        "has_assets": skill.has_assets,
        "source": skill.source,
        "content": skill.content,
        "raw": skill.raw,
        "references": refs,
        "files": files,
        "stats": stats[0] if stats else {"total_invocations": 0, "success_count": 0, "avg_duration_ms": None, "last_used": None},
        "recent_usage": usage,
        "created_at": db_row.get("created_at") if db_row else None,
        "updated_at": db_row.get("updated_at") if db_row else None,
        **library,
    }


@router.post("/api/skills")
async def create_skill(req: SkillCreateRequest):
    """Create a new skill. A description that is too long gets HTTP 400."""
    mgr = _require_skill_manager()
    try:
        skill = await mgr.create_skill(
            name=req.name, description=req.description,
            content=req.content, version=req.version,
        )
    except SkillContentError as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
    return {"id": skill.id, "name": skill.name, "created": True}


@router.put("/api/skills/{skill_id:path}")
async def update_skill(skill_id: str, req: SkillUpdateRequest):
    """Update a skill's SKILL.md content. A frontmatter with a problem gets
    HTTP 400 with the sentence of the problem, and the file stays as it is."""
    mgr = _require_skill_manager()
    try:
        skill = await mgr.update_skill(skill_id, req.content)
    except SkillContentError as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
    if not skill:
        raise HTTPException(status_code=404, detail="Skill not found")
    return {"id": skill.id, "name": skill.name, "updated": True}


@router.delete("/api/skills/{skill_id:path}")
async def delete_skill(skill_id: str):
    """Delete a skill."""
    mgr = _require_skill_manager()
    await mgr.delete_skill(skill_id)
    return {"id": skill_id, "deleted": True}

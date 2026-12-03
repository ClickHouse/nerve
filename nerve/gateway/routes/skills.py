"""Skill routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.skills.library import SOURCE_LIBRARY, LibraryCatalog, LibrarySource
from nerve.skills.manager import SOURCE_WORKSPACE, SkillManager, validate_skill_id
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


def _require_skill_manager():
    deps = get_deps()
    if not deps.engine or not hasattr(deps.engine, '_skill_manager') or not deps.engine._skill_manager:
        raise HTTPException(status_code=503, detail="Skills system not available")
    return deps.engine._skill_manager


def _library_catalog(mgr: SkillManager | None) -> LibraryCatalog | None:
    """The last good library document of the manager's library source."""
    for source in mgr.sources if mgr is not None else ():
        if isinstance(source, LibrarySource):
            return source.library.catalog
    return None


def _library_fields(catalog: LibraryCatalog | None, skill_id: str) -> dict:
    """What the Skills page shows of a library skill: how it got on the
    agent, whether a person cannot turn it off, and who manages the library
    and where. The ``version`` of a library skill is already the version of
    the document."""
    item = catalog.item(skill_id) if catalog is not None else None
    if item is None or not item.usable:
        return {}
    managed_by = catalog.managed_by
    return {
        "installed_by": item.installed_by,
        "locked": item.required,
        "managed_by": (
            {"name": managed_by.name, "url": managed_by.url} if managed_by is not None else None
        ),
    }


@router.get("/api/skills")
async def list_skills():
    """List all skills with usage stats and where each one comes from."""
    deps = get_deps()
    skills = await deps.db.get_all_skills_with_stats()
    mgr = getattr(deps.engine, "_skill_manager", None) if deps.engine else None
    catalog = _library_catalog(mgr)
    for skill in skills:
        skill["source"] = mgr.source(skill["id"]) if mgr else SOURCE_WORKSPACE
        if skill["source"] == SOURCE_LIBRARY:
            skill.update(_library_fields(catalog, skill["id"]))
    return {"skills": skills}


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
    """Get full skill content + metadata + usage stats."""
    deps = get_deps()
    mgr = _require_skill_manager()
    skill = await mgr.get_skill(skill_id)
    if not skill:
        raise HTTPException(status_code=404, detail="Skill not found")

    db_row = await deps.db.get_skill_row(skill_id)
    stats = await deps.db.get_skill_stats(skill_id)
    usage = await deps.db.get_skill_usage(skill_id, limit=20)
    refs = await mgr.list_references(skill_id)
    library = (
        _library_fields(_library_catalog(mgr), skill.id) if skill.source == SOURCE_LIBRARY else {}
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
        "stats": stats[0] if stats else {"total_invocations": 0, "success_count": 0, "avg_duration_ms": None, "last_used": None},
        "recent_usage": usage,
        "created_at": db_row.get("created_at") if db_row else None,
        "updated_at": db_row.get("updated_at") if db_row else None,
        **library,
    }


@router.post("/api/skills")
async def create_skill(req: SkillCreateRequest):
    """Create a new skill."""
    mgr = _require_skill_manager()
    skill = await mgr.create_skill(
        name=req.name, description=req.description,
        content=req.content, version=req.version,
    )
    return {"id": skill.id, "name": skill.name, "created": True}


@router.put("/api/skills/{skill_id:path}")
async def update_skill(skill_id: str, req: SkillUpdateRequest):
    """Update a skill's SKILL.md content."""
    mgr = _require_skill_manager()
    skill = await mgr.update_skill(skill_id, req.content)
    if not skill:
        raise HTTPException(status_code=404, detail="Skill not found")
    return {"id": skill.id, "name": skill.name, "updated": True}


@router.delete("/api/skills/{skill_id:path}")
async def delete_skill(skill_id: str):
    """Delete a skill."""
    mgr = _require_skill_manager()
    await mgr.delete_skill(skill_id)
    return {"id": skill_id, "deleted": True}

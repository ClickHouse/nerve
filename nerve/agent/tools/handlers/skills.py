"""Skill tool handlers — skill_list, skill_get, skill_read_reference,
skill_run_script, skill_create, skill_update.
"""

from __future__ import annotations

import logging
import time

from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.agent.tools.schemas import (
    SKILL_CREATE_SCHEMA,
    SKILL_GET_SCHEMA,
    SKILL_LIST_SCHEMA,
    SKILL_READ_REFERENCE_SCHEMA,
    SKILL_RUN_SCRIPT_SCHEMA,
    SKILL_UPDATE_SCHEMA,
)
from nerve.skills.descriptions import description_problem, shown_description
from nerve.skills.manager import (
    ACTION_CREATE,
    ACTION_UPDATE,
    SOURCE_WORKSPACE,
    SessionSkillSet,
    SkillContent,
    SkillContentError,
    SkillExistsError,
    SkillFileList,
    SkillManager,
    SkillNotInSessionError,
)

logger = logging.getLogger(__name__)


def skill_off_message(skill_id: str) -> str:
    return f"Skill {skill_id} is turned off. A person can turn it on in the Skills page."


def _skill_off(skill_id: str) -> ToolResult:
    return ToolResult.text(skill_off_message(skill_id))


def _read_only_mark(source: str | None) -> str:
    """``[platform, read only] `` for a skill of a read-only source."""
    if not source or source == SOURCE_WORKSPACE:
        return ""
    return f"[{source}, read only] "


def _more_files(listing: SkillFileList) -> str | None:
    """The line after the files that skill_get names, for the files of the
    skill that it does not name; ``None`` when it names all of them."""
    if listing.complete:
        if not listing.more:
            return None
        return f"  - and {listing.more} more {'file' if listing.more == 1 else 'files'}"
    stopped = (
        f"Nerve stopped the count after {listing.walked} files and folders of the skill folder"
    )
    if listing.more:
        return f"  - and at least {listing.more} more files: {stopped}"
    return f"  - {stopped}, so the skill can have more files"


async def skill_summaries(ctx: ToolContext) -> list[dict]:
    """The skills that are on, for a tool that lists them: the session's
    skills when the context has a skill set, else every skill, read live."""
    if ctx.skill_set is not None:
        return await ctx.skill_manager.session_summaries(ctx.skill_set)
    return await ctx.skill_manager.get_enabled_summaries()


async def skill_list_handler(ctx: ToolContext, args: dict) -> ToolResult:
    if not ctx.skill_manager:
        return ToolResult.text("Skills system not available.")

    try:
        summaries = await skill_summaries(ctx)
        if not summaries:
            return ToolResult.text("No skills available.")

        lines = [f"**{len(summaries)} skill(s) available:**\n"]
        for s in summaries:
            mark = _read_only_mark(s.get("source"))
            lines.append(f"- **{s['name']}** (`{s['id']}`): {mark}{shown_description(s['description'])}")

        return ToolResult.text("\n".join(lines))
    except Exception as e:
        logger.error("skill_list failed: %s", e)
        return ToolResult.text(f"Error listing skills: {e}")


async def skill_text(
    manager: SkillManager, skill: SkillContent, skill_set: SessionSkillSet | None,
) -> str:
    """The instructions of ``skill`` for the model, and the files and scripts
    of its folder."""
    parts = [f"# Skill: {skill.name} (v{skill.version})\n"]
    source = (
        f"{skill.source} (read only)" if _read_only_mark(skill.source) else skill.source
    )
    parts.append(f"Source: {source}\n")
    parts.append(skill.content)

    listing = await manager.list_files(skill.id, skill_set)
    more = _more_files(listing)
    if listing.paths or more:
        parts.append(
            "\n**Files of the skill** (paths relative to the skill folder; use "
            "`skill_read_reference` to load one):"
        )
        for f in listing.paths:
            parts.append(f"  - `{f}`")
        if more:
            parts.append(more)

    if skill.has_scripts:
        scripts = await manager.list_scripts(skill.id, skill_set)
        if scripts:
            parts.append("\n**Scripts available** (use `skill_run_script` to execute):")
            for s in scripts:
                parts.append(f"  - `{s}`")
    return "\n".join(parts)


async def skill_get_handler(ctx: ToolContext, args: dict) -> ToolResult:
    skill_id = args["name"]

    if not ctx.skill_manager:
        return ToolResult.text("Skills system not available.")

    try:
        if not await ctx.skill_manager.is_enabled(skill_id):
            return _skill_off(skill_id)
        start = time.monotonic()
        skill = await ctx.skill_manager.get_skill(skill_id, ctx.skill_set)
        duration_ms = int((time.monotonic() - start) * 1000)

        if not skill:
            return ToolResult.text(f"Skill not found: {skill_id}")

        await ctx.skill_manager.record_usage(
            skill_id=skill_id, session_id=ctx.session_id, invoked_by="model",
            duration_ms=duration_ms, success=True,
            source=skill.source, version=skill.version, digest=skill.digest,
        )

        return ToolResult.text(await skill_text(ctx.skill_manager, skill, ctx.skill_set))
    except SkillNotInSessionError as e:
        return ToolResult.text(str(e))
    except Exception as e:
        logger.error("skill_get failed: %s", e)
        if ctx.skill_manager:
            try:
                await ctx.skill_manager.record_usage(
                    skill_id=skill_id, session_id=ctx.session_id, invoked_by="model",
                    success=False, error=str(e),
                )
            except Exception:
                pass
        return ToolResult.text(f"Error loading skill: {e}")


async def skill_read_reference_handler(ctx: ToolContext, args: dict) -> ToolResult:
    skill_id = args["name"]
    rel_path = args["path"]

    if not ctx.skill_manager:
        return ToolResult.text("Skills system not available.")

    try:
        if not await ctx.skill_manager.is_enabled(skill_id):
            return _skill_off(skill_id)
        file = await ctx.skill_manager.read_reference(skill_id, rel_path, ctx.skill_set)
        if file is None:
            return ToolResult.text(f"Reference not found: {skill_id}/{rel_path}")
        if file.text is not None:
            return ToolResult.text(file.text)
        return ToolResult.text(
            f"The file {file.rel} of the skill {skill_id} is a binary file of {file.size} bytes, "
            f"so this tool does not show it as text. The file is at {file.path}. Open or copy it "
            "with your file tools."
        )
    except SkillNotInSessionError as e:
        return ToolResult.text(str(e))
    except Exception as e:
        return ToolResult.text(f"Error reading reference: {e}")


async def skill_run_script_handler(ctx: ToolContext, args: dict) -> ToolResult:
    skill_id = args["name"]
    rel_path = args["path"]
    script_args = args.get("args", "")

    if not ctx.skill_manager:
        return ToolResult.text("Skills system not available.")

    try:
        if not await ctx.skill_manager.is_enabled(skill_id):
            return _skill_off(skill_id)
        output = await ctx.skill_manager.run_script(
            skill_id, rel_path, script_args, skill_set=ctx.skill_set,
        )
        return ToolResult.text(output)
    except SkillNotInSessionError as e:
        return ToolResult.text(str(e))
    except Exception as e:
        return ToolResult.text(f"Error running script: {e}")


async def skill_create_handler(ctx: ToolContext, args: dict) -> ToolResult:
    name = args["name"]
    description = args["description"]
    content = args.get("content", "")

    if not ctx.skill_manager:
        return ToolResult.text("Skills system not available.")

    if not name or not description:
        return ToolResult.text("Both name and description are required.")
    problem = description_problem(description)
    if problem is not None:
        return ToolResult.text(f"The skill was not created. {problem}", is_error=True)

    try:
        meta = await ctx.skill_manager.create_skill(
            name=name, description=description, content=content,
        )
        await ctx.skill_manager.record_usage(
            skill_id=meta.id, session_id=ctx.session_id, invoked_by="model",
            success=True, source=SOURCE_WORKSPACE, version=meta.version,
            action=ACTION_CREATE,
        )
        return ToolResult.text(
            f"Skill created: **{meta.name}** (`{meta.id}`)\n"
            f"Path: {ctx.skill_manager.skills_dir / meta.id}/SKILL.md"
        )
    except SkillExistsError as e:
        return ToolResult.text(
            f"A skill with the id {e.skill_id} exists. Use skill_update to "
            f"change it, or choose another name."
        )
    except Exception as e:
        logger.error("skill_create failed: %s", e)
        return ToolResult.text(f"Error creating skill: {e}")


async def skill_update_handler(ctx: ToolContext, args: dict) -> ToolResult:
    skill_id = args["name"]
    content = args["content"]

    if not ctx.skill_manager:
        return ToolResult.text("Skills system not available.")

    try:
        meta = await ctx.skill_manager.update_skill(skill_id, content)
        if not meta:
            return ToolResult.text(f"Skill not found: {skill_id}")

        await ctx.skill_manager.record_usage(
            skill_id=skill_id, session_id=ctx.session_id, invoked_by="model",
            success=True, source=SOURCE_WORKSPACE, version=meta.version,
            action=ACTION_UPDATE,
        )
        return ToolResult.text(
            f"Skill updated: **{meta.name}** (`{meta.id}`) v{meta.version}"
        )
    except SkillContentError as e:
        logger.info("skill_update of %s refused: the frontmatter has a problem", skill_id)
        return ToolResult.text(
            f"The skill was not updated. {e} Fix the frontmatter and call skill_update again.",
            is_error=True,
        )
    except Exception as e:
        logger.error("skill_update failed: %s", e)
        return ToolResult.text(f"Error updating skill: {e}")


SKILL_LIST_SPEC = ToolSpec(
    name="skill_list",
    description="List all available skills with their descriptions. Use this to discover what skills are available before loading one.",
    input_schema=SKILL_LIST_SCHEMA,
    handler=skill_list_handler,
)

SKILL_GET_SPEC = ToolSpec(
    name="skill_get",
    description="Load the full content of a skill's SKILL.md instructions. Use this when you need to follow a skill's workflow.",
    input_schema=SKILL_GET_SCHEMA,
    handler=skill_get_handler,
)

SKILL_READ_REFERENCE_SPEC = ToolSpec(
    name="skill_read_reference",
    description=(
        "Read a file of a skill: a path that skill_get lists, relative to the skill folder (for "
        "example references/guide.md). A path relative to references/ works too. A text file "
        "gives its text. An image or another binary file gives its size and its path on disk, "
        "for your file tools. Load only when you need specific documentation."
    ),
    input_schema=SKILL_READ_REFERENCE_SCHEMA,
    handler=skill_read_reference_handler,
)

SKILL_RUN_SCRIPT_SPEC = ToolSpec(
    name="skill_run_script",
    description="Execute a script from a skill's scripts/ directory. Scripts run with a 30s timeout.",
    input_schema=SKILL_RUN_SCRIPT_SCHEMA,
    handler=skill_run_script_handler,
)

SKILL_CREATE_SPEC = ToolSpec(
    name="skill_create",
    description=(
        "Create a new skill. Use this to codify a reusable workflow, procedure, or domain knowledge "
        "into a skill that persists across sessions.\n\n"
        "When to create a skill:\n"
        "- You notice a multi-step workflow being repeated across sessions\n"
        "- The user asks you to 'remember how to do X' for a procedural task\n"
        "- You've built up domain-specific knowledge that future sessions would need\n"
        "- A complex task would benefit from step-by-step instructions\n\n"
        "The skill is written as a SKILL.md file with YAML frontmatter (name, description) "
        "and a markdown body containing instructions. The description decides if an agent finds "
        "the skill: say first when to use it. Under lockdown it refuses: use propose_config_change."
    ),
    input_schema=SKILL_CREATE_SCHEMA,
    handler=skill_create_handler,
)

SKILL_UPDATE_SPEC = ToolSpec(
    name="skill_update",
    description=(
        "Update an existing skill's SKILL.md content. Use this to refine, fix, or extend a skill "
        "based on new knowledge or after discovering the current instructions are incomplete.\n\n"
        "The content parameter should be the FULL SKILL.md file including the YAML frontmatter "
        "(--- delimited block with name and description) and the markdown body. "
        "Under lockdown it refuses: use propose_config_change."
    ),
    input_schema=SKILL_UPDATE_SCHEMA,
    handler=skill_update_handler,
)


SKILL_SPECS = [
    SKILL_LIST_SPEC,
    SKILL_GET_SPEC,
    SKILL_READ_REFERENCE_SPEC,
    SKILL_RUN_SCRIPT_SPEC,
    SKILL_CREATE_SPEC,
    SKILL_UPDATE_SPEC,
]

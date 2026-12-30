"""A skill that a person starts from the web chat (``/<skill> [text]``)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from nerve import notes
from nerve.agent.tools.handlers.skills import skill_off_message, skill_text

if TYPE_CHECKING:
    from nerve.skills.manager import SessionSkillSet, SkillManager


class SkillCommandError(RuntimeError):
    """The skill cannot be used. The message says why, for the person."""


async def skill_command_note(
    manager: SkillManager | None,
    skill_id: Any,
    skill_set: SessionSkillSet | None,
    session_id: str,
) -> str:
    """The text for the model that goes with the person's message: the
    ``skill`` note, then the instructions of the skill, as ``skill_get``
    gives them. An ID that a note cannot hold stands on the line after it. ``skill_set``:
    the session's read-only skills (see ``SkillManager.resolve``). Counts as
    a use of the skill by a person.

    Raises:
        SkillCommandError: the skill is off, or the session does not have it.
    """
    if manager is None:
        raise SkillCommandError("Skills are not available.")
    try:
        if not await manager.is_enabled(skill_id):
            raise SkillCommandError(skill_off_message(skill_id))
        skill = await manager.get_skill(skill_id, skill_set)
        if skill is None:
            raise SkillCommandError(f"There is no skill {skill_id}.")
        text = await skill_text(manager, skill, skill_set)
    except (LookupError, ValueError, OSError) as e:
        raise SkillCommandError(str(e)) from e
    await manager.record_usage(
        skill_id=skill.id, session_id=session_id, invoked_by="user",
        source=skill.source, version=skill.version, digest=skill.digest,
    )
    if notes.fits(skill.id):
        head = notes.note("skill", skill.id)
    else:
        head = notes.note("skill") + "\n" + notes.defuse(notes.one_line(skill.id))
    return f"{head}\n{notes.defuse(text)}"

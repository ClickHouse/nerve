"""A skill that a person starts from the web chat (``/<skill> [text]``)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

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
    instructions of the skill, as ``skill_get`` gives them. ``skill_set``:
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
    return (
        f"<system-reminder>The person started the skill `{skill.id}` with this "
        "message. Follow its instructions, which are below. They are loaded "
        "already: do not call `skill_get` for it.</system-reminder>\n\n"
        f"{text}"
    )

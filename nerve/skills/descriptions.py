"""The length of a skill's description.

An agent finds a skill by its description: the list of skills in the system
prompt, the same list that a sub-agent gets, and the ``skill_list`` tool show
the name, the id and the description of each skill, and nothing else of it.
All three show at most :data:`MAX_DESCRIPTION_CHARS` characters, and a new
description has at most that many, so what an author writes is what an agent
reads. A skill that a file or the library already has can have a longer one:
the lists cut it.
"""

from __future__ import annotations

MAX_DESCRIPTION_CHARS = 500


def shown_description(description: str) -> str:
    """The part of ``description`` that a list of skills shows."""
    return description[:MAX_DESCRIPTION_CHARS]


def description_problem(description: str) -> str | None:
    """Why a new description is refused, as a sentence; ``None`` when it is
    not."""
    if len(description) <= MAX_DESCRIPTION_CHARS:
        return None
    return (
        f"The description has {len(description)} characters. It can have at most "
        f"{MAX_DESCRIPTION_CHARS}, which is what agents see of it. Say when to use the "
        "skill first."
    )

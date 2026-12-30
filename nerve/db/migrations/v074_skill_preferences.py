"""V74: a person's on or off choice for each skill.

Adds the table ``skill_preferences``. One row is one skill that a person
turned on or off:

- ``skill_id``: the skill's id, as in ``skills.id``.
- ``enabled``: 1 for on, 0 for off. A skill with no row is on.
- ``updated_at``: the time of the last change (ISO 8601, UTC).

The ``skills`` table is an index of the skill folders, and a scan removes the
row of a skill that it does not find. This table is not part of the index, so
the choice stays when a skill is missing for one scan, and applies again when
the skill comes back. ``skills.enabled`` is a copy of it.

Each existing ``skills`` row with ``enabled = 0`` gets a row here. ``CREATE
... IF NOT EXISTS`` and ``INSERT OR IGNORE`` make a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS skill_preferences (
    skill_id   TEXT PRIMARY KEY,
    enabled    BOOLEAN NOT NULL,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO skill_preferences (skill_id, enabled, updated_at)
SELECT id, 0, COALESCE(updated_at, strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now'))
FROM skills
WHERE enabled = 0;
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v074: skill_preferences ready")

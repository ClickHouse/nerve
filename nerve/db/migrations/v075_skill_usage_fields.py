"""V75: what each skill usage record used.

Adds four columns to ``skill_usage``:

- ``source``: the name of the skill's source (``workspace``, ``platform``,
  or another read-only source).
- ``version``: the skill's version, from its ``SKILL.md`` frontmatter.
- ``digest``: the digest of the skill's content, when the source gives one.
  NULL for the workspace and the platform.
- ``action``: ``get`` for a ``skill_get`` call, ``create`` for
  ``skill_create`` and ``update`` for ``skill_update``. Only ``get`` counts
  as an invocation in the statistics.

Existing rows keep NULL in the first three columns and get ``get``. The
column check makes a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

COLUMNS = (
    ("source", "TEXT"),
    ("version", "TEXT"),
    ("digest", "TEXT"),
    ("action", "TEXT NOT NULL DEFAULT 'get'"),
)


async def _columns(db: aiosqlite.Connection, table: str) -> set[str]:
    async with db.execute(f"PRAGMA table_info({table})") as cursor:
        rows = await cursor.fetchall()
    return {row[1] for row in rows}


async def up(db: aiosqlite.Connection) -> None:
    have = await _columns(db, "skill_usage")
    for name, decl in COLUMNS:
        if name not in have:
            await db.execute(f"ALTER TABLE skill_usage ADD COLUMN {name} {decl}")
    logger.info("v075: skill_usage has source, version, digest and action")

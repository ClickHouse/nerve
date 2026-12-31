"""V85: what the agent changed in a new version of a plan.

Adds ``plans.change_note``: the note that the agent gives to ``plan_update``
(its argument ``feedback``), stored on the new version. ``plans.feedback``
holds only the words of the reviewer. NULL for a first proposal, for a new
version without a note, and for the rows that are already in the table: a
``superseded`` row of those can have the note of the agent in ``feedback``.
The column check makes a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)


async def _has_column(db: aiosqlite.Connection, table: str, column: str) -> bool:
    async with db.execute(f"PRAGMA table_info({table})") as cursor:
        rows = await cursor.fetchall()
    return any(row[1] == column for row in rows)


async def up(db: aiosqlite.Connection) -> None:
    if not await _has_column(db, "plans", "change_note"):
        await db.execute("ALTER TABLE plans ADD COLUMN change_note TEXT")
    logger.info("v085: plans.change_note present")

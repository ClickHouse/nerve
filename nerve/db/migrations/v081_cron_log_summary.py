"""V81: The result of a cron run in one line.

Adds ``cron_logs.summary``: the first sentence of the final message of an
agent run that succeeded (see :mod:`nerve.cron.summary`). The session list
shows it under the job, so that a job's row tells what its last run did.
``output`` cannot serve: it keeps the end of the run's whole text, which
for a long run starts in the middle of a sentence.

NULL for a run that failed, for source and workflow runs, and for the runs
that are already in the table. The column check makes a second run do
nothing.
"""

from __future__ import annotations

import aiosqlite


async def _has_column(db: aiosqlite.Connection, table: str, column: str) -> bool:
    async with db.execute(f"PRAGMA table_info({table})") as cursor:
        rows = await cursor.fetchall()
    return any(row[1] == column for row in rows)


async def up(db: aiosqlite.Connection) -> None:
    if await _has_column(db, "cron_logs", "summary"):
        return
    await db.execute("ALTER TABLE cron_logs ADD COLUMN summary TEXT")

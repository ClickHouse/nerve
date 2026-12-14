"""V79: Record the moment that a catch-up run stands in for.

Adds ``cron_logs.as_of``: for a catch-up of an agent or workflow job, the
time that its gates were asked about (``GateContext.as_of``). After a pause
of the machine, that is the time the run came due; at startup, the start of
the catch-up. The ``agent_activity`` gate starts the window of the job's next
run there, so work recorded after that moment counts for the next run (see
:meth:`nerve.db.cron.CronStore.has_activity_since_cron_run`).

UTC, in the form of ``CURRENT_TIMESTAMP``, like ``started_at``. NULL for
every other run and for the runs that are already in the table. The column
check makes a second run do nothing.
"""

from __future__ import annotations

import aiosqlite


async def _has_column(db: aiosqlite.Connection, table: str, column: str) -> bool:
    async with db.execute(f"PRAGMA table_info({table})") as cursor:
        rows = await cursor.fetchall()
    return any(row[1] == column for row in rows)


async def up(db: aiosqlite.Connection) -> None:
    if await _has_column(db, "cron_logs", "as_of"):
        return
    await db.execute("ALTER TABLE cron_logs ADD COLUMN as_of TIMESTAMP")

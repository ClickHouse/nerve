"""V88: sub-tasks, and what a task waits for.

``tasks.parent_id`` makes a task a sub-task of another one. There is one level.

``task_waits`` has one row for each thing that a task waits for: another task
(``on_task_id``) or a pull request (``on_url``). ``session_id`` is the session
that set the wait, NULL when no session did. ``over_at`` is the time when Nerve
ended the wait, and NULL while the task waits. The actor columns follow v048.

An existing install has no relations, so there is nothing to fill. A second
run does nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE INDEX IF NOT EXISTS idx_tasks_parent ON tasks(parent_id);

CREATE TABLE IF NOT EXISTS task_waits (
    id                 INTEGER PRIMARY KEY,
    task_id            TEXT NOT NULL REFERENCES tasks(id),
    on_task_id         TEXT REFERENCES tasks(id),
    on_url             TEXT COLLATE NOCASE REFERENCES pull_requests(url),
    session_id         TEXT,
    created_at         TEXT NOT NULL,
    actor_id           TEXT REFERENCES actor_refs(id),
    caused_by_actor_id TEXT REFERENCES actor_refs(id),
    over_at            TEXT,
    CHECK ((on_task_id IS NULL) != (on_url IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_task_waits_task ON task_waits(task_id);
CREATE INDEX IF NOT EXISTS idx_task_waits_url ON task_waits(on_url);
"""


async def up(db: aiosqlite.Connection) -> None:
    async with db.execute("PRAGMA table_info(tasks)") as cursor:
        columns = {row[1] for row in await cursor.fetchall()}
    if "parent_id" not in columns:
        await db.execute("ALTER TABLE tasks ADD COLUMN parent_id TEXT REFERENCES tasks(id)")
    await db.executescript(SQL)
    logger.info("v088: tasks.parent_id and task_waits present")

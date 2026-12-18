"""V82: the git checkouts each session works in."""

from __future__ import annotations

import aiosqlite

SQL = """
CREATE TABLE IF NOT EXISTS session_workspaces (
    session_id   TEXT NOT NULL,
    toplevel     TEXT NOT NULL,
    branch       TEXT,
    last_seen_at TEXT NOT NULL,
    PRIMARY KEY (session_id, toplevel)
);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)

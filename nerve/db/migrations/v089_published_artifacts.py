"""V89: the artifacts that the agent published from a workspace path.

The platform knows the artifacts of an agent, but not the path of each one.
``published_artifacts`` has one row for each artifact, with the values of its
highest version: ``path`` is the path of the bundle (``Bundle.path``), and
``session_id`` is the session that published the version, NULL when no session
did. A row stays when its session is deleted.

The paths of earlier artifacts are not known, so there is nothing to fill. A
second run does nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS published_artifacts (
    artifact_id  TEXT PRIMARY KEY,
    path         TEXT NOT NULL,
    title        TEXT NOT NULL,
    version      INTEGER NOT NULL,
    viewer_url   TEXT NOT NULL,
    expires_at   TEXT NOT NULL,
    published_at TEXT NOT NULL,
    session_id   TEXT
);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v089: published_artifacts ready")

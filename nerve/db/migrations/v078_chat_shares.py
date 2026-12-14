"""V78: the shares of chats.

A person can share a chat, or one answer of it, as an artifact on the
platform (``nerve/artifacts/chat_share.py``). The table ``chat_shares``
this migration adds keeps the artifact of each share, so that the next
share of the same chat or answer is a new version of that artifact. One row
is one share:

- ``session_id``: the chat. The row goes with it: ``delete_session``
  removes it, and the foreign key's cascade is the second line of defence.
- ``message_id``: the assistant message of a share of one answer, ``NULL``
  for a share of the whole chat. A chat has at most one row for each value
  (the unique index on ``session_id`` and ``COALESCE(message_id, 0)``; no
  message has the id 0).
- ``artifact_id``, ``version``, ``viewer_url``, ``title``: the artifact and
  its last version, as the platform answered the publish.
- ``shared_by``: the actor of the person who made the last version.
- ``created_at``, ``updated_at``: the time of the first share of this
  artifact and of its last version (ISO 8601, UTC).

``CREATE ... IF NOT EXISTS`` makes a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS chat_shares (
    session_id  TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    message_id  INTEGER,
    artifact_id TEXT NOT NULL,
    version     INTEGER NOT NULL,
    viewer_url  TEXT NOT NULL,
    title       TEXT NOT NULL,
    shared_by   TEXT REFERENCES actor_refs(id),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_chat_shares_scope
    ON chat_shares(session_id, COALESCE(message_id, 0));
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v078: chat_shares ready")

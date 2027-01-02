"""V90: the written summary of a chat.

The table ``session_summaries`` holds at most one row for each session, for
the experimental chat page (``nerve/agent/session_summaries.py``):

- ``session_id``: the chat. The row goes with it: ``delete_session`` removes
  it, and the foreign key follows a delete and a rename.
- ``summary``: the summary as JSON (``work``, ``now``, ``waits``, ``parts``,
  ``notes``; ``docs/api.md`` has the shape). NULL until a first run wrote one.
- ``partial``: 1 while the summary covers only a first piece of what its run
  had to cover. Its waiting points are then of the middle of the chat.
- ``through_message_id``, ``through_block``: the last place that the summary
  covers. ``through_block`` is NULL for a message without blocks.
- ``last_id``: the highest number that an id of a part, a note or a waiting
  point had, so that no id is used again for another thing.
- ``links``: JSON list of the pull requests and plans that the covered log
  names, the newest last.
- ``work``, ``open_waits``: the name of the work and the number of open
  points, for the session lists.
- ``model``, ``updated_at``: the model that wrote the summary, and when (ISO
  8601, UTC).
- ``error``: why the last run failed, as text for the person; NULL after a
  run that ended well.

``CREATE ... IF NOT EXISTS`` makes a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS session_summaries (
    session_id         TEXT PRIMARY KEY
                       REFERENCES sessions(id) ON DELETE CASCADE ON UPDATE CASCADE,
    summary            TEXT,
    partial            INTEGER NOT NULL DEFAULT 0,
    through_message_id INTEGER,
    through_block      INTEGER,
    last_id            INTEGER NOT NULL DEFAULT 0,
    links              TEXT,
    work               TEXT,
    open_waits         INTEGER NOT NULL DEFAULT 0,
    model              TEXT,
    updated_at         TEXT,
    error              TEXT
);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v090: session_summaries ready")

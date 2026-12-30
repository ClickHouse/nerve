"""V84: the people who have seen the tour of the web panel.

``tour_seen`` has one row for each person who started or skipped the tour.
The panel offers the tour to a person without a row. The migration adds a row
for each person that the database already knows, so the offer goes only to
people who come later. A new database has no people yet.

``CREATE ... IF NOT EXISTS`` and ``INSERT OR IGNORE`` let a run that stopped
halfway run again.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS tour_seen (
    actor_id TEXT PRIMARY KEY REFERENCES actor_refs(id),
    seen_at  TEXT NOT NULL
);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    await db.execute(
        "INSERT OR IGNORE INTO tour_seen (actor_id, seen_at) "
        "SELECT id, ? FROM actor_refs WHERE kind = 'human'",
        (datetime.now(timezone.utc).isoformat(),),
    )
    logger.info("v084: tour_seen ready")

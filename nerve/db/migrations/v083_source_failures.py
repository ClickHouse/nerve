"""V83: the sources that fail now.

Adds ``source_failures``, one row for each source whose latest run failed
(``CronService._source_health_changed``). A run that succeeds deletes the
row. The failures in a row, their start and whether their notice was made then
survive a restart, so that a restart neither repeats the notice that a source
failed nor loses the one that it works again.

``failing_since`` and ``last_failure_at`` are the first and the latest failure
in a row (ISO 8601, UTC). ``notified`` is 1 once the notice of the failure was
given to the notification service. The error text is not stored.

``CREATE ... IF NOT EXISTS`` makes a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS source_failures (
    source TEXT PRIMARY KEY,
    failures INTEGER NOT NULL,        -- failed runs in a row
    failing_since TEXT NOT NULL,
    last_failure_at TEXT NOT NULL,
    notified INTEGER NOT NULL DEFAULT 0
);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v083: source_failures created")

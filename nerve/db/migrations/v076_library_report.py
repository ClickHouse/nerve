"""V76: the usage that the library report sent.

In external mode, Nerve reports the library skills that it applied to the MCP
gateway (``POST <mcp_gateway_url>/library/applied``, ``nerve/skills/library_report.py``).
The report also counts the ``skill_get`` calls of each library version. This
migration adds the table ``library_report_state``, which holds at most one
row:

- ``usage_cursor``: the last ``skill_usage.id`` that a report with a 2xx
  answer counted. A row with a higher id is not counted yet.
- ``batch_id``, ``batch_end``, ``batch_usage``: the usage batch that Nerve
  sends until a report gets a 2xx answer. ``batch_id`` names it (empty when
  it counts no call), ``batch_end`` is its last ``skill_usage.id``, and
  ``batch_usage`` holds its counts (JSON). All three are NULL when there is no
  batch.
- ``updated_at``: the time of the last change (ISO 8601, UTC).

A batch stays the same until a 2xx answer, also across a restart: the
receiver adds the counts of a batch id once. ``CREATE ... IF NOT EXISTS``
makes a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS library_report_state (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    usage_cursor INTEGER NOT NULL,
    batch_id     TEXT,
    batch_end    INTEGER,
    batch_usage  TEXT,
    updated_at   TEXT NOT NULL,
    CHECK ((batch_id IS NULL) = (batch_end IS NULL)
           AND (batch_id IS NULL) = (batch_usage IS NULL))
);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v076: library_report_state ready")

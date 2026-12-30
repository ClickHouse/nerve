"""V80: indexes for three reads that went through a whole table.

* ``idx_notifications_created``: the notification list is the newest rows by
  ``created_at``. The only index with that column starts with ``status``, so a
  list without a status filter read and sorted every notification.

* ``idx_sessions_not_archived``: the sweep that finds sessions with messages
  to memorize and the session switcher ask for sessions that are not
  archived. Most sessions of an old install are archived, and
  ``status != 'archived'`` cannot use the index on ``status``, so both read
  every session. The index holds only the sessions that are not archived and
  changes only when a session is created, archived or deleted.

* ``idx_mcp_tool_usage_stats``: the usage statistics of the MCP servers count
  every recorded call. The index on ``(server_name, created_at)`` gave the
  order but not ``success`` and ``duration_ms``, so each call was fetched from
  the table one by one. This index holds the columns the statistics read.

On a large database the three builds read their tables once, at the first
start after the upgrade.
"""

import aiosqlite


async def up(db: aiosqlite.Connection) -> None:
    await db.execute(
        "CREATE INDEX IF NOT EXISTS idx_notifications_created "
        "ON notifications(created_at DESC)"
    )
    await db.execute(
        "CREATE INDEX IF NOT EXISTS idx_sessions_not_archived "
        "ON sessions(id) WHERE status != 'archived'"
    )
    await db.execute(
        "CREATE INDEX IF NOT EXISTS idx_mcp_tool_usage_stats "
        "ON mcp_tool_usage(server_name, tool_name, success, duration_ms, created_at)"
    )

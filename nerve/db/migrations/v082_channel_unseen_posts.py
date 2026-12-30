"""V82: the posts that other sessions made in a thread of a chat channel.

A thread of a chat channel has one session: the replies of people in the
thread go to it. Another session of the agent, such as a cron run, can post
in the same thread with ``send_channel_message``. The thread's session does
not see that post, so it can misread a person's answer to it.

Each row counts such posts for one thread, by the session key of the thread
(``channel_key``). The next turn of that thread is told the count, so that
the agent reads the thread, and the row is deleted then. ``updated_at`` is
indexed for the retention sweep (``cleanup_old_unseen_posts``), which removes
the row of a thread that got no further message.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS channel_unseen_posts (
    channel_key TEXT PRIMARY KEY,  -- session key of the thread, "<channel>:<target>"
    posts INTEGER NOT NULL,        -- the posts of other sessions since the thread's last turn
    updated_at TEXT NOT NULL
);

-- The retention sweep.
CREATE INDEX IF NOT EXISTS idx_channel_unseen_posts_updated
    ON channel_unseen_posts(updated_at);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v082: channel_unseen_posts created")

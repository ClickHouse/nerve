"""V82: posts that one session made in the thread of a chat channel.

A thread of a chat channel has one session: the replies of people in the
thread go to it. Another session of the agent, such as a cron run, can post
in the same thread with ``send_channel_message``. The thread's session does
not see that post, so it can misread a person's answer to it.

Each row is one such post, kept under the session key of its thread
(``channel_key``). The next message of that thread starts with the posts,
for whichever session takes it, and their rows are deleted then. ``text``
is the start of the post, and ``text_length`` is the length of the whole
post. ``partial`` marks a post whose send failed after its first parts.
``created_at`` is indexed for the retention sweep
(``cleanup_old_unseen_posts``), which removes the rows of a thread that got
no further message.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS channel_unseen_posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_key TEXT NOT NULL,        -- session key of the thread, "<channel>:<target>"
    poster_session_id TEXT NOT NULL,  -- the session that posted, or '' when it is not known
    message_id TEXT NOT NULL,         -- provider id of the post, or '' when the channel gave none
    text TEXT NOT NULL,
    text_length INTEGER NOT NULL,
    partial INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_channel_unseen_posts_key
    ON channel_unseen_posts(channel_key);

-- The retention sweep.
CREATE INDEX IF NOT EXISTS idx_channel_unseen_posts_created
    ON channel_unseen_posts(created_at);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v082: channel_unseen_posts created")

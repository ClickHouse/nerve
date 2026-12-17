"""V82: posts that one session made in the conversation of another session.

A thread of a chat channel has one session: the replies of people in the
thread go to it. Another session of the agent, such as a cron run, can post
in the same thread with ``send_channel_message``. The thread's session does
not see that post, so it can misread a person's answer to it.

Each row is one such post, kept for the session that held the conversation
when the post was made (``holder_session_id``). The next turn of that session
in that conversation starts with the posts, and their rows are deleted then.
``text`` is the start of the post, and ``text_length`` is the length of the
whole post. ``created_at`` is indexed for the retention sweep
(``cleanup_old_unseen_posts``), which removes the rows of a session that got
no further turn.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS channel_unseen_posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_key TEXT NOT NULL,        -- session key of the conversation, "<channel>:<target>"
    holder_session_id TEXT NOT NULL,  -- the session of that key when the post was made
    poster_session_id TEXT NOT NULL,  -- the session that posted, or '' when it is not known
    message_id TEXT NOT NULL,         -- provider id of the post, or '' when the channel gave none
    text TEXT NOT NULL,
    text_length INTEGER NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_channel_unseen_posts_holder
    ON channel_unseen_posts(holder_session_id, channel_key);

-- The retention sweep.
CREATE INDEX IF NOT EXISTS idx_channel_unseen_posts_created
    ON channel_unseen_posts(created_at);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v082: channel_unseen_posts created")

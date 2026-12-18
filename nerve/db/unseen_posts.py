"""Unseen posts: how many messages other sessions posted in a thread.

A thread of a chat channel has one session, and the replies of people there
go to it. When another session posts in that thread (``send_channel_message``
from a cron run, for example), the thread's session does not see the post.
The router counts such posts here, by the session key of the thread
(``ChannelRouter._count_unseen_posts``), and the channel tells the count to
the session that takes the thread's next message, so that the agent reads
the thread (``ChannelRouter.take_unseen_posts``).

A row is deleted when a message of its thread takes the count, and by the
retention sweep when none does.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

#: A count that no message took for this long is swept by the maintenance
#: tick: its thread got no further message.
UNSEEN_POST_RETENTION_DAYS = 30


class UnseenPostStore:
    """Mixin for the ``channel_unseen_posts`` table."""

    async def count_unseen_posts(self, channel_key: str, posts: int = 1) -> None:
        """Add *posts* to the count of the thread with the session key *channel_key*."""
        await self._write(
            "INSERT INTO channel_unseen_posts (channel_key, posts, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(channel_key) DO UPDATE SET "
            "posts = posts + excluded.posts, updated_at = excluded.updated_at",
            (channel_key, posts, datetime.now(timezone.utc).isoformat()),
        )

    async def take_unseen_posts(self, channel_key: str) -> int:
        """The count of one thread, which starts again at zero.

        Two callers at the same time do not both get the count: the read
        that decides and the delete are one transaction. A thread without a
        count costs one read and no write.
        """
        query = "SELECT posts FROM channel_unseen_posts WHERE channel_key = ?"
        async with self.db.execute(query, (channel_key,)) as cursor:
            if await cursor.fetchone() is None:
                return 0
        async with self._atomic():
            async with self.db.execute(query, (channel_key,)) as cursor:
                row = await cursor.fetchone()
            if row is None:
                return 0
            await self.db.execute("DELETE FROM channel_unseen_posts WHERE channel_key = ?", (channel_key,))
            return row[0]

    async def cleanup_old_unseen_posts(
        self, max_age_days: int = UNSEEN_POST_RETENTION_DAYS,
    ) -> int:
        """Delete the counts that no message took for ``max_age_days``. Returns count deleted."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=max_age_days)
        result = await self._write(
            "DELETE FROM channel_unseen_posts WHERE updated_at < ?",
            (cutoff.isoformat(),),
        )
        return result.rowcount or 0

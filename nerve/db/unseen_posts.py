"""Unseen posts: what a session posted in a thread that it does not hold.

A thread of a chat channel has one session, and the replies of people there
go to it. When another session posts in that thread (``send_channel_message``
from a cron run, for example), the thread's session does not see the post.
The router records the post here, under the session key of the thread, and
puts it before the next message of the thread, for whichever session takes
that message (see ``ChannelRouter._record_unseen_post`` and
``ChannelRouter._unseen_posts_note``).

A row holds the start of the post, at most :data:`UNSEEN_POST_TEXT_MAX`
characters, and the length of the whole post. Rows are deleted when a
message of their thread takes them, and by the retention sweep when none
does.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

#: The characters of a post that a row keeps and that a turn shows.
UNSEEN_POST_TEXT_MAX = 2000

#: Rows older than this are swept by the maintenance tick: their thread got
#: no further message.
UNSEEN_POST_RETENTION_DAYS = 30


class UnseenPostStore:
    """Mixin for the ``channel_unseen_posts`` table."""

    async def record_unseen_post(
        self,
        channel_key: str,
        poster_session_id: str,
        message_id: str,
        text: str,
        *,
        partial: bool = False,
    ) -> None:
        """Keep one post under the session key of its thread.

        *partial* says that the send failed after its first parts: only the
        start of *text* reached the thread.
        """
        await self._write(
            "INSERT INTO channel_unseen_posts "
            "(channel_key, poster_session_id, message_id, text, text_length, partial, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                channel_key, poster_session_id, message_id,
                text[:UNSEEN_POST_TEXT_MAX], len(text), int(partial),
                datetime.now(timezone.utc).isoformat(),
            ),
        )

    async def take_unseen_posts(self, channel_key: str) -> list[dict[str, Any]]:
        """The posts kept for one thread, oldest first, and delete them.

        A post that is recorded while this runs stays for the next call.
        """
        async with self.db.execute(
            "SELECT id, poster_session_id, message_id, text, text_length, partial, created_at "
            "FROM channel_unseen_posts WHERE channel_key = ? ORDER BY id",
            (channel_key,),
        ) as cursor:
            rows = await cursor.fetchall()
        if not rows:
            return []
        await self._write(
            "DELETE FROM channel_unseen_posts WHERE channel_key = ? AND id <= ?",
            (channel_key, rows[-1][0]),
        )
        return [
            {
                "poster_session_id": row[1],
                "message_id": row[2],
                "text": row[3],
                "text_length": row[4],
                "partial": bool(row[5]),
                "created_at": row[6],
            }
            for row in rows
        ]

    async def cleanup_old_unseen_posts(
        self, max_age_days: int = UNSEEN_POST_RETENTION_DAYS,
    ) -> int:
        """Delete posts recorded more than ``max_age_days`` ago. Returns count deleted."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=max_age_days)
        result = await self._write(
            "DELETE FROM channel_unseen_posts WHERE created_at < ?",
            (cutoff.isoformat(),),
        )
        return result.rowcount or 0

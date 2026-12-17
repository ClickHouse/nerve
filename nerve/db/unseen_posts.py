"""Unseen posts: what a session posted in the conversation of another session.

A conversation of a chat channel that has a thread target has one session,
and the replies of people there go to it. When another session posts in that
conversation (``send_channel_message`` from a cron run, for example), the
conversation's session does not see the post. The router records the post
here, for the session that holds the conversation, and puts it before the
next message that this session gets from the conversation (see
``ChannelRouter._record_unseen_post`` and ``ChannelRouter._unseen_posts_note``).

A row holds the start of the post, at most :data:`UNSEEN_POST_TEXT_MAX`
characters, and the length of the whole post. Rows are deleted when their
session gets them, and by the retention sweep when it never does.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

#: The characters of a post that a row keeps and that a turn shows.
UNSEEN_POST_TEXT_MAX = 2000

#: Rows older than this are swept by the maintenance tick: their session got
#: no further message from the conversation.
UNSEEN_POST_RETENTION_DAYS = 30


class UnseenPostStore:
    """Mixin for the ``channel_unseen_posts`` table."""

    async def record_unseen_post(
        self,
        channel_key: str,
        holder_session_id: str,
        poster_session_id: str,
        message_id: str,
        text: str,
    ) -> None:
        """Keep one post for the session that holds its conversation."""
        await self._write(
            "INSERT INTO channel_unseen_posts "
            "(channel_key, holder_session_id, poster_session_id, message_id, text, "
            "text_length, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                channel_key, holder_session_id, poster_session_id, message_id,
                text[:UNSEEN_POST_TEXT_MAX], len(text),
                datetime.now(timezone.utc).isoformat(),
            ),
        )

    async def take_unseen_posts(
        self, channel_key: str, holder_session_id: str,
    ) -> list[dict[str, Any]]:
        """The posts kept for a session in one conversation, oldest first, and delete them.

        A post that is recorded while this runs stays for the next call.
        """
        async with self.db.execute(
            "SELECT id, poster_session_id, message_id, text, text_length, created_at "
            "FROM channel_unseen_posts "
            "WHERE holder_session_id = ? AND channel_key = ? ORDER BY id",
            (holder_session_id, channel_key),
        ) as cursor:
            rows = await cursor.fetchall()
        if not rows:
            return []
        await self._write(
            "DELETE FROM channel_unseen_posts "
            "WHERE holder_session_id = ? AND channel_key = ? AND id <= ?",
            (holder_session_id, channel_key, rows[-1][0]),
        )
        return [
            {
                "poster_session_id": row[1],
                "message_id": row[2],
                "text": row[3],
                "text_length": row[4],
                "created_at": row[5],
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

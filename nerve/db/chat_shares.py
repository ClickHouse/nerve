"""The shares of chats (``chat_shares``, migration v078), and the reads of
the messages that a share exports (``nerve/artifacts/chat_share.py``).

The reads of the messages never select the ``thinking`` column.
"""

from __future__ import annotations

from datetime import datetime, timezone

# The columns of a message that the export reads.
_SHARE_COLUMNS = "id, role, content, blocks, created_at, actor_id"


def _share(row) -> dict:
    return {
        "message_id": row["message_id"],
        "artifact_id": row["artifact_id"],
        "version": row["version"],
        "viewer_url": row["viewer_url"],
        "title": row["title"],
        "shared_by": row["shared_by"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


class ChatShareStore:
    """Mixin for the records of chat shares."""

    async def list_chat_shares(self, session_id: str) -> list[dict]:
        """The shares of a session: the share of the whole chat first, then
        the shares of answers by message id."""
        async with self.db.execute(
            "SELECT * FROM chat_shares WHERE session_id = ? ORDER BY COALESCE(message_id, 0)",
            (session_id,),
        ) as cursor:
            return [_share(row) async for row in cursor]

    async def get_chat_share(self, session_id: str, message_id: int | None) -> dict | None:
        """The share of the whole chat (``message_id`` None) or of one answer."""
        async with self.db.execute(
            "SELECT * FROM chat_shares WHERE session_id = ? AND COALESCE(message_id, 0) = ?",
            (session_id, message_id or 0),
        ) as cursor:
            row = await cursor.fetchone()
        return _share(row) if row else None

    async def save_chat_share(
        self,
        session_id: str,
        message_id: int | None,
        *,
        artifact_id: str,
        version: int,
        viewer_url: str,
        title: str,
        shared_by: str | None,
    ) -> bool:
        """Keep the last version of the share of a chat or of one answer.
        A share of the artifact that the record has already keeps its
        ``created_at``; a share of another artifact takes the place of the
        record. False when the session does not exist: then nothing is kept."""
        now = datetime.now(timezone.utc).isoformat()
        async with self._atomic():
            async with self.db.execute("SELECT 1 FROM sessions WHERE id = ?", (session_id,)) as cursor:
                if await cursor.fetchone() is None:
                    return False
            async with self.db.execute(
                "SELECT artifact_id FROM chat_shares WHERE session_id = ? AND COALESCE(message_id, 0) = ?",
                (session_id, message_id or 0),
            ) as cursor:
                row = await cursor.fetchone()
            if row is not None and row["artifact_id"] == artifact_id:
                await self.db.execute(
                    """UPDATE chat_shares
                       SET version = ?, viewer_url = ?, title = ?, shared_by = ?, updated_at = ?
                       WHERE session_id = ? AND COALESCE(message_id, 0) = ?""",
                    (version, viewer_url, title, shared_by, now, session_id, message_id or 0),
                )
                return True
            await self.db.execute(
                "DELETE FROM chat_shares WHERE session_id = ? AND COALESCE(message_id, 0) = ?",
                (session_id, message_id or 0),
            )
            await self.db.execute(
                """INSERT INTO chat_shares
                     (session_id, message_id, artifact_id, version, viewer_url, title,
                      shared_by, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (session_id, message_id, artifact_id, version, viewer_url, title, shared_by, now, now),
            )
        return True

    async def share_message_ids(self, session_id: str) -> list[int]:
        """The ids of all messages of a session, in the order of the chat
        (``created_at``, then ``id``, as :meth:`get_messages`)."""
        async with self.db.execute(
            "SELECT id FROM messages WHERE session_id = ? ORDER BY created_at ASC, id ASC",
            (session_id,),
        ) as cursor:
            return [row[0] async for row in cursor]

    async def share_answer_ids(self, session_id: str, message_id: int) -> list[int] | None:
        """The ids of one answer: the nearest user message before the
        assistant message ``message_id`` (when there is one), then that
        message. None when ``message_id`` is not an assistant message of the
        session."""
        async with self.db.execute(
            "SELECT id, role, created_at FROM messages WHERE id = ? AND session_id = ?",
            (message_id, session_id),
        ) as cursor:
            answer = await cursor.fetchone()
        if answer is None or answer["role"] != "assistant":
            return None
        async with self.db.execute(
            """SELECT id FROM messages
               WHERE session_id = ? AND role = 'user' AND (created_at, id) < (?, ?)
               ORDER BY created_at DESC, id DESC LIMIT 1""",
            (session_id, answer["created_at"], answer["id"]),
        ) as cursor:
            question = await cursor.fetchone()
        return [question["id"], answer["id"]] if question else [answer["id"]]

    async def share_message_rows(self, session_id: str, ids: list[int]) -> list[dict]:
        """The rows of the messages ``ids`` of a session, in the order of
        ``ids``: ``id``, ``role``, ``content``, ``blocks`` (the stored JSON
        text), ``created_at`` and ``actor_id``. No ``thinking``."""
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        async with self.db.execute(
            f"SELECT {_SHARE_COLUMNS} FROM messages WHERE session_id = ? AND id IN ({placeholders})",
            (session_id, *ids),
        ) as cursor:
            by_id = {row["id"]: dict(row) async for row in cursor}
        return [by_id[i] for i in ids if i in by_id]

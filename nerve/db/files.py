"""Uploaded file data access methods."""

from __future__ import annotations

import json
from datetime import datetime, timezone


class FileStore:
    """Mixin providing uploaded file CRUD operations."""

    async def save_uploaded_file(
        self,
        file_id: str,
        session_id: str,
        filename: str,
        media_type: str,
        file_type: str,
        file_size: int,
        disk_path: str,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            """INSERT INTO uploaded_files (id, session_id, filename, media_type, file_type, file_size, disk_path, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (file_id, session_id, filename, media_type, file_type, file_size, disk_path, now),
        )

    async def get_uploaded_file(self, file_id: str) -> dict | None:
        async with self.db.execute(
            "SELECT * FROM uploaded_files WHERE id = ?", (file_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def get_uploaded_files_by_ids(self, file_ids: list[str]) -> list[dict]:
        """The records of *file_ids* in the order of *file_ids*, each once.

        An id with no record is left out. SQLite gives the rows of an
        ``IN`` query in the order of the primary key index, so the order
        is set here.
        """
        if not file_ids:
            return []
        placeholders = ",".join("?" for _ in file_ids)
        async with self.db.execute(
            f"SELECT * FROM uploaded_files WHERE id IN ({placeholders})",
            file_ids,
        ) as cursor:
            by_id = {row["id"]: dict(row) async for row in cursor}
        return [by_id[fid] for fid in dict.fromkeys(file_ids) if fid in by_id]

    async def uploaded_files_bytes(self, file_type: str) -> int:
        """The bytes of all uploaded files of *file_type* together."""
        async with self.db.execute(
            "SELECT COALESCE(SUM(file_size), 0) FROM uploaded_files WHERE file_type = ?",
            (file_type,),
        ) as cursor:
            row = await cursor.fetchone()
            return int(row[0])

    async def oldest_uploaded_files(self, file_type: str, limit: int) -> list[dict]:
        """At most *limit* records of *file_type*, the oldest first."""
        async with self.db.execute(
            "SELECT id, disk_path, file_size FROM uploaded_files WHERE file_type = ? "
            "ORDER BY created_at, id LIMIT ?",
            (file_type, limit),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def delete_uploaded_file(self, file_id: str) -> None:
        await self._write("DELETE FROM uploaded_files WHERE id = ?", (file_id,))

    async def delete_uploaded_files(self, session_id: str) -> list[str]:
        """Delete all uploaded file records for a session. Returns disk paths for cleanup."""
        async with self.db.execute(
            "SELECT disk_path FROM uploaded_files WHERE session_id = ?",
            (session_id,),
        ) as cursor:
            paths = [row[0] async for row in cursor]
        await self._write(
            "DELETE FROM uploaded_files WHERE session_id = ?",
            (session_id,),
        )
        return paths

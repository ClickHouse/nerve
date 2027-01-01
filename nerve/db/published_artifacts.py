"""The artifacts that the agent published from a workspace path
(``published_artifacts``, migration v089)."""

from __future__ import annotations

from datetime import datetime, timezone

from nerve.artifacts.bundle import ENTRY_FILE


def _bundle_of(path: str) -> str:
    """A folder and its ``index.html`` are two paths of one bundle."""
    return path.removesuffix(f"/{ENTRY_FILE}")


class PublishedArtifactStore:
    """Mixin for the list of the published artifacts."""

    async def save_published_artifact(
        self, artifact_id: str, *, path: str, title: str, version: int, viewer_url: str,
        expires_at: str, session_id: str | None,
    ) -> None:
        """Keep a complete version. Two publishes of one artifact can end in
        any order: the higher version stays."""
        await self._write(
            """INSERT INTO published_artifacts
                   (artifact_id, path, title, version, viewer_url, expires_at, published_at, session_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(artifact_id) DO UPDATE SET
                   path = excluded.path,
                   title = excluded.title,
                   version = excluded.version,
                   viewer_url = excluded.viewer_url,
                   expires_at = excluded.expires_at,
                   published_at = excluded.published_at,
                   session_id = excluded.session_id
               WHERE excluded.version > published_artifacts.version""",
            (
                artifact_id, path, title, version, viewer_url, expires_at,
                datetime.now(timezone.utc).isoformat(), session_id,
            ),
        )

    async def delete_published_artifact(self, artifact_id: str) -> None:
        await self._write("DELETE FROM published_artifacts WHERE artifact_id = ?", (artifact_id,))

    async def list_published_artifacts(self, path: str | None = None) -> list[dict]:
        """The artifacts, or those of the bundle of ``path``, the last publish
        first. An artifact past its end date is left out: the platform does not
        know it any more, so a new version of it is not possible."""
        async with self.db.execute(
            "SELECT * FROM published_artifacts ORDER BY published_at DESC",
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        now = datetime.now(timezone.utc)
        return [
            row for row in rows
            if datetime.fromisoformat(row["expires_at"]) > now
            and (path is None or _bundle_of(row["path"]) == _bundle_of(path))
        ]

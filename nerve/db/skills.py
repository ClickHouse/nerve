"""Skill data access methods."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class LibraryUsageBatch:
    """The ``skill_get`` calls of library versions that one report counts:
    the ``skill_usage`` rows after the cursor, up to ``end``.

    ``usage`` holds ``{"id", "digest", "version", "calls"}`` for each version, sorted by
    id and digest. ``id`` names the batch; it is empty when ``usage`` is.
    """

    id: str
    end: int
    usage: list[dict]


class SkillStore:
    """Mixin providing skill registry and usage tracking operations."""

    async def upsert_skill(
        self,
        skill_id: str,
        name: str,
        description: str,
        version: str = "1.0.0",
        user_invocable: bool = True,
        model_invocable: bool = True,
        allowed_tools: list[str] | None = None,
        metadata: dict | None = None,
        required: bool = False,
    ) -> None:
        """Insert or update a skill in the registry.

        ``enabled`` is a copy of the skill's preference: on when there is
        none (``skill_preferences``, migration v074). A ``required`` skill is
        on, and its preference stays as it is.
        """
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            """INSERT INTO skills (id, name, description, version, enabled,
               user_invocable, model_invocable, allowed_tools, metadata, created_at, updated_at)
               VALUES (?, ?, ?, ?,
                       CASE WHEN ? THEN 1 ELSE COALESCE(
                         (SELECT enabled FROM skill_preferences WHERE skill_id = ?), 1) END,
                       ?, ?, ?, ?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
                 name=excluded.name, description=excluded.description,
                 version=excluded.version, enabled=excluded.enabled,
                 user_invocable=excluded.user_invocable,
                 model_invocable=excluded.model_invocable,
                 allowed_tools=excluded.allowed_tools, metadata=excluded.metadata,
                 updated_at=excluded.updated_at""",
            (skill_id, name, description, version, bool(required), skill_id,
             user_invocable, model_invocable,
             json.dumps(allowed_tools) if allowed_tools else None,
             json.dumps(metadata or {}), now, now),
        )

    async def get_skill_row(self, skill_id: str) -> dict | None:
        """Get a single skill record."""
        async with self.db.execute(
            "SELECT * FROM skills WHERE id = ?", (skill_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def list_skills(self) -> list[dict]:
        """List all skills."""
        async with self.db.execute(
            "SELECT * FROM skills ORDER BY name"
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def delete_skill_row(self, skill_id: str) -> None:
        """Remove a skill's index row. Its preference and its usage records stay."""
        await self._write("DELETE FROM skills WHERE id = ?", (skill_id,))

    async def delete_skill_records(self, skill_id: str) -> None:
        """Remove a skill's index row, its preference and its usage records."""
        async with self._atomic():
            await self.db.execute("DELETE FROM skill_usage WHERE skill_id = ?", (skill_id,))
            await self.db.execute(
                "DELETE FROM skill_preferences WHERE skill_id = ?", (skill_id,),
            )
            await self.db.execute("DELETE FROM skills WHERE id = ?", (skill_id,))

    async def update_skill_enabled(self, skill_id: str, enabled: bool) -> None:
        """Turn a skill on or off: its preference and its index row."""
        now = datetime.now(timezone.utc).isoformat()
        async with self._atomic():
            await self.db.execute(
                """INSERT INTO skill_preferences (skill_id, enabled, updated_at)
                   VALUES (?, ?, ?)
                   ON CONFLICT(skill_id) DO UPDATE SET
                     enabled=excluded.enabled, updated_at=excluded.updated_at""",
                (skill_id, enabled, now),
            )
            await self.db.execute(
                "UPDATE skills SET enabled = ?, updated_at = ? WHERE id = ?",
                (enabled, now, skill_id),
            )

    async def delete_skill_preference(self, skill_id: str) -> None:
        """Remove a skill's preference, so that the skill is on."""
        await self._write(
            "DELETE FROM skill_preferences WHERE skill_id = ?", (skill_id,),
        )

    async def get_skill_preferences(self) -> dict[str, bool]:
        """The on or off choice of each skill that has one."""
        async with self.db.execute(
            "SELECT skill_id, enabled FROM skill_preferences"
        ) as cursor:
            return {row["skill_id"]: bool(row["enabled"]) async for row in cursor}

    async def skill_enabled(self, skill_id: str) -> bool:
        """Whether a skill is on now. A skill with no preference is on."""
        async with self.db.execute(
            "SELECT enabled FROM skill_preferences WHERE skill_id = ?", (skill_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return True if row is None else bool(row["enabled"])

    async def record_skill_usage(
        self,
        skill_id: str,
        session_id: str | None = None,
        invoked_by: str = "model",
        duration_ms: int | None = None,
        success: bool = True,
        error: str | None = None,
        source: str | None = None,
        version: str | None = None,
        digest: str | None = None,
        action: str = "get",
    ) -> None:
        """Log a skill invocation (``action="get"``), a create or an update.

        ``source``, ``version`` and ``digest`` name what the call used;
        ``digest`` is ``None`` when the source gives none (migration v075).
        """
        await self._write(
            """INSERT INTO skill_usage (skill_id, session_id, invoked_by, duration_ms,
                                        success, error, source, version, digest, action)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (skill_id, session_id, invoked_by, duration_ms, success, error,
             source, version, digest, action),
        )

    async def library_usage_batch(
        self,
        new_id: str,
        *,
        source: str,
        max_versions: int,
        max_rows: int,
        keep: Callable[[str, str, str | None], bool],
    ) -> LibraryUsageBatch | None:
        """The usage batch of the library report (migration v076).

        It returns the batch that is in the table, without a change. When
        there is none, it makes one from the ``skill_get`` rows of
        ``source`` after the cursor, stores it with the id ``new_id``, and
        returns it. ``None`` when there is no such row.

        A new batch counts at most ``max_rows`` rows, so a count is at most
        ``max_rows``, and at most ``max_versions`` (id, digest, version) tuples: it
        ends before the first row of the next pair. The rows after the
        batch wait for the next batch. A pair that ``keep`` refuses is not
        in ``usage``; its rows count as sent.
        """
        filters = "action = 'get' AND source = ? AND digest IS NOT NULL"
        async with self._atomic():
            async with self.db.execute(
                "SELECT usage_cursor, batch_id, batch_end, batch_usage "
                "FROM library_report_state WHERE id = 1",
            ) as cursor:
                state = await cursor.fetchone()
            if state is not None and state["batch_end"] is not None:
                return LibraryUsageBatch(
                    state["batch_id"], state["batch_end"], json.loads(state["batch_usage"]),
                )
            start = state["usage_cursor"] if state is not None else 0
            rows = (
                f"SELECT id, skill_id, digest, version FROM skill_usage "
                f"WHERE id > ? AND {filters} ORDER BY id LIMIT ?"
            )
            async with self.db.execute(
                f"SELECT MAX(id) FROM ({rows})", (start, source, max_rows),
            ) as cursor:
                end = (await cursor.fetchone())[0]
            if end is None:
                return None
            # The first row of the pair after the last pair of the batch.
            async with self.db.execute(
                f"SELECT MIN(id) AS first FROM ({rows}) GROUP BY skill_id, digest, version "
                f"ORDER BY first LIMIT 1 OFFSET ?",
                (start, source, max_rows, max_versions),
            ) as cursor:
                after = await cursor.fetchone()
            if after is not None:
                end = after["first"] - 1
            async with self.db.execute(
                f"SELECT skill_id, digest, version, COUNT(*) AS calls FROM skill_usage "
                f"WHERE id > ? AND id <= ? AND {filters} "
                f"GROUP BY skill_id, digest, version ORDER BY skill_id, digest, version",
                (start, end, source),
            ) as cursor:
                usage = [
                    {"id": row["skill_id"], "digest": row["digest"], "version": row["version"], "calls": row["calls"]}
                    async for row in cursor
                    if keep(row["skill_id"], row["digest"], row["version"])
                ]
            batch = LibraryUsageBatch(new_id if usage else "", end, usage)
            await self.db.execute(
                """INSERT INTO library_report_state
                     (id, usage_cursor, batch_id, batch_end, batch_usage, updated_at)
                   VALUES (1, ?, ?, ?, ?, ?)
                   ON CONFLICT(id) DO UPDATE SET
                     batch_id=excluded.batch_id, batch_end=excluded.batch_end,
                     batch_usage=excluded.batch_usage, updated_at=excluded.updated_at""",
                (start, batch.id, batch.end, json.dumps(batch.usage),
                 datetime.now(timezone.utc).isoformat()),
            )
        return batch

    async def library_usage_sent(self, end: int) -> None:
        """The batch that ends at ``end`` is done (a report with it got a
        2xx answer, or the reporter dropped it after 400 answers): move the
        cursor to ``end`` and remove the batch."""
        await self._write(
            """UPDATE library_report_state
               SET usage_cursor = batch_end, batch_id = NULL, batch_end = NULL,
                   batch_usage = NULL, updated_at = ?
               WHERE id = 1 AND batch_end = ?""",
            (datetime.now(timezone.utc).isoformat(), end),
        )

    async def get_skill_usage(self, skill_id: str, limit: int = 50) -> list[dict]:
        """Get usage history for a skill."""
        async with self.db.execute(
            "SELECT * FROM skill_usage WHERE skill_id = ? ORDER BY created_at DESC LIMIT ?",
            (skill_id, limit),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_skill_stats(self, skill_id: str | None = None) -> list[dict]:
        """Get aggregate usage stats per skill. Only ``skill_get`` calls
        (``action = 'get'``) count."""
        where = "WHERE action = 'get'" + (" AND skill_id = ?" if skill_id else "")
        params: list = [skill_id] if skill_id else []
        query = f"""
            SELECT
                skill_id,
                COUNT(*) as total_invocations,
                SUM(CASE WHEN success THEN 1 ELSE 0 END) as success_count,
                ROUND(AVG(duration_ms), 0) as avg_duration_ms,
                MAX(created_at) as last_used
            FROM skill_usage
            {where}
            GROUP BY skill_id
        """
        async with self.db.execute(query, tuple(params)) as cursor:
            return [dict(row) async for row in cursor]

    async def get_all_skills_with_stats(self) -> list[dict]:
        """List all skills with aggregated usage stats. Only ``skill_get``
        calls (``action = 'get'``) count."""
        async with self.db.execute("""
            SELECT s.*,
                   COALESCE(u.total_invocations, 0) as total_invocations,
                   COALESCE(u.success_count, 0) as success_count,
                   u.avg_duration_ms,
                   u.last_used
            FROM skills s
            LEFT JOIN (
                SELECT skill_id,
                       COUNT(*) as total_invocations,
                       SUM(CASE WHEN success THEN 1 ELSE 0 END) as success_count,
                       ROUND(AVG(duration_ms), 0) as avg_duration_ms,
                       MAX(created_at) as last_used
                FROM skill_usage
                WHERE action = 'get'
                GROUP BY skill_id
            ) u ON s.id = u.skill_id
            ORDER BY s.name
        """) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("allowed_tools"):
                try:
                    row["allowed_tools"] = json.loads(row["allowed_tools"])
                except (json.JSONDecodeError, TypeError):
                    pass
            if row.get("metadata"):
                try:
                    row["metadata"] = json.loads(row["metadata"])
                except (json.JSONDecodeError, TypeError):
                    pass
        return rows

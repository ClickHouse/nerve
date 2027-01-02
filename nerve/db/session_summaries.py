"""The written summaries of chats (``session_summaries``, migration v090),
and the read of the messages that a summary does not cover yet."""

from __future__ import annotations

import json
from datetime import datetime, timezone


def _open_waits(summary: dict) -> int:
    return sum(1 for wait in summary["waits"] if not wait.get("settled"))


def _row(row) -> dict:
    data = dict(row)
    data["summary"] = json.loads(data["summary"]) if data["summary"] else None
    data["links"] = json.loads(data["links"]) if data["links"] else []
    data["partial"] = bool(data["partial"])
    return data


class SessionSummaryStore:
    """Mixin for the written summaries of chats."""

    async def get_session_summary(self, session_id: str) -> dict | None:
        """The row of a session, with ``summary`` (``None`` before the first
        one) and ``links`` parsed."""
        async with self.db.execute(
            "SELECT * FROM session_summaries WHERE session_id = ?", (session_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return _row(row) if row else None

    async def session_summary_heads(self, session_ids: list[str]) -> dict[str, dict]:
        """``session_id -> {"work", "waits"}`` (``waits``: the number of open
        points) of each given session that has a summary."""
        if not session_ids:
            return {}
        placeholders = ", ".join("?" for _ in session_ids)
        async with self.db.execute(
            "SELECT session_id, work, open_waits FROM session_summaries"
            f" WHERE summary IS NOT NULL AND session_id IN ({placeholders})",
            tuple(session_ids),
        ) as cursor:
            return {
                row["session_id"]: {"work": row["work"] or "", "waits": row["open_waits"]}
                async for row in cursor
            }

    async def save_session_summary(
        self,
        session_id: str,
        summary: dict,
        *,
        through: tuple[int, int | None],
        last_id: int,
        links: list[str],
        model: str,
        partial: bool = False,
    ) -> bool:
        """Keep a new summary of the chat up to ``through`` (message ID and
        block index), and forget the last error. While ``partial``, the chat
        counts no open point. ``False`` when the session does not exist: then
        nothing is kept."""
        now = datetime.now(timezone.utc).isoformat()
        result = await self._write(
            """INSERT INTO session_summaries
                 (session_id, summary, partial, through_message_id, through_block,
                  last_id, links, work, open_waits, model, updated_at, error)
               SELECT id, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL FROM sessions WHERE id = ?
               ON CONFLICT(session_id) DO UPDATE SET
                 summary = excluded.summary, partial = excluded.partial,
                 through_message_id = excluded.through_message_id,
                 through_block = excluded.through_block, last_id = excluded.last_id,
                 links = excluded.links, work = excluded.work,
                 open_waits = excluded.open_waits, model = excluded.model,
                 updated_at = excluded.updated_at, error = NULL""",
            (
                json.dumps(summary, ensure_ascii=False), int(partial), *through,
                last_id, json.dumps(links), summary["work"],
                0 if partial else _open_waits(summary), model, now, session_id,
            ),
        )
        return result.rowcount > 0

    async def set_session_summary_error(self, session_id: str, error: str | None) -> None:
        """Keep why the last run failed (``None``: it did not). The summary
        stays as it is."""
        if error is None:
            await self._write(
                "UPDATE session_summaries SET error = NULL WHERE session_id = ? AND error IS NOT NULL",
                (session_id,),
            )
            return
        await self._write(
            """INSERT INTO session_summaries (session_id, error)
               SELECT id, ? FROM sessions WHERE id = ?
               ON CONFLICT(session_id) DO UPDATE SET error = excluded.error""",
            (error, session_id),
        )

    async def settle_summary_waits(
        self, session_id: str, settled: dict[str, dict], *, links: dict[str, list[dict]],
    ) -> dict | None:
        """Mark waiting points of the summary as settled. ``settled``: the
        ID of a point to its ``{"how", "at"}``; ``links``: the ID to the
        links that were looked at. A point that is settled already, that the
        summary does not have, or that has other links now stays as it is.
        Returns ``{"work", "waits"}`` when a point changed, else ``None``."""
        async with self._atomic():
            row = await self.get_session_summary(session_id)
            if row is None or row["summary"] is None:
                return None
            summary = row["summary"]
            changed = False
            for wait in summary["waits"]:
                if wait["id"] in settled and not wait.get("settled") and wait["links"] == links[wait["id"]]:
                    wait["settled"] = settled[wait["id"]]
                    changed = True
            if not changed:
                return None
            waits = 0 if row["partial"] else _open_waits(summary)
            await self.db.execute(
                "UPDATE session_summaries SET summary = ?, open_waits = ? WHERE session_id = ?",
                (json.dumps(summary, ensure_ascii=False), waits, session_id),
            )
        return {"work": summary["work"], "waits": waits}

    async def messages_to_summarize(self, session_id: str, through_message_id: int | None) -> list[dict]:
        """The messages of a session from the message ``through_message_id``
        on (all without one), in the order of the chat. ``blocks`` is the
        stored JSON text, and ``actor_kind`` the kind of the author."""
        where, params = "m.session_id = ?", [session_id]
        if through_message_id is not None:
            where += (
                " AND (m.created_at, m.id) >="
                " (SELECT created_at, id FROM messages WHERE id = ? AND session_id = ?)"
            )
            params += [through_message_id, session_id]
        async with self._read(
            "SELECT m.id, m.role, m.content, m.blocks, m.created_at, m.actor_id, r.kind AS actor_kind"
            " FROM messages m LEFT JOIN actor_refs r ON r.id = m.actor_id"
            f" WHERE {where} ORDER BY m.created_at ASC, m.id ASC",
            params,
        ) as cursor:
            return [dict(row) async for row in cursor]

"""Source messages, sync cursors, consumer cursors, and source run log data access."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta, timezone

logger = logging.getLogger(__name__)


class SourceStore:
    """Mixin providing source inbox, sync cursors, consumer cursors, and run log operations."""

    # --- Sync cursor operations ---

    async def get_sync_cursor(self, source: str) -> str | None:
        async with self.db.execute(
            "SELECT cursor FROM sync_cursors WHERE source = ?", (source,)
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else None

    async def set_sync_cursor(self, source: str, cursor_value: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            "INSERT OR REPLACE INTO sync_cursors (source, cursor, updated_at) VALUES (?, ?, ?)",
            (source, cursor_value, now),
        )

    # --- Sources that fail now ---

    async def save_source_failures(
        self, source: str, *, failures: int, failing_since: datetime,
        last_failure_at: datetime, notified: bool,
    ) -> None:
        """Store that the latest run of *source* failed, the last of *failures* in a row."""
        await self._write(
            "INSERT OR REPLACE INTO source_failures "
            "(source, failures, failing_since, last_failure_at, notified) VALUES (?, ?, ?, ?, ?)",
            (source, failures, failing_since.isoformat(), last_failure_at.isoformat(), int(notified)),
        )

    async def list_source_failures(self) -> list[dict]:
        """Every source whose latest run failed, with its failures in a row."""
        async with self.db.execute("SELECT * FROM source_failures ORDER BY source") as cursor:
            return [
                {
                    **dict(row),
                    "failing_since": datetime.fromisoformat(row["failing_since"]),
                    "last_failure_at": datetime.fromisoformat(row["last_failure_at"]),
                    "notified": bool(row["notified"]),
                }
                async for row in cursor
            ]

    async def clear_source_failures(self, source: str) -> None:
        """Forget the failures of *source*: it works again, or it is gone."""
        await self._write("DELETE FROM source_failures WHERE source = ?", (source,))

    # --- Source run log operations ---

    async def log_source_run(
        self,
        source: str,
        records_fetched: int = 0,
        records_processed: int = 0,
        error: str | None = None,
        session_id: str | None = None,
    ) -> int:
        """Log a source run with stats."""
        now = datetime.now(timezone.utc).isoformat()
        result = await self._write(
            "INSERT INTO source_run_log (source, ran_at, records_fetched, records_processed, error, session_id) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (source, now, records_fetched, records_processed, error, session_id),
        )
        return result.lastrowid

    async def get_last_source_run(self, source: str) -> dict | None:
        """Get the most recent source run entry."""
        async with self.db.execute(
            "SELECT * FROM source_run_log WHERE source = ? ORDER BY ran_at DESC LIMIT 1",
            (source,),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def get_source_run_stats(self, source: str, limit: int = 10) -> list[dict]:
        """Get recent source runs for diagnostics."""
        async with self._read(
            "SELECT * FROM source_run_log WHERE source = ? ORDER BY ran_at DESC LIMIT ?",
            (source, limit),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_source_stats(self, hours: int = 24) -> dict[str, dict]:
        """Aggregate source_run_log stats per source for the last N hours."""
        async with self._read(
            "SELECT source, COUNT(*) as runs, "
            "SUM(records_fetched) as fetched, SUM(records_processed) as processed, "
            "SUM(CASE WHEN error IS NOT NULL THEN 1 ELSE 0 END) as errors, "
            "MAX(ran_at) as last_run_at "
            "FROM source_run_log WHERE ran_at > datetime('now', ? || ' hours') "
            "GROUP BY source",
            (f"-{hours}",),
        ) as cursor:
            result = {}
            async for row in cursor:
                result[row[0]] = {
                    "runs": row[1],
                    "fetched": row[2] or 0,
                    "processed": row[3] or 0,
                    "errors": row[4] or 0,
                    "last_run_at": row[5],
                }
            return result

    async def get_source_run_log(
        self,
        source: str | None = None,
        limit: int = 50,
    ) -> list[dict]:
        """Get source run history with session_id for linking."""
        if source:
            query = "SELECT * FROM source_run_log WHERE source = ? ORDER BY ran_at DESC LIMIT ?"
            params = (source, limit)
        else:
            query = "SELECT * FROM source_run_log ORDER BY ran_at DESC LIMIT ?"
            params = (limit,)
        async with self._read(query, params) as cursor:
            return [dict(row) async for row in cursor]

    # --- Source messages inbox ---

    async def insert_source_messages(
        self,
        records: list,
        source: str,
        ttl_days: int = 7,
    ) -> list[str]:
        """Bulk insert source records into the inbox. Returns the ids it stored.

        The batch is atomic; if any record cannot be persisted, no records are
        committed and the exception is propagated.

        A record identical to the stored one (same metadata and content) is
        skipped and not returned.

        If a record with the same (source, id) already exists but has different
        metadata or content, the old record is deleted and re-inserted at a
        strictly-higher rowid. This ensures mutable sources (e.g. GitHub
        notifications whose thread gains a new comment, or whose ``reason``
        field changes from "author" to "mention") surface as new messages for
        consumer cursors that already read the old version.
        """
        now = datetime.now(timezone.utc)
        expires = (now + timedelta(days=ttl_days)).isoformat()
        now_iso = now.isoformat()
        stored: list[str] = []
        async with self._atomic():
            for r in records:
                try:
                    new_metadata = json.dumps(r.metadata) if r.metadata else None

                    # Check if this record already exists
                    async with self.db.execute(
                        "SELECT metadata, content FROM source_messages "
                        "WHERE source = ? AND id = ?",
                        (source, r.id),
                    ) as cursor:
                        existing = await cursor.fetchone()

                    forced_rowid: int | None = None
                    if existing:
                        old_metadata, old_content = existing[0], existing[1]
                        if old_metadata == new_metadata and old_content == r.content:
                            # Nothing changed — skip silently
                            continue
                        # Metadata or content changed. Re-surface the update to
                        # consumer cursors (which poll `rowid > cursor_seq`) by
                        # re-inserting at a strictly-higher rowid.
                        #
                        # source_messages has PRIMARY KEY (source, id) and no
                        # AUTOINCREMENT, so a plain re-INSERT lands at the implicit
                        # rowid MAX(rowid)+1. If the row being replaced is itself
                        # the current MAX, deleting it first lowers the max and the
                        # re-insert REUSES the same rowid, leaving it <= a cursor
                        # already parked there, so the update is silently never
                        # re-delivered. Capture MAX(rowid)+1 BEFORE the delete
                        # (while the old row still counts toward the max) and insert
                        # at that explicit rowid so it is always above every prior
                        # rowid and every consumer cursor.
                        async with self.db.execute(
                            "SELECT COALESCE(MAX(rowid), 0) + 1 FROM source_messages"
                        ) as cursor:
                            forced_rowid = (await cursor.fetchone())[0]
                        await self.db.execute(
                            "DELETE FROM source_messages WHERE source = ? AND id = ?",
                            (source, r.id),
                        )
                        logger.info(
                            "Source message %s/%s updated (content/metadata changed): "
                            "re-inserting at rowid %s to re-surface for consumers",
                            source, r.id, forced_rowid,
                        )

                    if forced_rowid is not None:
                        await self.db.execute(
                            "INSERT INTO source_messages "
                            "(rowid, id, source, record_type, summary, content, raw_content, timestamp, metadata, created_at, expires_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            (forced_rowid, r.id, source, r.record_type, r.summary, r.content,
                             getattr(r, 'raw_content', None),
                             r.timestamp, new_metadata,
                             now_iso, expires),
                        )
                    else:
                        await self.db.execute(
                            "INSERT INTO source_messages "
                            "(id, source, record_type, summary, content, raw_content, timestamp, metadata, created_at, expires_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            (r.id, source, r.record_type, r.summary, r.content,
                             getattr(r, 'raw_content', None),
                             r.timestamp, new_metadata,
                             now_iso, expires),
                        )
                    stored.append(r.id)
                except Exception as e:
                    logger.warning(
                        "Failed to persist source message %s/%s: %s",
                        source, r.id, e,
                    )
                    raise
        return stored

    async def update_source_messages_processed(
        self,
        source: str,
        ids: list[str],
        processed_map: dict[str, str],
    ) -> None:
        """Set processed_content on messages after condensation."""
        async with self._atomic():
            for msg_id in ids:
                content = processed_map.get(msg_id)
                if content is not None:
                    await self.db.execute(
                        "UPDATE source_messages SET processed_content = ? WHERE source = ? AND id = ?",
                        (content, source, msg_id),
                    )

    async def update_source_messages_session(
        self,
        source: str,
        ids: list[str],
        session_id: str,
    ) -> None:
        """Link messages to the cron session that processed them."""
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        await self._write(
            f"UPDATE source_messages SET run_session_id = ? WHERE source = ? AND id IN ({placeholders})",
            (session_id, source, *ids),
        )

    # Normalize ISO 8601 timestamps for consistent sorting across sources.
    # Different sources use different suffixes: "+00:00", "Z", or none.
    # This expression strips the tz suffix so pure lexicographic ORDER BY works.
    _TS_SORT = "REPLACE(REPLACE(timestamp, '+00:00', ''), 'Z', '')"

    async def list_source_messages(
        self,
        source: str | None = None,
        limit: int = 50,
        before_ts: str | None = None,
        run_session_id: str | None = None,
    ) -> list[dict]:
        """Paginated list of source messages, newest first.

        Excludes processed_content for performance (use get_source_message for full detail).
        """
        conditions: list[str] = []
        params: list = []
        if source:
            conditions.append("source = ?")
            params.append(source)
        if run_session_id:
            conditions.append("run_session_id = ?")
            params.append(run_session_id)
        if before_ts:
            # Normalize the pagination cursor the same way as the sort key
            norm_before = before_ts.replace("+00:00", "").replace("Z", "")
            conditions.append(f"{self._TS_SORT} < ?")
            params.append(norm_before)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        params.append(limit + 1)  # fetch one extra to detect has_more
        async with self._read(
            f"SELECT id, source, record_type, summary, timestamp, run_session_id, created_at "
            f"FROM source_messages {where} ORDER BY {self._TS_SORT} DESC LIMIT ?",
            tuple(params),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        has_more = len(rows) > limit
        return rows[:limit], has_more

    async def get_source_message(self, source: str, msg_id: str) -> dict | None:
        """Get a single source message with full content and metadata."""
        async with self.db.execute(
            "SELECT * FROM source_messages WHERE source = ? AND id = ?",
            (source, msg_id),
        ) as cursor:
            row = await cursor.fetchone()
            if not row:
                return None
            d = dict(row)
            if d.get("metadata"):
                try:
                    d["metadata"] = json.loads(d["metadata"])
                except (json.JSONDecodeError, TypeError):
                    pass
            return d

    async def get_source_message_counts(self) -> dict[str, int]:
        """Get message counts per source."""
        async with self._read(
            "SELECT source, COUNT(*) as cnt FROM source_messages GROUP BY source"
        ) as cursor:
            return {row[0]: row[1] async for row in cursor}

    async def get_source_messages_storage(self) -> dict[str, dict]:
        """Get storage stats per source: count and estimated bytes."""
        async with self._read(
            "SELECT source, COUNT(*) as cnt, "
            "SUM(LENGTH(content) + COALESCE(LENGTH(processed_content), 0) + COALESCE(LENGTH(raw_content), 0)) as bytes "
            "FROM source_messages GROUP BY source"
        ) as cursor:
            result = {}
            async for row in cursor:
                result[row[0]] = {"count": row[1], "bytes": row[2] or 0}
            return result

    async def delete_source_messages(self, source: str | None = None) -> int:
        """Purge source messages. If source is None, purge all. Returns count deleted."""
        if source:
            result = await self._write(
                "DELETE FROM source_messages WHERE source = ?", (source,),
            )
        else:
            result = await self._write("DELETE FROM source_messages")
        return result.rowcount or 0

    async def cleanup_expired_messages(self) -> int:
        """Delete source messages past their TTL. Returns count deleted."""
        now = datetime.now(timezone.utc).isoformat()
        result = await self._write(
            "DELETE FROM source_messages WHERE expires_at < ?", (now,)
        )
        return result.rowcount or 0

    # --- Consumer cursors ---

    async def get_source_max_rowid(self, source: str) -> int:
        """Get current MAX(rowid) for a source. Returns 0 if no messages."""
        async with self.db.execute(
            "SELECT COALESCE(MAX(rowid), 0) FROM source_messages WHERE source = ?",
            (source,),
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

    async def get_consumer_cursor(self, consumer: str, source: str) -> int:
        """Get cursor position for a consumer+source pair.

        If no cursor exists or it has expired, initializes to current
        MAX(rowid) for the source. New consumers see only future messages.
        """
        cursor_seq = await self.peek_consumer_cursor(consumer, source)
        if cursor_seq is not None:
            return cursor_seq

        # No cursor or expired: initialize to latest
        max_seq = await self.get_source_max_rowid(source)
        await self.set_consumer_cursor(consumer, source, max_seq)
        return max_seq

    async def peek_consumer_cursor(
        self, consumer: str, source: str, as_of: datetime | None = None,
    ) -> int | None:
        """The live cursor position for a consumer+source pair, read-only.

        ``None`` when there is no cursor or it has expired — the case in which
        :meth:`get_consumer_cursor` starts a cursor at the source's newest
        message. *as_of* (timezone-aware) asks about a later moment instead of
        now: a cursor that is live now but expires by then counts as expired.
        Never writes.
        """
        moment = (as_of or datetime.now(UTC)).astimezone(UTC).isoformat()
        async with self.db.execute(
            "SELECT cursor_seq, expires_at FROM consumer_cursors WHERE consumer = ? AND source = ?",
            (consumer, source),
        ) as cursor:
            row = await cursor.fetchone()
        if row is None:
            return None
        expires = row[1]
        if expires is not None and expires <= moment:
            return None
        return row[0]

    async def set_consumer_cursor(
        self,
        consumer: str,
        source: str,
        cursor_seq: int,
        ttl_days: int = 2,
        session_id: str | None = None,
    ) -> None:
        """Advance cursor and refresh TTL. Links to session_id for UI tracking."""
        now = datetime.now(timezone.utc)
        expires = (now + timedelta(days=ttl_days)).isoformat()
        await self._write(
            """INSERT INTO consumer_cursors (consumer, source, cursor_seq, session_id, updated_at, expires_at)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(consumer, source) DO UPDATE SET
                   cursor_seq=excluded.cursor_seq, session_id=COALESCE(excluded.session_id, consumer_cursors.session_id),
                   updated_at=excluded.updated_at, expires_at=excluded.expires_at""",
            (consumer, source, cursor_seq, session_id, now.isoformat(), expires),
        )

    async def seed_consumer_cursors(self, source: str, ttl_days: int = 2) -> int:
        """Start a cursor on *source* for each consumer that reads every source.

        Such a consumer has a cursor on each other source that has messages,
        as ``poll_all_sources`` leaves it. An expired cursor that is not yet
        deleted also counts. A consumer that reads only some sources with
        ``poll_source`` gets no cursor: its job would not move that cursor, so
        a ``messages`` gate without ``sources`` would find unread messages on
        every check.

        Each starts at the source's newest message, as :meth:`get_consumer_cursor`
        would, so what the source stores after this call is unread. Without it
        a new source stays invisible to :meth:`consumer_has_unread`, and the
        consumer's first poll starts past the source's first records. A live
        cursor on *source* is left as it is. An expired one starts again at
        the newest message with a fresh TTL, because :meth:`get_consumer_cursor`
        would start it again later, past the records stored in between.
        Returns the number of cursors started.
        """
        now = datetime.now(UTC)
        expires = (now + timedelta(days=ttl_days)).isoformat()
        # The WHERE clause also keeps SQLite from reading ON CONFLICT as a
        # join constraint of the SELECT.
        result = await self._write(
            """INSERT INTO consumer_cursors
                   (consumer, source, cursor_seq, updated_at, expires_at)
               SELECT c.consumer, ?,
                      (SELECT COALESCE(MAX(rowid), 0) FROM source_messages WHERE source = ?),
                      ?, ?
               FROM (SELECT DISTINCT consumer FROM consumer_cursors) AS c
               WHERE NOT EXISTS (
                   SELECT 1
                   FROM (SELECT DISTINCT source FROM source_messages WHERE source != ?) AS s
                   WHERE NOT EXISTS (
                       SELECT 1 FROM consumer_cursors AS cc
                       WHERE cc.consumer = c.consumer AND cc.source = s.source))
               ON CONFLICT(consumer, source) DO UPDATE SET
                   cursor_seq = excluded.cursor_seq,
                   updated_at = excluded.updated_at,
                   expires_at = excluded.expires_at
               WHERE consumer_cursors.expires_at IS NOT NULL
                 AND consumer_cursors.expires_at <= excluded.updated_at""",
            (source, source, now.isoformat(), expires, source),
        )
        return result.rowcount or 0

    async def keep_consumer_cursors_alive(
        self, consumer: str, sources: list[str] | None = None, ttl_days: int = 2,
    ) -> int:
        """Renew the TTL of a consumer's live cursors, leaving their positions.

        For a reader that still uses the cursors without moving them, such as
        a ``messages`` gate checked on every run of its job: a quiet source
        then keeps its place instead of starting again at its newest message.
        Only a live cursor with less than half of *ttl_days* left is renewed,
        to *ttl_days* from now, so a frequent caller seldom writes; an expired
        cursor stays expired. *sources* limits it to those sources, ``None``
        means all of the consumer's. Returns the number of cursors renewed.
        """
        if sources is not None and not sources:
            return 0
        now = datetime.now(UTC)
        renew_before = (now + timedelta(days=ttl_days / 2)).isoformat()
        where = "consumer = ? AND expires_at IS NOT NULL AND expires_at > ? AND expires_at < ?"
        params: list = [consumer, now.isoformat(), renew_before]
        if sources is not None:
            where += f" AND source IN ({', '.join('?' for _ in sources)})"
            params.extend(sources)
        async with self.db.execute(f"SELECT COUNT(*) FROM consumer_cursors WHERE {where}", params) as cursor:
            row = await cursor.fetchone()
        if not row or not row[0]:
            return 0  # nothing due, so no write
        expires = (now + timedelta(days=ttl_days)).isoformat()
        result = await self._write(
            f"UPDATE consumer_cursors SET expires_at = ? WHERE {where}", [expires, *params],
        )
        return result.rowcount or 0

    async def list_consumer_cursors(self, consumer: str | None = None) -> list[dict]:
        """List active (non-expired) consumer cursors with unread counts."""
        now = datetime.now(timezone.utc).isoformat()
        conditions = ["(expires_at IS NULL OR expires_at > ?)"]
        params: list = [now]
        if consumer:
            conditions.append("consumer = ?")
            params.append(consumer)
        where = " AND ".join(conditions)

        async with self.db.execute(
            f"""SELECT cc.consumer, cc.source, cc.cursor_seq, cc.session_id,
                       cc.updated_at, cc.expires_at,
                       (SELECT COUNT(*) FROM source_messages sm
                        WHERE sm.source = cc.source AND sm.rowid > cc.cursor_seq) as unread
                FROM consumer_cursors cc
                WHERE {where}
                ORDER BY cc.consumer, cc.source""",
            tuple(params),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def unread_source_message_metadata(
        self, source: str, ids: list[str],
    ) -> dict[str, dict]:
        """Metadata of the stored records among *ids* that a consumer has yet to read.

        A record is unread while a live consumer cursor of *source* sits below
        its rowid. An expired cursor does not count: its consumer starts again
        at the source's newest message and never reads the record. Left out
        are a record that every live consumer has read, a record of a source
        that no consumer reads, and an id with no stored record. Read-only.
        """
        unread: dict[str, dict] = {}
        now = datetime.now(UTC).isoformat()
        for first in range(0, len(ids), 500):
            chunk = ids[first:first + 500]
            marks = ", ".join("?" for _ in chunk)
            async with self.db.execute(
                f"""SELECT sm.id, sm.metadata FROM source_messages sm
                    WHERE sm.source = ? AND sm.id IN ({marks})
                      AND EXISTS (
                          SELECT 1 FROM consumer_cursors cc
                          WHERE cc.source = sm.source
                            AND (cc.expires_at IS NULL OR cc.expires_at > ?)
                            AND cc.cursor_seq < sm.rowid)""",
                (source, *chunk, now),
            ) as cursor:
                async for row in cursor:
                    unread[row[0]] = json.loads(row[1]) if row[1] else {}
        return unread

    async def consumer_has_unread(self, consumer: str) -> bool:
        """True if any source this consumer tracks has messages past its cursor.

        Read-only and expiry-agnostic: compares each tracked source's max
        ingested rowid against the consumer's stored cursor position — even a
        cursor past its TTL — and never initializes or advances a cursor.
        Sources the consumer has no cursor row for are ignored (new consumers
        see only future messages), matching get_consumer_cursor.

        Unlike list_consumer_cursors, which hides expired cursors, this keeps
        a run gate from wedging shut when an inbox goes quiet long enough for
        its cursors to expire and then receives new mail.
        """
        async with self.db.execute(
            """SELECT 1 FROM consumer_cursors cc
               WHERE cc.consumer = ?
                 AND (SELECT COALESCE(MAX(sm.rowid), 0) FROM source_messages sm
                      WHERE sm.source = cc.source) > cc.cursor_seq
               LIMIT 1""",
            (consumer,),
        ) as cursor:
            return await cursor.fetchone() is not None

    async def read_source_messages_by_rowid(
        self,
        source: str,
        after_seq: int,
        limit: int = 50,
    ) -> list[dict]:
        """Read messages from one source with rowid > after_seq.

        Returns dicts with 'rowid' included for cursor advancement.
        Uses processed_content if available, falls back to content.
        """
        async with self.db.execute(
            """SELECT rowid, id, source, record_type, summary,
                      COALESCE(processed_content, content) as content,
                      timestamp, metadata, run_session_id, created_at
               FROM source_messages
               WHERE source = ? AND rowid > ?
               ORDER BY rowid ASC
               LIMIT ?""",
            (source, after_seq, limit),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("metadata"):
                try:
                    row["metadata"] = json.loads(row["metadata"])
                except (json.JSONDecodeError, TypeError):
                    pass
        return rows

    async def browse_source_messages(
        self,
        source: str,
        limit: int = 50,
        before_seq: int | None = None,
        after_seq: int | None = None,
    ) -> list[dict]:
        """Browse historical messages with manual cursor. No consumer state modified.

        before_seq: messages with rowid < X (paginate backwards, newest first)
        after_seq: messages with rowid > X (paginate forwards, oldest first)
        Neither: return most recent messages (newest first)
        """
        conditions = ["source = ?"]
        params: list = [source]

        if before_seq is not None:
            conditions.append("rowid < ?")
            params.append(before_seq)
            order = "DESC"
        elif after_seq is not None:
            conditions.append("rowid > ?")
            params.append(after_seq)
            order = "ASC"
        else:
            order = "DESC"

        where = " AND ".join(conditions)
        params.append(limit)

        async with self._read(
            f"""SELECT rowid, id, source, record_type, summary,
                       COALESCE(processed_content, content) as content,
                       timestamp, metadata, run_session_id, created_at
                FROM source_messages
                WHERE {where}
                ORDER BY rowid {order}
                LIMIT ?""",
            tuple(params),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("metadata"):
                try:
                    row["metadata"] = json.loads(row["metadata"])
                except (json.JSONDecodeError, TypeError):
                    pass
        return rows

    async def get_known_source_names(self) -> set[str]:
        """Get distinct source names from sync_cursors and source_run_log."""
        names: set[str] = set()
        async with self.db.execute("SELECT DISTINCT source FROM sync_cursors") as cursor:
            async for row in cursor:
                names.add(row[0])
        async with self.db.execute("SELECT DISTINCT source FROM source_run_log") as cursor:
            async for row in cursor:
                names.add(row[0])
        return names

    async def cleanup_expired_consumer_cursors(self) -> int:
        """Delete expired consumer cursors. Returns count deleted."""
        now = datetime.now(timezone.utc).isoformat()
        async with self._atomic():
            async with self.db.execute(
                "SELECT COUNT(*) FROM consumer_cursors WHERE expires_at IS NOT NULL AND expires_at < ?",
                (now,),
            ) as cursor:
                count = (await cursor.fetchone())[0]
            if count > 0:
                await self.db.execute(
                    "DELETE FROM consumer_cursors WHERE expires_at IS NOT NULL AND expires_at < ?",
                    (now,),
                )
        return count

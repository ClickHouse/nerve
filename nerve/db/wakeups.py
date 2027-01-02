"""Session wakeup data access methods (wakeup harness).

A *wakeup* is a one-shot, self-scheduled prompt the model requested via
the ``schedule_wakeup`` tool. Rows are written by the tool's handler (and
by "Run later" in the web chat, for a message that a person defers) and
consumed by the cron-service sweep, which fires the prompt in its session
at ``fire_at``.

Each row records who scheduled it (``created_by_actor_id``) and on whose
behalf (``caused_by_actor_id``). The turn that the wakeup fires runs in its
session, so it has the session's cause.
"""

from __future__ import annotations

from datetime import datetime, timezone

from nerve.db.sessions import _SESSION_EVENT_SQL, SPAWNED_SOURCE, _session_event_params
from nerve.identity import UNATTRIBUTED, Attribution

# Sessions that no wakeup runs: those of an external client, and those whose
# turns somebody else limits. ``schedule_wakeup`` refuses them too.
_NEVER_WOKEN = ("external", "workflow", SPAWNED_SOURCE)


class WakeupStore:
    """Mixin providing session wakeup persistence."""

    async def add_wakeup(
        self,
        session_id: str,
        prompt: str,
        fire_at: str,
        reason: str = "",
        *,
        attribution: Attribution = UNATTRIBUTED,
    ) -> int:
        """Record a pending wakeup, replacing any prior pending one.

        A session has a single active wakeup (a session that paces itself
        calls the tool again each turn). So a new request supersedes any
        earlier pending wakeup for the session.

        ``attribution`` names who scheduled the wakeup and on whose behalf.

        Returns the new wakeup id.
        """
        async with self._atomic():
            await self.db.execute(
                "DELETE FROM session_wakeups "
                "WHERE session_id = ? AND status = 'pending'",
                (session_id,),
            )
            cursor = await self.db.execute(
                """INSERT INTO session_wakeups
                       (session_id, prompt, reason, fire_at,
                        created_by_actor_id, caused_by_actor_id)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    session_id, prompt, reason, fire_at,
                    attribution.actor_id, attribution.caused_by_actor_id,
                ),
            )
            wakeup_id = cursor.lastrowid
            await cursor.close()
        return wakeup_id

    async def _wake_now(
        self, session_id: str, prompt: str, reason: str, attribution: Attribution,
    ) -> bool:
        """Record a wakeup that is due now, if the session can take one.

        A pending wakeup with the same ``reason`` gets the ``prompt`` as one
        more line. Another pending one stays as it is, and the answer is
        ``False``. So it is for a session that does not exist (any more), is
        archived, or is a retired cron generation. Caller must hold ``_atomic()``.
        """
        cursor = await self.db.execute(
            "UPDATE session_wakeups SET prompt = prompt || char(10) || ? "
            "WHERE session_id = ? AND status = 'pending' AND reason = ?",
            (prompt, session_id, reason),
        )
        if not cursor.rowcount:
            cursor = await self.db.execute(
                f"""INSERT INTO session_wakeups (session_id, prompt, reason, fire_at,
                        created_by_actor_id, caused_by_actor_id)
                    SELECT s.id, ?, ?, ?, ?, ? FROM sessions s
                    WHERE s.id = ? AND s.status != 'archived' AND s.source NOT IN {_NEVER_WOKEN}
                        AND CASE WHEN json_valid(s.metadata)
                            THEN json_extract(s.metadata, '$.rotated_at') END IS NULL
                        AND NOT EXISTS (SELECT 1 FROM session_wakeups w
                                        WHERE w.session_id = s.id AND w.status = 'pending')""",
                (prompt, reason, datetime.now(timezone.utc).isoformat(), attribution.actor_id,
                 attribution.caused_by_actor_id, session_id),
            )
        return cursor.rowcount == 1

    async def get_due_wakeups(self, now_iso: str, limit: int = 50) -> list[dict]:
        """Return pending wakeups whose ``fire_at`` is at or before ``now_iso``.

        ``fire_at`` is a UTC ISO-8601 string (fixed width, ``+00:00``
        offset) so lexicographic comparison matches chronological order.
        """
        async with self.db.execute(
            """SELECT * FROM session_wakeups
               WHERE status = 'pending' AND fire_at <= ?
               ORDER BY fire_at ASC LIMIT ?""",
            (now_iso, limit),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def claim_wakeup(self, wakeup_id: int) -> str | None:
        """Atomically transition a wakeup pending -> fired.

        Returns the prompt only to the caller that actually flipped the row,
        so overlapping sweeps can never fire the same wakeup twice. It can be
        longer than in an earlier read: see :meth:`_wake_now`.
        """
        async with self._atomic():
            async with self.db.execute(
                "UPDATE session_wakeups SET status = 'fired' "
                "WHERE id = ? AND status = 'pending' RETURNING prompt",
                (wakeup_id,),
            ) as cursor:
                row = await cursor.fetchone()
        return row["prompt"] if row else None

    async def cancel_wakeup(
        self, session_id: str, wakeup_id: int,
        *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Delete one pending wakeup of a session and record who did it, as
        the session event ``wakeup_cancelled``.

        Returns ``False`` when the session has no pending wakeup with this
        id: it fired, or a newer one took its place. Then there is no event.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT fire_at, reason FROM session_wakeups "
                "WHERE id = ? AND session_id = ? AND status = 'pending'",
                (wakeup_id, session_id),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None:
                return False
            await self.db.execute(
                "DELETE FROM session_wakeups WHERE id = ?", (wakeup_id,),
            )
            await self.db.execute(
                _SESSION_EVENT_SQL,
                _session_event_params(session_id, "wakeup_cancelled", {
                    "wakeup_id": wakeup_id, "fire_at": row["fire_at"],
                    "kind": "run_later" if row["reason"] == "run-later" else "wakeup",
                }, attribution),
            )
        return True

    async def cancel_wakeups_for_session(self, session_id: str) -> int:
        """Delete all pending wakeups for a session. Returns rows removed."""
        result = await self._write(
            "DELETE FROM session_wakeups "
            "WHERE session_id = ? AND status = 'pending'",
            (session_id,),
        )
        return result.rowcount or 0

    async def list_pending_wakeups(self, session_id: str | None = None) -> list[dict]:
        """List pending wakeups, optionally scoped to one session."""
        if session_id is not None:
            query = (
                "SELECT * FROM session_wakeups "
                "WHERE status = 'pending' AND session_id = ? ORDER BY fire_at ASC"
            )
            params: tuple = (session_id,)
        else:
            query = (
                "SELECT * FROM session_wakeups "
                "WHERE status = 'pending' ORDER BY fire_at ASC"
            )
            params = ()
        async with self.db.execute(query, params) as cursor:
            return [dict(row) async for row in cursor]

"""Plan data access methods."""

from __future__ import annotations

from datetime import datetime, timezone

from nerve.identity import UNATTRIBUTED, Attribution

#: The status of a plan whose task was closed while the plan waited for
#: review. Nobody decided the plan, so this is not a review decision: the
#: plan is in review again when a person reopens the task (``task_done``
#: and ``task_reopen`` in ``nerve.agent.tools.handlers.tasks``).
CLOSED_WITH_TASK = "closed"


#: The pending plans that a session proposed.
_PENDING_PLANS = "FROM plans WHERE status = 'pending' AND session_id IS NOT NULL"


class PlanStore:
    """Mixin providing plan CRUD operations."""

    async def create_plan(
        self,
        plan_id: str,
        task_id: str,
        content: str,
        session_id: str | None = None,
        model: str | None = None,
        version: int = 1,
        parent_plan_id: str | None = None,
        plan_type: str = "generic",
        *,
        attribution: Attribution = UNATTRIBUTED,
        summary: str | None = None,
        change_note: str | None = None,
    ) -> dict:
        """Insert a plan version.

        ``attribution`` is who wrote this version and on whose behalf:
        written to ``created_by_actor_id`` and ``caused_by_actor_id``.
        ``summary`` is the short text that the plan page shows under the
        title; ``None`` when the writer gave none. ``change_note`` is what
        the writer changed compared with ``parent_plan_id``; ``None`` for a
        first proposal and when the writer gave none.
        """
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            """INSERT INTO plans (id, task_id, session_id, content, model, version, parent_plan_id, plan_type, created_at,
                                  created_by_actor_id, caused_by_actor_id, summary, change_note)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (plan_id, task_id, session_id, content, model, version, parent_plan_id, plan_type, now,
             attribution.actor_id, attribution.caused_by_actor_id, summary, change_note),
        )
        return {"id": plan_id, "task_id": task_id, "version": version, "plan_type": plan_type}

    async def get_plan(self, plan_id: str) -> dict | None:
        async with self.db.execute(
            """SELECT p.*, t.title AS task_title
               FROM plans p LEFT JOIN tasks t ON p.task_id = t.id
               WHERE p.id = ?""",
            (plan_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def list_plans(
        self, status: str | None = None, task_id: str | None = None, limit: int = 100,
    ) -> list[dict]:
        conditions = []
        params: list = []
        if status:
            conditions.append("p.status = ?")
            params.append(status)
        if task_id:
            conditions.append("p.task_id = ?")
            params.append(task_id)
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)
        async with self._read(
            f"""SELECT p.*, t.title AS task_title
                FROM plans p LEFT JOIN tasks t ON p.task_id = t.id
                {where}
                ORDER BY p.created_at DESC LIMIT ?""",
            tuple(params),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def update_plan(self, plan_id: str, **fields) -> None:
        if not fields:
            return
        sets = ", ".join(f"{k} = ?" for k in fields)
        vals = list(fields.values())
        vals.append(plan_id)
        await self._write(
            f"UPDATE plans SET {sets} WHERE id = ?", tuple(vals),
        )

    async def compare_and_update_plan(
        self,
        plan_id: str,
        *,
        expect_status: str,
        attribution: Attribution | None = None,
        **fields,
    ) -> bool:
        """Write ``fields`` only while the plan's status is ``expect_status``.

        A decision reads the plan, checks its status and then acts, and a
        second decision can read the same status before the first one
        writes. This one statement decides: of several decisions that change
        the status and were made from the same status, only one changes the
        row, and only that caller may start the work that the decision
        causes. A decision that keeps the status (a revision request, a
        feedback-only PATCH) does not stop a later decision from the same
        status, and two of them can both apply.

        ``attribution`` marks a review decision (approve, decline, a
        revision request, a status or feedback change through REST). Its
        pair goes to ``reviewed_by_actor_id`` and
        ``reviewed_caused_by_actor_id`` in the same statement. ``None`` (for
        example the planner superseding its own plan) leaves them as they
        are.

        Returns True when this call changed the row.
        """
        if attribution is not None:
            fields["reviewed_by_actor_id"] = attribution.actor_id
            fields["reviewed_caused_by_actor_id"] = attribution.caused_by_actor_id
        if not fields:
            raise ValueError("compare_and_update_plan needs at least one field")
        sets = ", ".join(f"{k} = ?" for k in fields)
        result = await self._write(
            f"UPDATE plans SET {sets} WHERE id = ? AND status = ?",
            (*fields.values(), plan_id, expect_status),
        )
        return result.rowcount == 1

    async def get_plans_for_task(self, task_id: str) -> list[dict]:
        async with self.db.execute(
            "SELECT * FROM plans WHERE task_id = ? ORDER BY version DESC",
            (task_id,),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_pending_plan_task_ids(self) -> list[str]:
        """Get task IDs that have a pending or implementing plan."""
        async with self.db.execute(
            "SELECT DISTINCT task_id FROM plans WHERE status IN ('pending', 'implementing')"
        ) as cursor:
            return [row[0] async for row in cursor]

    async def count_pending_plans_by_session(
        self, created_since: str | None = None,
    ) -> dict[str, int]:
        """Pending plans per proposing session: ``{session_id: count}``.

        With ``created_since`` (an ISO timestamp in UTC, the format that
        ``created_at`` has), only plans proposed at or after it count.
        """
        sql = f"SELECT session_id, COUNT(*) {_PENDING_PLANS}"
        params: tuple = ()
        if created_since is not None:
            sql += " AND created_at >= ?"
            params = (created_since,)
        sql += " GROUP BY session_id"
        async with self.db.execute(sql, params) as cursor:
            return {session_id: count async for session_id, count in cursor}

    async def list_pending_plan_times(self) -> list[tuple]:
        """``(session_id, created_at)`` of each pending plan that a session proposed."""
        async with self.db.execute(f"SELECT session_id, created_at {_PENDING_PLANS}") as cursor:
            return [tuple(row) async for row in cursor]

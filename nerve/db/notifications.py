"""Notification data access methods."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from nerve.identity import UNATTRIBUTED, Attribution


def _loads_object(raw: object) -> dict:
    """Parse a JSON column into a dict, tolerating NULL and bad values."""
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


#: The pending questions and approvals that wait for a person in a session.
_PENDING_ASKS = """FROM notifications
    WHERE status = 'pending' AND type IN ('question', 'approval') AND session_id IS NOT NULL"""


class NotificationStore:
    """Mixin providing notification CRUD operations."""

    async def create_notification(
        self,
        notification_id: str,
        session_id: str,
        type: str,
        title: str,
        body: str = "",
        priority: str = "normal",
        options: list | None = None,
        expires_at: str | None = None,
        metadata: dict | None = None,
        target_kind: str | None = None,
        target_id: str | None = None,
        status: str | None = None,
    ) -> dict:
        """Insert a notification row.

        ``type`` is one of ``notify`` (fire-and-forget), ``question``
        (ask_user / answer-injection), or ``approval`` (action-dispatch
        via the handler registry). ``target_kind`` and ``target_id`` are
        only populated for ``approval`` rows; left NULL otherwise so the
        legacy answer path stays untouched.

        ``status`` defaults to ``None`` → ``'pending'`` (identical to the
        column default, so existing callers are unchanged). The silence
        path passes ``status='silenced'`` to insert a suppressed row that
        is persisted for audit but never fanned out to channels.
        """
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            """INSERT INTO notifications
               (id, session_id, type, title, body, priority, status, options,
                expires_at, metadata, created_at, target_kind, target_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (notification_id, session_id, type, title, body, priority,
             status or "pending",
             json.dumps(options) if options else None,
             expires_at, json.dumps(metadata or {}), now,
             target_kind, target_id),
        )
        return {"id": notification_id, "session_id": session_id, "type": type}

    async def get_notification(self, notification_id: str) -> dict | None:
        async with self.db.execute(
            """SELECT n.*, s.title AS session_title
               FROM notifications n
               LEFT JOIN sessions s ON n.session_id = s.id
               WHERE n.id = ?""",
            (notification_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def list_notifications(
        self, status: str | None = None, type: str | None = None,
        session_id: str | None = None, limit: int = 50,
        channel: str | None = None,
    ) -> list[dict]:
        conditions = []
        params: list = []
        if status:
            conditions.append("n.status = ?")
            params.append(status)
        if type:
            conditions.append("n.type = ?")
            params.append(type)
        if session_id:
            conditions.append("n.session_id = ?")
            params.append(session_id)
        if channel:
            # Filter: only show notifications delivered to this channel
            # channels_delivered is JSON like '["telegram"]' or '["web","telegram"]'
            conditions.append("(n.channels_delivered IS NULL OR n.channels_delivered LIKE ?)")
            params.append(f'%"{channel}"%')
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)
        async with self._read(
            f"""SELECT n.*, s.title AS session_title
                FROM notifications n
                LEFT JOIN sessions s ON n.session_id = s.id
                {where}
                ORDER BY n.created_at DESC LIMIT ?""",
            tuple(params),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def answer_notification(
        self,
        notification_id: str,
        answer: str,
        answered_by: str,
        actor: str | None = None,
        *,
        attribution: Attribution = UNATTRIBUTED,
        dispatch_error: str = "",
    ) -> bool:
        """Record an answer and retain the transport actor in metadata.

        ``actor`` is the user ID within the transport (a Telegram or Slack
        user ID). ``attribution.actor_id`` is the person who answered, written
        to ``answered_by_actor_id``. An answer names its own person, so the
        cause is not stored. ``dispatch_error``: why the action of an
        approval failed, kept in metadata.
        """
        now = datetime.now(timezone.utc).isoformat()
        async with self._atomic():
            async with self.db.execute(
                """SELECT metadata FROM notifications
                   WHERE id = ? AND status = 'pending'""",
                (notification_id,),
            ) as cursor:
                row = await cursor.fetchone()
                if not row:
                    return False
                metadata = _loads_object(row[0])
            if actor:
                metadata["answered_by_actor"] = actor
            if dispatch_error:
                metadata["dispatch_error"] = dispatch_error
            await self.db.execute(
                """UPDATE notifications
                   SET answer = ?, answered_by = ?, answered_at = ?,
                       status = 'answered', metadata = ?,
                       answered_by_actor_id = ?
                   WHERE id = ?""",
                (
                    answer,
                    answered_by,
                    now,
                    json.dumps(metadata),
                    attribution.actor_id,
                    notification_id,
                ),
            )
        return True

    async def claim_pending_approval(
        self, notification_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Take a pending approval, so one presser acts on it.

        An approval runs its dispatcher before the row is settled, and that
        can take seconds, so reading the status first cannot decide who
        acts: two presses arriving together both see a pending row. This
        write decides. It stamps ``answered_at`` only while the row is
        pending and unstamped, so exactly one caller sees a row change and
        the action behind the card runs once.

        The row stays pending, because the dispatcher may answer with a
        snooze and keep it that way. ``answered_at`` alone is the claim, so
        :meth:`snooze_notification` clears it and the card that resurfaces
        can be pressed again. A claim left behind by a process that died
        mid-dispatch refuses later presses until the expiry sweep takes the
        row, which is what an approval nobody answers does in any case. On a
        row that does not expire, :meth:`release_unexpiring_claims` takes
        the claim away at the next start.

        The same write stores ``attribution.actor_id`` (the person who
        decides) in ``answered_by_actor_id``. The expiry sweep can take the
        row while the dispatcher runs; the action then runs, the row is
        expired, and it still names who decided.
        """
        now = datetime.now(timezone.utc).isoformat()
        result = await self._write(
            """UPDATE notifications SET answered_at = ?, answered_by_actor_id = ?
               WHERE id = ? AND status = 'pending' AND answered_at IS NULL""",
            (now, attribution.actor_id, notification_id),
        )
        return result.rowcount == 1

    async def release_unexpiring_claims(self) -> int:
        """Take the claims away from pending approvals that do not expire.

        For the start of the process: no dispatcher runs then, so each claim
        is of a process that ended during its dispatch. Returns the count.
        """
        result = await self._write(
            """UPDATE notifications SET answered_at = NULL, answered_by_actor_id = NULL
               WHERE type = 'approval' AND status = 'pending'
                 AND expires_at IS NULL AND answered_at IS NOT NULL""",
            (),
        )
        return result.rowcount

    async def get_latest_approval_for_target(
        self, target_kind: str, target_id: str,
    ) -> dict | None:
        """The newest approval for a target, whatever its status."""
        async with self.db.execute(
            """SELECT * FROM notifications
               WHERE type = 'approval' AND target_kind = ? AND target_id = ?
               ORDER BY created_at DESC, rowid DESC LIMIT 1""",
            (target_kind, target_id),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def record_notification_delivery(
        self,
        notification_id: str,
        channel: str,
        target: str = "",
        message_id: str = "",
    ) -> None:
        """Record or replace a delivery within one transport target."""
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            """INSERT INTO notification_deliveries
                   (notification_id, channel, target, message_id, delivered_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(notification_id, channel, target) DO UPDATE SET
                   message_id = excluded.message_id,
                   delivered_at = excluded.delivered_at""",
            (notification_id, channel, target, message_id, now),
        )

    async def get_notification_delivery(
        self,
        notification_id: str,
        channel: str,
        target: str,
    ) -> dict | None:
        """Return a notification's delivery in one exact channel target."""
        async with self.db.execute(
            """SELECT * FROM notification_deliveries
               WHERE notification_id = ? AND channel = ? AND target = ?""",
            (notification_id, channel, target),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def get_latest_notification_delivery(
        self,
        notification_id: str,
        channel: str,
    ) -> dict | None:
        """Return the most recent delivery through one transport."""
        async with self.db.execute(
            """SELECT * FROM notification_deliveries
               WHERE notification_id = ? AND channel = ?
               ORDER BY delivered_at DESC, rowid DESC
               LIMIT 1""",
            (notification_id, channel),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def find_pending_question_for_delivery(
        self,
        channel: str,
        target: str,
    ) -> dict | None:
        """Find the newest pending question delivered to one exact target."""
        async with self.db.execute(
            """SELECT n.*, s.title AS session_title
               FROM notification_deliveries d
               JOIN notifications n ON n.id = d.notification_id
               LEFT JOIN sessions s ON n.session_id = s.id
               WHERE d.channel = ? AND d.target = ?
                 AND n.status = 'pending' AND n.type = 'question'
               ORDER BY n.created_at DESC
               LIMIT 1""",
            (channel, target),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def find_notification_for_delivery(
        self,
        channel: str,
        target: str,
        message_id: str,
    ) -> dict | None:
        """Find the notification delivered as one exact message in one target.

        How a channel ties a user's reply to a message back to the card they
        replied to. An empty ``message_id`` marks a delivery whose id was not
        recorded, so it matches nothing.
        """
        if not message_id:
            return None
        async with self.db.execute(
            """SELECT n.*, s.title AS session_title
               FROM notification_deliveries d
               JOIN notifications n ON n.id = d.notification_id
               LEFT JOIN sessions s ON n.session_id = s.id
               WHERE d.channel = ? AND d.target = ? AND d.message_id = ?
               ORDER BY d.delivered_at DESC
               LIMIT 1""",
            (channel, target, message_id),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def find_notification_for_message(
        self,
        channel: str,
        message_id: str,
    ) -> dict | None:
        """Find the notification delivered as one exact message in any target.

        For a reply that names the message and not the target of its
        delivery. A message ID is unique only within a target, so an ID that
        was delivered in more than one target matches nothing, like an empty
        one.
        """
        if not message_id:
            return None
        async with self.db.execute(
            """SELECT DISTINCT target FROM notification_deliveries
               WHERE channel = ? AND message_id = ?
               LIMIT 2""",
            (channel, message_id),
        ) as cursor:
            targets = [row[0] async for row in cursor]
        if len(targets) != 1:
            return None
        return await self.find_notification_for_delivery(
            channel, targets[0], message_id,
        )

    async def dismiss_notification(
        self, notification_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Dismiss a pending row. ``attribution.actor_id`` is who dismissed it.

        An approval that a press claimed (see :meth:`claim_pending_approval`)
        is not dismissed: its dispatcher runs the decision.
        """
        async with self._atomic():
            async with self.db.execute(
                """SELECT id FROM notifications
                   WHERE id = ? AND status = 'pending' AND answered_at IS NULL""",
                (notification_id,),
            ) as cursor:
                if not await cursor.fetchone():
                    return False
            await self.db.execute(
                """UPDATE notifications
                   SET status = 'dismissed', dismissed_by_actor_id = ?
                   WHERE id = ?""",
                (attribution.actor_id, notification_id),
            )
        return True

    async def dismiss_all_notifications(
        self, *, attribution: Attribution = UNATTRIBUTED,
    ) -> int:
        """Dismiss all pending non-question notifications. Returns count dismissed.

        ``attribution.actor_id`` is who dismissed them.
        """
        result = await self._write(
            """UPDATE notifications
               SET status = 'dismissed', dismissed_by_actor_id = ?
               WHERE status = 'pending' AND type = 'notify'""",
            (attribution.actor_id,),
        )
        return result.rowcount

    async def dismiss_plan_notifications(
        self, task_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> int:
        """Dismiss the pending plan notifications of a task. Returns the count.

        A plan notification is a ``notify`` row whose metadata names a plan
        and this task (``plan_propose`` and ``plan_update`` send them).
        ``attribution.actor_id`` is who dismissed them.
        """
        result = await self._write(
            """UPDATE notifications
               SET status = 'dismissed', dismissed_by_actor_id = ?
               WHERE status = 'pending' AND type = 'notify'
                 AND CASE WHEN json_valid(metadata) THEN
                       json_extract(metadata, '$.task_id') = ?
                       AND json_extract(metadata, '$.plan_id') IS NOT NULL
                     END""",
            (attribution.actor_id, task_id),
        )
        return result.rowcount

    async def expire_due_notifications(self) -> list[dict]:
        """Flip pending rows past their expiry to ``expired``.

        Returns the affected rows (as they were *before* the flip, with
        ``status`` already rewritten to ``'expired'`` in the returned
        dicts) so the service layer can report each expiry — inject a
        note into the asking session, audit-log approvals, gray the web
        card, edit the Telegram message. Select-then-update runs inside
        one transaction so a concurrent answer can't slip between the
        two statements.
        """
        now = datetime.now(timezone.utc).isoformat()
        async with self._atomic():
            async with self.db.execute(
                """SELECT * FROM notifications
                   WHERE status = 'pending'
                     AND expires_at IS NOT NULL AND expires_at < ?""",
                (now,),
            ) as cursor:
                rows = [dict(row) async for row in cursor]
            if rows:
                placeholders = ",".join("?" for _ in rows)
                await self.db.execute(
                    f"""UPDATE notifications SET status = 'expired'
                        WHERE id IN ({placeholders})""",
                    tuple(r["id"] for r in rows),
                )
        for r in rows:
            r["status"] = "expired"
        return rows

    async def expire_notification(self, notification_id: str) -> bool:
        """Flip a single pending row to ``expired``.

        Used by the re-delivery tick when a row hits the
        ``max_redeliveries`` cap: instead of another fanout, it expires
        (with reporting) even though ``expires_at`` may still be in the
        future. Returns False if the row is not pending.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT id FROM notifications WHERE id = ? AND status = 'pending'",
                (notification_id,),
            ) as cursor:
                if not await cursor.fetchone():
                    return False
            await self.db.execute(
                "UPDATE notifications SET status = 'expired' WHERE id = ?",
                (notification_id,),
            )
        return True

    async def expire_pending_questions_for_session(
        self, session_id: str,
    ) -> list[dict]:
        """Expire a session's pending ``question`` notifications.

        Called when a session is archived or deleted, so that no question
        stays answerable for a session that runs no more turns. Approvals
        stay pending: their answer acts on their target, not on the session.
        Returns the expired rows, with ``status`` set to ``'expired'``, for
        the service layer to report (as :meth:`expire_due_notifications`).
        """
        async with self._atomic():
            async with self.db.execute(
                """SELECT * FROM notifications
                   WHERE session_id = ? AND status = 'pending' AND type = 'question'""",
                (session_id,),
            ) as cursor:
                rows = [dict(row) async for row in cursor]
            if rows:
                ph = ",".join("?" for _ in rows)
                await self.db.execute(
                    f"UPDATE notifications SET status = 'expired' WHERE id IN ({ph})",
                    tuple(r["id"] for r in rows),
                )
        for r in rows:
            r["status"] = "expired"
        return rows

    async def snooze_notification(
        self, notification_id: str, redeliver_at: str, new_expires_at: str,
        *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Queue a pending notification for re-delivery.

        Used when the user picks ``snooze_24h`` on an approval: the row
        stays at status=pending, ``redeliver_at`` marks when the
        periodic maintenance tick should fan it out again (fresh
        Telegram card + web broadcast), and ``expires_at`` advances past
        the re-delivery time so the row cannot expire before it
        resurfaces. Re-snoozing after a re-delivery simply sets
        ``redeliver_at`` again — each snooze buys another cycle, up to
        ``config.notifications.max_redeliveries``.

        Clearing ``answered_at`` releases the claim
        :meth:`claim_pending_approval` took, so the card that resurfaces
        can be pressed again.

        ``attribution.actor_id`` is who snoozed it, written to
        ``answered_by_actor_id``. A later decision replaces it.

        Returns True on success, False if the row is not pending.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT id FROM notifications WHERE id = ? AND status = 'pending'",
                (notification_id,),
            ) as cursor:
                if not await cursor.fetchone():
                    return False
            await self.db.execute(
                """UPDATE notifications
                   SET redeliver_at = ?, expires_at = ?, answered_at = NULL,
                       answered_by_actor_id = ?
                   WHERE id = ?""",
                (redeliver_at, new_expires_at, attribution.actor_id,
                 notification_id),
            )
        return True

    async def get_due_redeliveries(self) -> list[dict]:
        """Return pending rows whose ``redeliver_at`` has passed.

        Oldest-first so long-waiting rows resurface before fresher ones
        when several come due in the same sweep.
        """
        now = datetime.now(timezone.utc).isoformat()
        async with self.db.execute(
            """SELECT * FROM notifications
               WHERE status = 'pending'
                 AND redeliver_at IS NOT NULL AND redeliver_at <= ?
               ORDER BY created_at ASC""",
            (now,),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def mark_notification_redelivered(
        self, notification_id: str, new_expires_at: str | None = None,
    ) -> bool:
        """Record one re-delivery: bump the count, clear ``redeliver_at``.

        ``new_expires_at`` (when given) restarts the expiry window so
        the fresh card gets a full answering window — without it, a row
        whose original expiry already passed would be expired by the
        very next pass of the same sweep that just re-delivered it.
        Returns False if the row is not pending.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT id FROM notifications WHERE id = ? AND status = 'pending'",
                (notification_id,),
            ) as cursor:
                if not await cursor.fetchone():
                    return False
            if new_expires_at is not None:
                await self.db.execute(
                    """UPDATE notifications
                       SET redelivery_count = redelivery_count + 1,
                           redeliver_at = NULL, expires_at = ?
                       WHERE id = ?""",
                    (new_expires_at, notification_id),
                )
            else:
                await self.db.execute(
                    """UPDATE notifications
                       SET redelivery_count = redelivery_count + 1,
                           redeliver_at = NULL
                       WHERE id = ?""",
                    (notification_id,),
                )
        return True

    async def count_pending_by_session(self) -> dict[str, dict[str, int]]:
        """Pending questions and approvals, counted per session and type.

        Returns ``{session_id: {"question": n, "approval": m}}`` with only
        the sessions and types that have pending rows.
        """
        counts: dict[str, dict[str, int]] = {}
        async with self._read(
            f"SELECT session_id, type, COUNT(*) {_PENDING_ASKS} GROUP BY session_id, type"
        ) as cursor:
            async for session_id, kind, count in cursor:
                counts.setdefault(session_id, {})[kind] = count
        return counts

    async def list_pending_asks(self) -> list[tuple]:
        """``(session_id, type, created_at, expires_at)`` of each row that
        :meth:`count_pending_by_session` counts."""
        async with self._read(f"SELECT session_id, type, created_at, expires_at {_PENDING_ASKS}") as cursor:
            return [tuple(row) async for row in cursor]

    async def count_pending_notifications(
        self, channel: str | None = None, types: tuple[str, ...] = (),
    ) -> int:
        """Pending rows delivered to ``channel``, of ``types`` when given."""
        sql = "SELECT COUNT(*) FROM notifications WHERE status = 'pending'"
        params: list = []
        if channel:
            sql += ' AND (channels_delivered IS NULL OR channels_delivered LIKE ?)'
            params.append(f'%"{channel}"%')
        if types:
            sql += f" AND type IN ({', '.join('?' for _ in types)})"
            params.extend(types)
        async with self._read(sql, tuple(params)) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

    async def update_notification(self, notification_id: str, **fields) -> None:
        if not fields:
            return
        sets = ", ".join(f"{k} = ?" for k in fields)
        vals = list(fields.values())
        vals.append(notification_id)
        await self._write(
            f"UPDATE notifications SET {sets} WHERE id = ?", tuple(vals),
        )

    # ------------------------------------------------------------------ #
    #  Notification silences (deterministic suppression rules)             #
    # ------------------------------------------------------------------ #

    async def create_silence(
        self,
        silence_id: str,
        pattern: str,
        reason: str = "",
        action: str = "silence",
        created_by: str = "",
        expires_at: str | None = None,
        *,
        attribution: Attribution = UNATTRIBUTED,
    ) -> dict:
        """Insert a silence rule.

        ``pattern`` is a case-insensitive regex the notification service
        matches against ``title + "\\n" + body``. ``expires_at`` NULL =
        permanent. ``created_by`` is the origin (``web`` or a session ID);
        ``attribution`` is who created the rule and on whose behalf.
        Returns the freshly-inserted row.
        """
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            """INSERT INTO notification_silences
               (id, pattern, action, reason, created_by, created_at, expires_at,
                created_by_actor_id, caused_by_actor_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (silence_id, pattern, action, reason, created_by, now, expires_at,
             attribution.actor_id, attribution.caused_by_actor_id),
        )
        row = await self.get_silence(silence_id)
        return row or {"id": silence_id, "pattern": pattern}

    async def get_silence(self, silence_id: str) -> dict | None:
        async with self.db.execute(
            "SELECT * FROM notification_silences WHERE id = ?", (silence_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def list_silences(self, include_disabled: bool = False) -> list[dict]:
        """Return silence rules, newest first.

        ``include_disabled=False`` (default) returns only enabled rules;
        ``True`` returns every row regardless of the ``enabled`` flag.
        """
        where = "" if include_disabled else "WHERE enabled = 1"
        async with self.db.execute(
            f"SELECT * FROM notification_silences {where} "
            "ORDER BY created_at DESC",
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_active_silences(self) -> list[dict]:
        """Return enabled, non-expired silence rules, oldest first.

        Oldest-first ordering gives the service a stable "first rule wins"
        precedence. Used to (re)build the in-memory matcher cache.
        """
        now = datetime.now(timezone.utc).isoformat()
        async with self.db.execute(
            """SELECT * FROM notification_silences
               WHERE enabled = 1 AND (expires_at IS NULL OR expires_at > ?)
               ORDER BY created_at ASC""",
            (now,),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def delete_silence(self, silence_id: str) -> bool:
        """Hard-delete a silence rule. Returns False if it didn't exist."""
        async with self._atomic():
            async with self.db.execute(
                "SELECT id FROM notification_silences WHERE id = ?",
                (silence_id,),
            ) as cursor:
                if not await cursor.fetchone():
                    return False
            await self.db.execute(
                "DELETE FROM notification_silences WHERE id = ?", (silence_id,),
            )
        return True

    async def record_silence_hit(self, silence_id: str) -> int:
        """Bump ``hit_count`` + stamp ``last_hit_at``; return the new count.

        Called every time a silence suppresses a delivery, so the user can
        see how often a rule is firing.
        """
        now = datetime.now(timezone.utc).isoformat()
        async with self._atomic():
            await self.db.execute(
                """UPDATE notification_silences
                   SET hit_count = hit_count + 1, last_hit_at = ?
                   WHERE id = ?""",
                (now, silence_id),
            )
            async with self.db.execute(
                "SELECT hit_count FROM notification_silences WHERE id = ?",
                (silence_id,),
            ) as cursor:
                row = await cursor.fetchone()
        return row[0] if row else 0

    async def record_silence_override(self, silence_id: str) -> int:
        """Bump ``override_count`` + stamp ``last_override_at``; return count.

        Called when an agent force-sends a notification over a matching
        rule. A climbing override count is a false-match signal: the
        pattern is catching alerts that genuinely need to reach the user.
        """
        now = datetime.now(timezone.utc).isoformat()
        async with self._atomic():
            await self.db.execute(
                """UPDATE notification_silences
                   SET override_count = override_count + 1,
                       last_override_at = ?
                   WHERE id = ?""",
                (now, silence_id),
            )
            async with self.db.execute(
                "SELECT override_count FROM notification_silences WHERE id = ?",
                (silence_id,),
            ) as cursor:
                row = await cursor.fetchone()
        return row[0] if row else 0

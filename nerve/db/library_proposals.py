"""The proposals of the agent to the skills library (``library_proposals``,
migration v077).

One row is one proposal that the library took, with the session that made
it. A decision of the library document goes into the transcript of that
session as one message (:meth:`LibraryProposalStore.deliver_library_decision`).
The message has the proposal id as its idempotency key, and the same
transaction marks the row delivered, so a second delivery adds nothing. No
turn starts: a later turn of the session gives the decision to the model as
context (:meth:`LibraryProposalStore.pending_library_decisions`), and the
row is marked seen when the backend took that turn
(:meth:`LibraryProposalStore.mark_library_decisions_seen`).

The columns ``base_version`` and ``decision_version`` hold a version number
as decimal text. A row gives such a value back as an ``int``. Another text
(a version that a library of schema version 1 gave) comes back as it is,
for display only.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from nerve.skills.library import parse_version

#: The prefix of ``messages.external_id`` of a decision message.
DECISION_MESSAGE_KEY = "library-decision:"

_PROPOSAL_COLUMNS = (
    "id", "session_id", "item", "base_version", "review_url", "created_at", "decision",
    "decision_version", "decision_comment", "decided_at", "delivered_at", "seen_at",
)
_SELECT = f"SELECT {', '.join(_PROPOSAL_COLUMNS)} FROM library_proposals"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


#: The columns that hold a version.
_VERSION_COLUMNS = ("base_version", "decision_version")


def _text(version: int | None) -> str | None:
    """The column value of a version number."""
    return None if version is None else str(version)


def _row(row) -> dict:
    values = dict(zip(_PROPOSAL_COLUMNS, row))
    for column in _VERSION_COLUMNS:
        number = parse_version(values[column])
        if number is not None:
            values[column] = number
    return values


def _rows(rows) -> list[dict]:
    return [_row(row) for row in rows]


class LibraryProposalStore:
    """Mixin for the proposals of the agent to the skills library."""

    async def add_library_proposal(
        self, proposal_id: str, session_id: str, item: str, base_version: int | None, review_url: str,
    ) -> bool:
        """Keep a proposal with the session that made it. False when a row
        with this id exists already: that row stays as it is."""
        result = await self._write(
            """INSERT INTO library_proposals
                   (id, session_id, item, base_version, review_url, created_at)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(id) DO NOTHING""",
            (proposal_id, session_id, item, _text(base_version), review_url, _now()),
        )
        return bool(result.rowcount)

    async def library_proposal_session(self, proposal_id: str) -> str | None:
        """The session that keeps the proposal ``proposal_id``, or None."""
        async with self.db.execute(
            "SELECT session_id FROM library_proposals WHERE id = ?", (proposal_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return row[0] if row else None

    async def undelivered_library_proposals(self, proposal_ids: list[str]) -> list[dict]:
        """The proposals of ``proposal_ids`` that Nerve keeps and whose
        decision it did not deliver: ``id``, ``session_id``, ``item``."""
        if not proposal_ids:
            return []
        marks = ",".join("?" * len(proposal_ids))
        async with self.db.execute(
            f"SELECT id, session_id, item FROM library_proposals "
            f"WHERE delivered_at IS NULL AND id IN ({marks}) ORDER BY created_at, id",
            tuple(proposal_ids),
        ) as cursor:
            rows = await cursor.fetchall()
        return [{"id": row[0], "session_id": row[1], "item": row[2]} for row in rows]

    async def deliver_library_decision(
        self,
        proposal_id: str,
        *,
        session_id: str,
        decision: str,
        version: int | None,
        comment: str,
        decided_at: str,
        content: str,
        blocks: list,
        channel: str,
    ) -> tuple[int, str, bool] | None:
        """Add the decision message to the transcript of ``session_id`` and
        mark the proposal delivered, in one transaction.

        The message is an assistant row with no actor (Nerve writes it), keyed
        on the proposal id, with the time format of the other message rows
        (``CURRENT_TIMESTAMP``), so that the history keeps the order of the
        transcript. When the row exists already (a delivery that stopped
        before its mark), the insert adds nothing and the mark completes.
        Returns the message id, its ``created_at`` and whether this call
        added it, or None when Nerve keeps no undelivered proposal with this
        id for that session (nothing is written).
        """
        key = f"{DECISION_MESSAGE_KEY}{proposal_id}"
        now = _now()
        async with self._atomic():
            async with self.db.execute(
                "SELECT 1 FROM library_proposals WHERE id = ? AND session_id = ? AND delivered_at IS NULL",
                (proposal_id, session_id),
            ) as cursor:
                if await cursor.fetchone() is None:
                    return None
            async with self.db.execute(
                """INSERT OR IGNORE INTO messages
                     (session_id, role, content, blocks, channel, external_id, actor_id)
                   VALUES (?, 'assistant', ?, ?, ?, ?, NULL)""",
                (session_id, content, json.dumps(blocks), channel, key),
            ) as cursor:
                added = cursor.rowcount == 1
            if added:
                await self.db.execute(
                    "UPDATE sessions SET updated_at = ?, message_count = COALESCE(message_count, 0) + 1 "
                    "WHERE id = ?",
                    (now, session_id),
                )
            async with self.db.execute(
                "SELECT id, created_at FROM messages WHERE session_id = ? AND external_id = ?",
                (session_id, key),
            ) as cursor:
                message_id, created_at = await cursor.fetchone()
            await self.db.execute(
                """UPDATE library_proposals
                   SET decision = ?, decision_version = ?, decision_comment = ?, decided_at = ?,
                       delivered_at = ?
                   WHERE id = ?""",
                (decision, _text(version), comment, decided_at, now, proposal_id),
            )
        return message_id, created_at, added

    async def pending_library_decisions(self, session_id: str, limit: int) -> tuple[list[dict], int]:
        """The delivered decisions of ``session_id`` that no turn gave to the
        model yet: at most ``limit``, the oldest first, and the number of
        the others. Writes nothing."""
        pending = "WHERE session_id = ? AND delivered_at IS NOT NULL AND seen_at IS NULL"
        async with self.db.execute(
            f"{_SELECT} {pending} ORDER BY decided_at, id LIMIT ?", (session_id, limit),
        ) as cursor:
            rows = _rows(await cursor.fetchall())
        async with self.db.execute(
            f"SELECT COUNT(*) FROM library_proposals {pending}", (session_id,),
        ) as cursor:
            total = (await cursor.fetchone())[0]
        return rows, max(total - len(rows), 0)

    async def mark_library_decisions_seen(self, session_id: str, proposal_ids: list[str]) -> None:
        """Mark the decisions ``proposal_ids`` of ``session_id`` seen: a turn
        that the backend took gave them to the model."""
        if not proposal_ids:
            return
        marks = ",".join("?" * len(proposal_ids))
        await self._write(
            f"UPDATE library_proposals SET seen_at = ? "
            f"WHERE session_id = ? AND delivered_at IS NOT NULL AND seen_at IS NULL AND id IN ({marks})",
            (_now(), session_id, *proposal_ids),
        )

    async def recent_library_proposals(self, limit: int) -> list[dict]:
        """The proposals of this agent, of all sessions, the newest first."""
        async with self.db.execute(
            f"{_SELECT} ORDER BY created_at DESC, id DESC LIMIT ?", (limit,),
        ) as cursor:
            return _rows(await cursor.fetchall())

    async def list_library_proposals(self, session_id: str) -> list[dict]:
        """The proposals of a session, the oldest first."""
        async with self.db.execute(
            f"{_SELECT} WHERE session_id = ? ORDER BY created_at, id", (session_id,),
        ) as cursor:
            return _rows(await cursor.fetchall())

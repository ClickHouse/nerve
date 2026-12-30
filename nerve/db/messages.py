"""Message data access methods."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from nerve.identity import Actor

# The tool calls that the todo and task panels of the web panel read.
_HISTORY_CALL_TOOLS = frozenset(
    {"TodoWrite", "TaskCreate", "TaskUpdate", "TaskList", "TaskGet"}
)


def _has_block(condition: str) -> str:
    """SQL: the ``blocks`` of the ``messages`` row hold a block ``b`` (a JSON
    object, its text in ``b.value``) for which ``condition`` (a constant) is
    true. Blocks that are not a JSON array of objects hold none."""
    return (
        "EXISTS (SELECT 1 FROM json_each("
        "CASE WHEN json_valid(messages.blocks) THEN messages.blocks END) AS b"
        f" WHERE CASE WHEN b.type = 'object' THEN ({condition}) END)"
    )


# A tool call that an import wrote: a row with the import's key in
# external_id (the engine writes no external_id, and a fork copy has
# forkcopy:<id>), a tool_call block and no text block. Its content is the
# tool's name, or the tool's output when the Codex thread import got the
# result before the call.
_IMPORTED_TOOL_CALL_SQL = (
    "messages.external_id IS NOT NULL"
    " AND messages.external_id NOT LIKE 'forkcopy:%'"
    " AND NOT " + _has_block("json_extract(b.value, '$.type') = 'text'")
    + " AND " + _has_block("json_extract(b.value, '$.type') = 'tool_call'")
)


class MessageStore:
    """Mixin providing message CRUD and file snapshot operations."""

    async def add_message(
        self,
        session_id: str,
        role: str,
        content: str,
        channel: str | None = None,
        thinking: str | None = None,
        blocks: list | None = None,
        external_id: str | None = None,
        native_turn_id: str | None = None,
        created_at: str | None = None,
        bump_updated_at: bool = True,
        *,
        actor: Actor | None,
    ) -> int:
        """Insert a message row. ``external_id`` enables idempotent ingest
        from external sources (Codex thread sync, MCP server).

        ``actor`` is the principal whose *input* this row records, and is
        required — keyword-only with no default — so no call site can acquire
        an answer by omission. Pass the person who typed it, the agent's system
        principal for input the instance generated for itself (a cron prompt, a
        scheduled wakeup), or ``None`` for assistant and tool output, whose
        authorship is already represented by ``role``. Causal attribution to
        the principal that prompted output is not stored. ``channel`` is
        transport provenance, never identity.

        ``created_at`` lets external ingesters preserve original Codex
        timestamps. Defaults to ``CURRENT_TIMESTAMP`` for native callers.

        ``bump_updated_at=False`` records the row without moving the
        session's ``updated_at``: the sidebar sorts on that column, and a
        turn nobody asked for (a fired wakeup, a background task settling)
        must not shuffle the list under the user. ``message_count`` still
        advances — the message is real, only the "last activity" clock is
        left alone.
        """
        async with self._atomic():
            return await self._insert_message(
                session_id, role, content, channel=channel, thinking=thinking,
                blocks=blocks, external_id=external_id,
                native_turn_id=native_turn_id, created_at=created_at,
                bump_updated_at=bump_updated_at, actor=actor,
            )

    async def add_messages(self, session_id: str, rows: list[dict]) -> list[int]:
        """Insert several message rows of a session in one transaction: all
        of them or none. Each row has the arguments of :meth:`add_message`
        (``role``, ``content`` and ``actor`` required). Returns the ids."""
        async with self._atomic():
            return [await self._insert_message(session_id, **row) for row in rows]

    async def _insert_message(
        self,
        session_id: str,
        role: str,
        content: str,
        channel: str | None = None,
        thinking: str | None = None,
        blocks: list | None = None,
        external_id: str | None = None,
        native_turn_id: str | None = None,
        created_at: str | None = None,
        bump_updated_at: bool = True,
        *,
        actor: Actor | None,
    ) -> int:
        """The statements of :meth:`add_message`, inside the caller's
        transaction."""
        actor_id = actor.actor_id if actor else None
        if created_at is not None:
            async with self.db.execute(
                """INSERT INTO messages
                     (session_id, role, content, thinking, blocks, channel,
                      external_id, native_turn_id, actor_id, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (session_id, role, content, thinking,
                 json.dumps(blocks) if blocks else None,
                 channel, external_id, native_turn_id, actor_id, created_at),
            ) as cursor:
                msg_id = cursor.lastrowid
        else:
            async with self.db.execute(
                """INSERT INTO messages
                     (session_id, role, content, thinking, blocks, channel,
                      external_id, native_turn_id, actor_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (session_id, role, content, thinking,
                 json.dumps(blocks) if blocks else None,
                 channel, external_id, native_turn_id, actor_id),
            ) as cursor:
                msg_id = cursor.lastrowid
        # Update session timestamp and message counter
        if bump_updated_at:
            now = datetime.now(timezone.utc).isoformat()
            await self.db.execute(
                "UPDATE sessions SET updated_at = ?, message_count = COALESCE(message_count, 0) + 1 WHERE id = ?",
                (now, session_id),
            )
        else:
            await self.db.execute(
                "UPDATE sessions SET message_count = COALESCE(message_count, 0) + 1 WHERE id = ?",
                (session_id,),
            )
        return msg_id

    async def get_native_turn_at_message(
        self, session_id: str, message_id: str | int,
    ) -> str | None:
        """Return the native turn at or immediately before a Nerve message.

        Fork controls may point at the user message that began a turn or the
        assistant message that completed it. Only completed assistant rows
        carry ``native_turn_id``: prefer the first mapped completion at/after
        the selection (the selected user turn), then fall back to the prior
        completion for older/non-turn message shapes.
        """
        try:
            numeric_id = int(message_id)
        except (TypeError, ValueError):
            return None
        async with self.db.execute(
            """SELECT native_turn_id FROM messages
               WHERE session_id = ? AND id >= ?
                 AND native_turn_id IS NOT NULL
               ORDER BY id ASC LIMIT 1""",
            (session_id, numeric_id),
        ) as cursor:
            row = await cursor.fetchone()
        if row:
            return str(row[0])
        async with self.db.execute(
            """SELECT native_turn_id FROM messages
               WHERE session_id = ? AND id <= ?
                 AND native_turn_id IS NOT NULL
               ORDER BY id DESC LIMIT 1""",
            (session_id, numeric_id),
        ) as cursor:
            row = await cursor.fetchone()
        return str(row[0]) if row else None

    async def get_last_native_turn(self, session_id: str) -> str | None:
        """Return the native turn of the session's last completed turn, or
        ``None`` when no message has one."""
        async with self.db.execute(
            """SELECT native_turn_id FROM messages
               WHERE session_id = ? AND native_turn_id IS NOT NULL
               ORDER BY id DESC LIMIT 1""",
            (session_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return str(row[0]) if row else None

    async def copy_messages_to_session(
        self,
        source_session_id: str,
        dest_session_id: str,
        up_to_native_turn_id: str | None = None,
    ) -> int:
        """Copy message rows into a freshly forked session.

        The fork's *native* context is carried by the backend (Claude
        ``--fork-session`` / Codex ``thread/fork``); these copies exist so
        the forked chat *displays* the conversation it remembers. Copies
        keep ``created_at`` (history reads chronologically), ``native_turn_id``
        (so a fork can itself be forked at a copied message — both backends
        preserve entry/turn ids across a fork), and get a synthetic
        ``external_id`` (``forkcopy:<source row id>``) for provenance.

        ``up_to_native_turn_id`` bounds the copy at the assistant row that
        completed that native turn — the same boundary the backend truncates
        the native context at, so display and context never disagree.
        Returns the number of rows copied.

        ``actor_id`` is copied with the rest: a fork displays the same
        conversation, so its copied turns keep the people who actually sent
        them rather than being re-attributed to whoever forked. Who made the
        *fork* is recorded on the new session's ``created_by_actor_id``.
        """
        boundary_id: int | None = None
        if up_to_native_turn_id is not None:
            async with self.db.execute(
                """SELECT id FROM messages
                   WHERE session_id = ? AND native_turn_id = ?
                   ORDER BY id DESC LIMIT 1""",
                (source_session_id, up_to_native_turn_id),
            ) as cursor:
                row = await cursor.fetchone()
            if not row:
                raise ValueError(
                    f"native turn {up_to_native_turn_id!r} not found in "
                    f"session {source_session_id}"
                )
            boundary_id = int(row[0])

        where = "session_id = ?"
        params: list = [dest_session_id, source_session_id]
        if boundary_id is not None:
            where += " AND id <= ?"
            params.append(boundary_id)

        async with self._atomic():
            async with self.db.execute(
                f"""INSERT INTO messages
                      (session_id, role, content, thinking, blocks, channel,
                       external_id, native_turn_id, actor_id, created_at)
                    SELECT ?, role, content, thinking, blocks, channel,
                           'forkcopy:' || id, native_turn_id, actor_id, created_at
                    FROM messages WHERE {where} ORDER BY id ASC""",
                params,
            ) as cursor:
                copied = cursor.rowcount or 0
            if copied:
                await self.db.execute(
                    "UPDATE sessions SET message_count = ? WHERE id = ?",
                    (copied, dest_session_id),
                )
        return copied

    async def get_title_context(self, session_id: str) -> tuple[str, str]:
        """The session's own first user message and last assistant message;
        a fork's copies of its parent's messages are skipped."""
        own = (
            "session_id = ? AND role = ?"
            " AND (external_id IS NULL OR external_id NOT LIKE 'forkcopy:%')"
        )
        texts: list[str] = []
        for role, order in (("user", "ASC"), ("assistant", "DESC")):
            async with self.db.execute(
                f"SELECT content FROM messages WHERE {own} ORDER BY id {order} LIMIT 1",
                (session_id, role),
            ) as cursor:
                row = await cursor.fetchone()
            texts.append((row[0] or "") if row else "")
        return texts[0], texts[1]

    async def add_message_idempotent(
        self,
        session_id: str,
        role: str,
        content: str,
        external_id: str,
        channel: str | None = None,
        thinking: str | None = None,
        blocks: list | None = None,
        created_at: str | None = None,
        *,
        actor: Actor | None,
    ) -> int | None:
        """Insert a message keyed on ``(session_id, external_id)``.

        Returns the new message id, or ``None`` if a row with the same
        ``external_id`` already exists for the session (no-op).

        ``actor`` means what it means on :meth:`add_message` and is required
        the same way. Idempotency makes it write-once: a re-ingested row is
        skipped whole, so nothing can re-attribute a message that already
        exists.

        Relies on the partial unique index added in v028 — callers MUST
        pass a non-empty ``external_id``. Use :meth:`add_message` for
        native inserts where idempotency isn't needed.
        """
        if not external_id:
            raise ValueError("add_message_idempotent requires non-empty external_id")
        actor_id = actor.actor_id if actor else None
        async with self._atomic():
            ts = created_at or datetime.now(timezone.utc).isoformat()
            async with self.db.execute(
                """INSERT OR IGNORE INTO messages
                     (session_id, role, content, thinking, blocks, channel,
                      external_id, actor_id, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (session_id, role, content, thinking,
                 json.dumps(blocks) if blocks else None,
                 channel, external_id, actor_id, ts),
            ) as cursor:
                msg_id = cursor.lastrowid
                # rowcount==0 on IGNORE-skipped insert; lastrowid still
                # holds the previous insert's id, so we can't rely on it.
                if cursor.rowcount == 0:
                    return None
            now = datetime.now(timezone.utc).isoformat()
            await self.db.execute(
                "UPDATE sessions SET updated_at = ?, message_count = COALESCE(message_count, 0) + 1 WHERE id = ?",
                (now, session_id),
            )
        return msg_id

    async def message_exists_by_external_id(
        self, session_id: str, external_id: str,
    ) -> bool:
        """Check if a message with the given external_id already exists.

        Cheaper than attempting an insert when you only need a yes/no.
        """
        async with self.db.execute(
            "SELECT 1 FROM messages WHERE session_id = ? AND external_id = ? LIMIT 1",
            (session_id, external_id),
        ) as cursor:
            row = await cursor.fetchone()
            return row is not None

    async def merge_tool_result_into_call(
        self,
        session_id: str,
        tool_use_id: str,
        result: str | list | dict,
        is_error: bool,
    ) -> int | None:
        """Find the tool_call message for ``tool_use_id`` and attach the
        result + is_error fields to its block.

        The Nerve UI renders tool calls and results in a single combined
        ``tool_call`` block — call inputs + result text live side by side.
        External ingest paths see them as separate Codex events, so the
        ingester needs to fold the second event into the first message.

        Returns the message ``id`` that was updated, or ``None`` if no
        matching tool_call message exists (in which case the caller can
        fall back to inserting a tool-result-only row).
        """
        external_id = f"tool_call:{tool_use_id}"
        async with self.db.execute(
            "SELECT id, blocks FROM messages WHERE session_id = ? AND external_id = ? LIMIT 1",
            (session_id, external_id),
        ) as cursor:
            row = await cursor.fetchone()
        if not row:
            return None
        msg_id, blocks_json = row["id"], row["blocks"]
        if not blocks_json:
            return None
        try:
            blocks = json.loads(blocks_json)
        except (TypeError, json.JSONDecodeError):
            return None
        updated = False
        for b in blocks:
            if not isinstance(b, dict):
                continue
            if b.get("type") == "tool_call" and b.get("tool_use_id") == tool_use_id:
                b["result"] = result
                b["is_error"] = bool(is_error)
                updated = True
                break
        if not updated:
            return None
        await self._write(
            "UPDATE messages SET blocks = ? WHERE id = ?",
            (json.dumps(blocks), msg_id),
        )
        return msg_id

    async def merge_workflow_into_call(
        self,
        session_id: str,
        tool_use_id: str,
        workflow: dict,
    ) -> int | None:
        """Attach a dynamic-workflow progress snapshot to its ``Workflow``
        ``tool_call`` block so it survives reload.

        A workflow runs in the background and can settle *after* the turn
        that launched it was already persisted, so the snapshot is folded
        into the stored block out-of-band (keyed by ``tool_use_id``). Unlike
        :meth:`merge_tool_result_into_call`, normal Nerve turns store every
        block inside a single assistant message with no per-block
        ``external_id`` — so we locate the row by scanning recent messages
        whose ``blocks`` JSON mentions the id.

        Returns the message ``id`` that was updated, or ``None`` if no
        matching tool_call block exists.
        """
        async with self.db.execute(
            "SELECT id, blocks FROM messages "
            "WHERE session_id = ? AND blocks LIKE ? "
            "ORDER BY id DESC LIMIT 10",
            (session_id, f"%{tool_use_id}%"),
        ) as cursor:
            rows = await cursor.fetchall()
        for row in rows:
            blocks_json = row["blocks"]
            if not blocks_json:
                continue
            try:
                blocks = json.loads(blocks_json)
            except (TypeError, json.JSONDecodeError):
                continue
            updated = False
            for b in blocks:
                if not isinstance(b, dict):
                    continue
                if b.get("type") == "tool_call" and b.get("tool_use_id") == tool_use_id:
                    b["workflow"] = workflow
                    updated = True
                    break
            if updated:
                await self._write(
                    "UPDATE messages SET blocks = ? WHERE id = ?",
                    (json.dumps(blocks), row["id"]),
                )
                return row["id"]
        return None

    async def last_message_of_role(
        self, session_id: str, role: str, *, skip_tool_calls: bool = False,
    ) -> dict | None:
        """The message of ``role`` that the session stored last (by message
        ID, not by time) whose content is not empty, or ``None``.

        With ``skip_tool_calls``, a tool call that an import wrote does not
        count: a message with an ``external_id`` (not a fork copy), a tool
        call block and no text block. The content of such a message is the
        name or the output of the tool. Each other message counts, also a
        native message whose content is an error text after a tool call.
        """
        sql = (
            "SELECT * FROM messages WHERE session_id = ? AND role = ?"
            " AND TRIM(COALESCE(content, '')) != ''"
        )
        if skip_tool_calls:
            sql += f" AND NOT ({_IMPORTED_TOOL_CALL_SQL})"
        async with self.db.execute(
            f"{sql} ORDER BY id DESC LIMIT 1", (session_id, role),
        ) as cursor:
            row = await cursor.fetchone()
        return dict(row) if row else None

    async def last_message_id(self, session_id: str) -> int:
        """The ID of the message that the session stored last, or 0 for a
        session with no message (or no session). A message that the session
        stores later has a higher ID."""
        async with self.db.execute(
            "SELECT MAX(id) FROM messages WHERE session_id = ?", (session_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return (row[0] if row else None) or 0

    async def last_message_after(
        self, session_id: str, role: str, after_id: int,
    ) -> dict | None:
        """The message of ``role`` that the session stored last with an ID
        above ``after_id`` (see :meth:`last_message_id`), or ``None``.

        Unlike :meth:`last_message_of_role`, a message with no content
        counts: the caller asks what was written since ``after_id``, and a
        turn that wrote nothing is an answer to that too.
        """
        async with self.db.execute(
            "SELECT * FROM messages WHERE session_id = ? AND role = ? AND id > ? "
            "ORDER BY id DESC LIMIT 1",
            (session_id, role, after_id),
        ) as cursor:
            row = await cursor.fetchone()
        return dict(row) if row else None

    async def messages_between(
        self, session_id: str, after_id: int, before_id: int | None = None,
        *, role: str | None = None, limit: int = 500,
    ) -> list[dict]:
        """The messages of the session with an ID above ``after_id`` and, with
        ``before_id``, below it, oldest first (by ID), at most ``limit``.
        With ``role``, only the messages of that role. ``blocks`` is parsed."""
        where, params = "session_id = ? AND id > ?", [session_id, after_id]
        if before_id is not None:
            where += " AND id < ?"
            params.append(before_id)
        if role is not None:
            where += " AND role = ?"
            params.append(role)
        async with self.db.execute(
            f"SELECT * FROM messages WHERE {where} ORDER BY id LIMIT ?",
            (*params, limit),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("blocks"):
                try:
                    row["blocks"] = json.loads(row["blocks"])
                except (TypeError, ValueError):
                    row["blocks"] = None
        return rows

    async def first_message_id_after(
        self, session_id: str, role: str, after_id: int,
    ) -> int | None:
        """The ID of the first message of ``role`` with an ID above
        ``after_id``, or ``None``."""
        async with self.db.execute(
            "SELECT MIN(id) FROM messages WHERE session_id = ? AND role = ? AND id > ?",
            (session_id, role, after_id),
        ) as cursor:
            row = await cursor.fetchone()
        return row[0] if row and row[0] is not None else None

    async def get_messages(
        self, session_id: str, limit: int = 500, offset: int = 0
    ) -> list[dict]:
        async with self.db.execute(
            "SELECT * FROM (SELECT * FROM messages WHERE session_id = ? ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?) ORDER BY created_at ASC, id ASC",
            (session_id, limit, offset),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("blocks"):
                row["blocks"] = json.loads(row["blocks"])
        return rows

    async def get_message_page(
        self,
        session_id: str,
        *,
        limit: int,
        before: int | None = None,
        max_blocks: int | None = None,
        max_bytes: int | None = None,
    ) -> tuple[list[dict], bool]:
        """The newest messages of a session that fit in a budget, oldest first.

        The order is ``(created_at, id)``, as in :meth:`get_messages`.
        ``before`` is a message id: the page then holds only the messages
        that come before that message. A ``before`` id that is not a message
        of this session gives an empty page.

        The page holds at most ``limit`` messages, ``max_blocks`` blocks
        (a message counts as at least one block) and ``max_bytes`` bytes of
        stored ``content`` and ``blocks``. The page stops before the first
        message that does not fit, but it always holds one message if the
        session has one.

        Returns the rows and ``has_more``: True when the session has more
        messages before the first row of the page.
        """
        where = "session_id = ?"
        params: list = [session_id]
        if before is not None:
            async with self.db.execute(
                "SELECT created_at FROM messages WHERE id = ? AND session_id = ?",
                (before, session_id),
            ) as cursor:
                cursor_row = await cursor.fetchone()
            if cursor_row is None:
                return [], False
            where += " AND (created_at, id) < (?, ?)"
            params += [cursor_row["created_at"], before]

        # Measure the rows first, so that the large values of a row that
        # does not fit are never read into Python.
        limit = max(1, limit)
        chosen: list = []
        has_more = False
        blocks = size = 0
        async with self.db.execute(
            f"""SELECT id, created_at,
                       COALESCE(json_array_length(NULLIF(blocks, '')), 0) AS n_blocks,
                       COALESCE(length(CAST(blocks AS BLOB)), 0)
                         + COALESCE(length(CAST(content AS BLOB)), 0) AS n_bytes
                FROM messages WHERE {where}
                ORDER BY created_at DESC, id DESC LIMIT ?""",
            (*params, limit + 1),
        ) as cursor:
            async for row in cursor:
                row_blocks = max(1, row["n_blocks"])
                if chosen and (
                    len(chosen) >= limit
                    or (max_blocks is not None and blocks + row_blocks > max_blocks)
                    or (max_bytes is not None and size + row["n_bytes"] > max_bytes)
                ):
                    has_more = True
                    break
                chosen.append(row)
                blocks += row_blocks
                size += row["n_bytes"]
        if not chosen:
            return [], False

        newest, oldest = chosen[0], chosen[-1]
        async with self.db.execute(
            """SELECT * FROM messages
               WHERE session_id = ?
                 AND (created_at, id) >= (?, ?) AND (created_at, id) <= (?, ?)
               ORDER BY created_at ASC, id ASC""",
            (session_id, oldest["created_at"], oldest["id"],
             newest["created_at"], newest["id"]),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("blocks"):
                row["blocks"] = json.loads(row["blocks"])
        return rows, has_more

    async def get_history_calls(
        self,
        session_id: str,
        before: tuple[str, int],
        scope: int = 100,
    ) -> list[dict]:
        """The ``TodoWrite`` and Claude Code task tool calls (``TaskCreate``,
        ``TaskUpdate``, ``TaskList``, ``TaskGet``) of the assistant messages
        that come before the ``(created_at, id)`` position ``before``, oldest
        first. Only the newest ``scope`` messages of the session count.

        The client rebuilds the todo and task panels from these calls when it
        has loaded only a page of the history.
        """
        where = "session_id = ? AND role = 'assistant' AND (created_at, id) < (?, ?)"
        params: list = [session_id, *before]
        async with self.db.execute(
            """SELECT created_at, id FROM messages WHERE session_id = ?
               ORDER BY created_at DESC, id DESC LIMIT 1 OFFSET ?""",
            (session_id, scope - 1),
        ) as cursor:
            floor = await cursor.fetchone()
        if floor is not None:
            where += " AND (created_at, id) >= (?, ?)"
            params += [floor["created_at"], floor["id"]]
        # json.dumps writes the blocks with ": " between a key and its value.
        # The filter only selects the rows to parse; the check below is exact.
        async with self.db.execute(
            f"""SELECT blocks FROM messages
                WHERE {where} AND (blocks LIKE ? OR blocks LIKE ?)
                ORDER BY created_at ASC, id ASC""",
            (*params, '%"tool": "TodoWrite"%', '%"tool": "Task%'),
        ) as cursor:
            rows = [row["blocks"] async for row in cursor]
        calls: list[dict] = []
        for blocks_json in rows:
            for block in json.loads(blocks_json):
                if (
                    isinstance(block, dict)
                    and block.get("type") == "tool_call"
                    and block.get("tool") in _HISTORY_CALL_TOOLS
                ):
                    calls.append(block)
        return calls

    # --- File snapshot operations ---

    async def save_file_snapshot(
        self, session_id: str, file_path: str, content: str | None,
    ) -> None:
        """Save original file content before agent modification.

        Uses INSERT OR IGNORE so only the first touch per session+file is stored.
        """
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            """INSERT OR IGNORE INTO session_file_snapshots
               (session_id, file_path, original_content, created_at)
               VALUES (?, ?, ?, ?)""",
            (session_id, file_path, content, now),
        )

    async def get_file_snapshot(
        self, session_id: str, file_path: str,
    ) -> dict | None:
        """Retrieve original file snapshot for a specific file."""
        async with self.db.execute(
            "SELECT * FROM session_file_snapshots WHERE session_id = ? AND file_path = ?",
            (session_id, file_path),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def get_session_snapshots(self, session_id: str) -> list[dict]:
        """Get all file snapshots for a session."""
        async with self.db.execute(
            "SELECT session_id, file_path, created_at FROM session_file_snapshots "
            "WHERE session_id = ? ORDER BY created_at ASC",
            (session_id,),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def delete_session_snapshots(self, session_id: str) -> None:
        """Delete all file snapshots for a session."""
        await self._write(
            "DELETE FROM session_file_snapshots WHERE session_id = ?",
            (session_id,),
        )

    async def count_messages(self, session_id: str) -> int:
        async with self.db.execute(
            "SELECT COUNT(*) FROM messages WHERE session_id = ?", (session_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

    async def get_last_user_message_time(self) -> str | None:
        """Get the timestamp of the most recent user message across non-system sessions."""
        async with self.db.execute(
            """SELECT MAX(m.created_at) FROM messages m
               JOIN sessions s ON m.session_id = s.id
               WHERE m.role = 'user'
               AND s.id NOT LIKE 'cron:%'
               AND s.id NOT LIKE 'hb:%'
               AND s.id NOT LIKE 'hook:%'""",
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row and row[0] else None

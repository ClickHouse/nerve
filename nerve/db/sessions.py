"""Session data access methods."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from nerve.agent.context_window import METADATA_KEY as CONTEXT_WINDOW_METADATA_KEY
from nerve.agent.context_window import context_window_from_metadata
from nerve.agent.effort import METADATA_KEY as EFFORT_METADATA_KEY
from nerve.agent.effort import effort_from_metadata
from nerve.agent.mcp_selection import METADATA_KEY as MCP_SELECTION_KEY
from nerve.agent.mcp_selection import McpSelection, selection_from_metadata
from nerve.identity import (
    CAUSE_FROM_ACTOR,
    UNATTRIBUTED,
    Actor,
    Attribution,
    CauseArg,
    resolve_cause,
)
from nerve.session_origin import Origin

# Sources the sidebar treats as "system" (machine-driven); everything else is a conversation by exclusion, so a new source shows up in the feed by default.
SYSTEM_SOURCES = ("cron", "hook")
_SYSTEM_SQL = "('" + "', '".join(SYSTEM_SOURCES) + "')"
# The source of the sessions that the agent's session tools start.
SPAWNED_SOURCE = "agent"

# The groups of the session cap (see :meth:`SessionStore.count_active_sessions`),
# by the SQL that selects each one.
CAP_GROUPS = {
    "conversations": f"source NOT IN {_SYSTEM_SQL} AND source != '{SPAWNED_SOURCE}'",
    "system": f"source IN {_SYSTEM_SQL}",
    "spawned": f"source = '{SPAWNED_SOURCE}'",
}

# Session fields whose change :meth:`SessionStore.change_session_fields`
# records as a session event, with the event type and the details key of the
# new value. ``starred`` records ``starred`` or ``unstarred`` instead.
_TRACKED_FIELDS: dict[str, tuple[str, str]] = {
    "title": ("title_changed", "title"),
    "model": ("model_changed", "model"),
    "parent_session_id": ("parent_changed", "parent_session_id"),
}

# The name of a session's creator: the display name, else the login name of
# the account (as the web UI labels an actor), else NULL.
_CREATOR_NAME_SQL = (
    "COALESCE(NULLIF(TRIM(r.display_name), ''), NULLIF(TRIM(a.username), ''))"
)
# The messages that a search of the session text reads.
_SEARCHED_ROLES_SQL = "('user', 'assistant')"


def _contains_pattern(text: str) -> str:
    """A ``LIKE`` pattern, for ``ESCAPE '\\'``, of a value that contains
    ``text``: no character of ``text`` is a wildcard."""
    escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


_SESSION_EVENT_SQL = (
    "INSERT INTO session_events"
    " (session_id, event_type, details, actor_id, caused_by_actor_id, created_at)"
    " VALUES (?, ?, ?, ?, ?, ?)"
)


def _session_event_params(
    session_id: str, event_type: str, details: dict | None,
    attribution: Attribution,
) -> tuple:
    return (
        session_id, event_type, json.dumps(details) if details else None,
        attribution.actor_id, attribution.caused_by_actor_id,
        datetime.now(timezone.utc).isoformat(),
    )


class SessionStore:
    """Mixin providing session CRUD and lifecycle operations."""

    async def create_session(
        self,
        session_id: str,
        title: str | None = None,
        source: str = "web",
        metadata: dict | None = None,
        status: str = "created",
        parent_session_id: str | None = None,
        forked_from_message: str | None = None,
        backend: str = "claude",
        model: str | None = None,
        cwd: str | None = None,
        *,
        actor: Actor | None,
        cause: CauseArg = CAUSE_FROM_ACTOR,
        created_event: Attribution | None = None,
        origin: Origin | None = None,
        fork_source_native_id: str | None = None,
        fork_source_turn_id: str | None = None,
    ) -> dict:
        """Insert a session row, recording who caused it to exist.

        ``actor`` is required — keyword-only and with no default — so that
        every call site has to answer the question rather than inherit an
        answer. Pass the request's actor for something a person asked for, the
        agent's system principal (``Database.system_actor``) for the
        sessions the instance mints for itself, and ``None`` where attribution
        is unavailable. ``source`` is transport provenance, never identity.

        ``cause`` is the session's cause (``caused_by_actor_id``): the
        principal on whose behalf all agent work in the session runs. The
        default is the actor. Pass it when they differ, for example ``None``
        for a session that the system actor creates for input from an unknown
        person.

        The ``OR IGNORE`` insert makes creator and cause attribution
        write-once; re-resolving an existing session cannot replace them.

        Returns the **stored** row, not the arguments. The distinction only
        shows up when the insert was ignored — a same-id race, or a short-id
        collision — and there it is the difference between the caller being
        told who owns the session and being told who asked to. Everything the
        old shape returned is a column, so the row is a superset of it.

        With ``created_event``, the same transaction appends the ``created``
        session event with that attribution, only when this call's insert
        made the row. Of two callers that create one ID at the same time,
        only the one that the row names is recorded.

        ``origin`` is the session's trigger and origin details
        (:mod:`nerve.session_origin`), written once like the attribution.
        Without it, both columns stay NULL, as in a row from before the
        columns existed, and a reader derives the origin.

        ``fork_source_native_id`` and ``fork_source_turn_id`` are the native
        conversation and turn that a fork branches from (migration v072).
        """
        now = datetime.now(timezone.utc).isoformat()
        created_by = actor.actor_id if actor else None
        caused_by = resolve_cause(actor, cause)
        trigger = origin.trigger if origin else None
        origin_detail = origin.detail_json() if origin else None
        async with self._atomic():
            cursor = await self.db.execute(
                """INSERT OR IGNORE INTO sessions
                   (id, title, source, metadata, status, parent_session_id,
                    forked_from_message, backend, model, cwd, created_by_actor_id,
                    caused_by_actor_id, trigger, origin_detail,
                    fork_source_native_id, fork_source_turn_id,
                    created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (session_id, title or session_id, source,
                 json.dumps(metadata or {}), status,
                 parent_session_id, forked_from_message, backend, model, cwd,
                 created_by, caused_by, trigger, origin_detail,
                 fork_source_native_id, fork_source_turn_id, now, now),
            )
            inserted = cursor.rowcount == 1
            await cursor.close()
            if inserted and created_event is not None:
                await self.db.execute(
                    _SESSION_EVENT_SQL,
                    _session_event_params(
                        session_id, "created",
                        {"source": source, "parent": parent_session_id},
                        created_event,
                    ),
                )
        stored = await self.get_session(session_id)
        if stored is not None:
            return stored
        # Unreachable while the insert above succeeded; a row deleted between
        # the two statements should not turn session creation into a None.
        return {
            "id": session_id, "title": title or session_id,
            "source": source, "status": status,
            "parent_session_id": parent_session_id,
            "backend": backend, "model": model, "cwd": cwd,
            "created_by_actor_id": created_by,
            "caused_by_actor_id": caused_by,
            "trigger": trigger,
            "origin_detail": origin_detail,
        }

    async def set_session_origin(self, session_id: str, origin: Origin) -> bool:
        """Replace the origin of a session that has no messages yet.

        For a session that a person creates first and then gives its first
        message in a different way ("Run later"). A session with messages
        keeps its origin. Returns ``True`` when the row changed.
        """
        result = await self._write(
            "UPDATE sessions SET trigger = ?, origin_detail = ?"
            " WHERE id = ? AND COALESCE(message_count, 0) = 0",
            (origin.trigger, origin.detail_json(), session_id),
        )
        return result.rowcount == 1

    async def channel_keys_for_sessions(self, session_ids: list[str]) -> dict[str, str]:
        """The mapped channel key of each session that has one.

        ``channel_sessions`` maps each channel to its latest session, so an
        older session of the channel has no entry. A session with more than
        one mapped channel gives one of them.
        """
        if not session_ids:
            return {}
        placeholders = ",".join("?" for _ in session_ids)
        async with self.db.execute(
            f"SELECT session_id, channel_key FROM channel_sessions"
            f" WHERE session_id IN ({placeholders})",
            tuple(session_ids),
        ) as cursor:
            return {row[0]: row[1] async for row in cursor}

    async def get_session(self, session_id: str) -> dict | None:
        async with self.db.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)) as cursor:
            row = await cursor.fetchone()
        if not row:
            return None
        session = dict(row)
        # A row that another connection wrote after connect() is known from
        # its first read on.
        self._session_causes[session_id] = session.get("caused_by_actor_id")
        return session

    async def _cache_session_causes(self) -> None:
        """Load the stored cause of every session. Called by ``connect()``."""
        async with self.db.execute(
            "SELECT id, caused_by_actor_id FROM sessions"
        ) as cursor:
            self._session_causes = {row[0]: row[1] async for row in cursor}

    def session_cause(self, session_id: str) -> str | None:
        """The stored cause of a session: who all agent work in it runs for.

        Read from memory, without a query: the value is loaded for every
        session at connect, and ``create_session`` and ``get_session`` keep it
        for the rows they write and read. It never changes. ``None`` is a
        stored NULL (no known cause) or a session that this connection does
        not know: one that does not exist, or that another connection created
        and this one has not read yet.
        """
        return self._session_causes.get(session_id)

    async def list_sessions(
        self, limit: int = 50, include_archived: bool = False,
    ) -> list[dict]:
        """List sessions, most recently updated first.

        Starred sessions are always included regardless of ``limit``;
        the limit only bounds the non-starred ones.
        """
        if include_archived:
            query = (
                "SELECT * FROM sessions"
                " WHERE starred = 1"
                "    OR id IN (SELECT id FROM sessions WHERE starred = 0"
                "              ORDER BY updated_at DESC LIMIT ?)"
                " ORDER BY updated_at DESC"
            )
        else:
            query = (
                "SELECT * FROM sessions"
                " WHERE (starred = 1 AND status != 'archived')"
                "    OR id IN (SELECT id FROM sessions"
                "              WHERE starred = 0 AND status != 'archived'"
                "              ORDER BY updated_at DESC LIMIT ?)"
                " ORDER BY updated_at DESC"
            )
        async with self._read(query, (limit,)) as cursor:
            return [dict(row) async for row in cursor]

    async def list_interactive_sessions(
        self,
        limit: int,
        offset: int = 0,
        sources: tuple[str, ...] = ("telegram", "web"),
        current_id: str | None = None,
    ) -> list[dict]:
        """Page through switchable sessions for a channel's /sessions keyboard.

        Returns non-archived sessions whose source is interactive (``sources``,
        default telegram + web) and which have at least one message, ordered so
        the switcher stays useful:

          1. the current session (``current_id``) first, so you can always see
             where you are however the rest is sorted;
          2. then starred (kept-alive) sessions — they exist precisely to
             survive going idle, so recency must not bury them;
          3. then everything else, most recently updated first.

        Filtering source and non-emptiness in SQL — rather than post-filtering a
        plain recency fetch — is what stops constantly-updating cron/automation
        sessions from filling the window and starving the interactive rows a
        human actually switches between. Paginate with ``limit``/``offset``;
        fetch ``page_size + 1`` to learn whether a further page exists.
        """
        if not sources:
            return []
        placeholders = ",".join("?" for _ in sources)
        query = (
            f"SELECT * FROM sessions AS s "
            f"WHERE s.status != 'archived' "
            f"AND s.source IN ({placeholders}) "
            f"AND EXISTS (SELECT 1 FROM messages AS m WHERE m.session_id = s.id) "
            f"ORDER BY (s.id = ?) DESC, COALESCE(s.starred, 0) DESC, "
            f"s.updated_at DESC "
            f"LIMIT ? OFFSET ?"
        )
        params = (*sources, current_id or "", limit, offset)
        async with self._read(query, params) as cursor:
            return [dict(row) async for row in cursor]

    async def count_sessions(self, include_archived: bool = False) -> int:
        """Count sessions without loading them. Used by diagnostics."""
        if include_archived:
            sql = "SELECT COUNT(*) FROM sessions"
            params: tuple = ()
        else:
            sql = "SELECT COUNT(*) FROM sessions WHERE status != 'archived'"
            params = ()
        async with self._read(sql, params) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

    async def _page(self, sql: str, params: tuple, limit: int | None, offset: int) -> list[dict]:
        """Run a sidebar list query with an optional page window (``limit=None`` = unbounded, LIMIT/OFFSET omitted)."""
        if limit is None:
            async with self._read(sql, params) as cursor:
                return [dict(row) async for row in cursor]
        async with self._read(
            f"{sql} LIMIT ? OFFSET ?", (*params, limit, max(0, offset)),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def _count(self, where: str) -> int:
        async with self._read(f"SELECT COUNT(*) FROM sessions WHERE {where}") as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

    async def list_starred_sessions(self) -> list[dict]:
        """Every non-archived starred session, newest first — NEVER truncated (off-budget for the page size, any source)."""
        return await self._page(
            "SELECT * FROM sessions WHERE starred = 1 AND status != 'archived'"
            " ORDER BY updated_at DESC", (), None, 0,
        )

    async def list_conversation_sessions(
        self, limit: int | None = None, offset: int = 0,
    ) -> list[dict]:
        """Main sidebar feed page: non-archived, non-system, non-starred (window applied after excluding system sources)."""
        return await self._page(
            "SELECT * FROM sessions"
            f" WHERE status != 'archived' AND starred = 0 AND source NOT IN {_SYSTEM_SQL}"
            " ORDER BY updated_at DESC", (), limit, offset,
        )

    async def count_conversation_sessions(self) -> int:
        """Pageable conversations (drives the feed's has_more)."""
        return await self._count(
            f"status != 'archived' AND starred = 0 AND source NOT IN {_SYSTEM_SQL}",
        )

    async def list_archived_sessions(
        self, limit: int | None = None, offset: int = 0,
    ) -> list[dict]:
        """Archived sessions page, most recently archived first — lazily fetched when the sidebar Archived group is expanded."""
        return await self._page(
            f"SELECT * FROM sessions WHERE status = 'archived' AND source NOT IN {_SYSTEM_SQL}"
            " ORDER BY archived_at DESC", (), limit, offset,
        )

    async def count_archived_sessions(self) -> int:
        """Count archived conversation sessions (drives the collapsed badge + has_more)."""
        return await self._count(f"status = 'archived' AND source NOT IN {_SYSTEM_SQL}")

    async def list_system_sessions(
        self, limit: int | None = None, offset: int = 0,
    ) -> list[dict]:
        """System sessions page (cron/hook), newest first — lazily fetched when the sidebar System group is expanded (starred rows excluded)."""
        return await self._page(
            "SELECT * FROM sessions"
            f" WHERE status != 'archived' AND starred = 0 AND source IN {_SYSTEM_SQL}"
            " ORDER BY updated_at DESC", (), limit, offset,
        )

    async def count_system_sessions(self) -> int:
        """Count pageable system sessions (drives the badge + has_more)."""
        return await self._count(
            f"status != 'archived' AND starred = 0 AND source IN {_SYSTEM_SQL}",
        )

    async def list_unarchived_sessions(self, session_ids: list[str]) -> list[dict]:
        """The non-archived sessions among ``session_ids``, any source."""
        if not session_ids:
            return []
        placeholders = ", ".join("?" for _ in session_ids)
        return await self._page(
            f"SELECT * FROM sessions WHERE id IN ({placeholders}) AND status != 'archived'",
            tuple(session_ids), None, 0,
        )

    async def search_sessions(self, query: str, limit: int = 100) -> list[dict]:
        """Search sessions by title (LIKE match), across all non-archived sessions."""
        sql = (
            "SELECT * FROM sessions "
            "WHERE title LIKE ? AND status != 'archived' "
            "ORDER BY updated_at DESC LIMIT ?"
        )
        async with self._read(sql, (f"%{query}%", limit)) as cursor:
            return [dict(row) async for row in cursor]

    async def find_sessions(
        self, query: str | None, *, include_archived: bool, limit: int,
        excerpt_chars: int,
    ) -> tuple[list[dict], bool]:
        """The sessions of the session list that match ``query``, the most
        recently updated first, for the session search of a person's MCP
        client.

        Each session counts, of each source (also cron, workflow and hook
        sessions); an archived one only with ``include_archived``. Without
        ``query``, each session matches. With it, a session matches when its
        title contains ``query``, or the ``content`` of one of its ``user`` or
        ``assistant`` messages does. Both compare as SQLite ``LIKE`` does:
        A-Z and a-z are equal, other letters are not, and no character of
        ``query`` is a wildcard.

        Each row has the columns of the session and these keys:

        * ``created_by_name``: the display name of the creator, else its
          login name, else ``None``.
        * ``match``: ``None`` without ``query``. Else ``title`` when the title
          matches, and ``message`` when only a message matches.
        * ``excerpt``: for ``message``, at most ``excerpt_chars`` characters
          of the newest matching message (in the order of the transcript:
          ``created_at``, then message ID) around its first match. Else
          ``None``.

        Returns at most ``limit`` rows, and ``True`` when more sessions match.
        """
        select = ["s.*", f"{_CREATOR_NAME_SQL} AS created_by_name"]
        where = [] if include_archived else ["s.status != 'archived'"]
        params: list = []
        pattern = None if query is None else _contains_pattern(query)
        if pattern is not None:
            select.append("s.title LIKE ? ESCAPE '\\' AS title_match")
            # EXISTS stops at the first matching message of a session.
            where.append(
                "(s.title LIKE ? ESCAPE '\\' OR EXISTS (SELECT 1 FROM messages m"
                f" WHERE m.session_id = s.id AND m.role IN {_SEARCHED_ROLES_SQL}"
                " AND m.content LIKE ? ESCAPE '\\'))"
            )
            params += [pattern] * 3
        sql = (
            f"SELECT {', '.join(select)} FROM sessions s"
            " LEFT JOIN actor_refs r ON r.id = s.created_by_actor_id"
            " LEFT JOIN accounts a ON a.actor_id = s.created_by_actor_id"
        )
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY s.updated_at DESC, s.rowid DESC LIMIT ?"
        async with self._read(sql, (*params, limit + 1)) as cursor:
            rows = [dict(row) async for row in cursor]
        truncated = len(rows) > limit
        rows = rows[:limit]

        excerpts: dict[str, str] = {}
        in_messages = [] if pattern is None else [r["id"] for r in rows if not r["title_match"]]
        if in_messages:
            # The window starts this many characters before the match, and
            # moves back from the end of the message to stay full.
            lead = max(0, (excerpt_chars - len(query)) // 2)
            placeholders = ", ".join("?" for _ in in_messages)
            # lower() folds A-Z only, as LIKE does, and keeps the length of
            # the text: hit is the position of the match in content. The
            # newest message is the last one in the order of the transcript
            # (created_at, id), as get_message_page reads it.
            async with self._read(
                "SELECT session_id,"
                " substr(content, MAX(1, MIN(hit - ?, size - ? + 1)), ?) AS excerpt"
                " FROM (SELECT session_id, content,"
                "       instr(lower(content), lower(?)) AS hit, length(content) AS size"
                "       FROM messages WHERE id IN ("
                "         SELECT (SELECT m.id FROM messages m"
                "                 WHERE m.session_id = s.id"
                f"                  AND m.role IN {_SEARCHED_ROLES_SQL}"
                "                   AND m.content LIKE ? ESCAPE '\\'"
                "                 ORDER BY m.created_at DESC, m.id DESC LIMIT 1)"
                f"        FROM sessions s WHERE s.id IN ({placeholders})))",
                (lead, excerpt_chars, excerpt_chars, query, pattern, *in_messages),
            ) as cursor:
                excerpts = {row["session_id"]: row["excerpt"] async for row in cursor}

        for row in rows:
            match = None
            if pattern is not None:
                match = "title" if row["title_match"] else "message"
            row.pop("title_match", None)
            row["match"] = match
            row["excerpt"] = excerpts.get(row["id"], "") if match == "message" else None
        return rows, truncated

    async def touch_session(self, session_id: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            "UPDATE sessions SET updated_at = ? WHERE id = ?", (now, session_id)
        )

    async def update_session_title(
        self, session_id: str, title: str, *,
        attribution: Attribution = UNATTRIBUTED, reason: str | None = None,
        source: str | None = None,
        only_from: tuple[str | None, ...] | None = None,
    ) -> bool:
        """Set the title and record a ``title_changed`` event when it changes.

        ``source`` is stored as ``title_source`` (migration v070) when given.
        With ``only_from``, nothing is written unless the stored
        ``title_source`` is one of these. Returns whether the title was
        written. See :meth:`change_session_fields` for ``attribution`` and
        ``reason``.
        """
        fields: dict = {"title": title}
        if source is not None:
            fields["title_source"] = source
        written = await self.change_session_fields(
            session_id, fields, attribution=attribution, reason=reason,
            only_from=None if only_from is None else {"title_source": only_from},
        )
        return written is not None

    async def recent_manual_titles(self, limit: int) -> list[str]:
        """The titles people gave their sessions, newest session first."""
        async with self.db.execute(
            "SELECT title FROM sessions WHERE title_source = 'manual'"
            " ORDER BY created_at DESC LIMIT ?",
            (limit,),
        ) as cursor:
            return [row[0] for row in await cursor.fetchall() if row[0]]

    async def delete_session(
        self, session_id: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Delete a session with its events, messages and other rows.

        The delete also removes the session's events, so it is recorded in
        ``session_deletions`` (the last title, the time, ``attribution``), in
        the same transaction. A later delete of a session with the same ID
        replaces that row. Returns ``False`` when no session row existed; then
        nothing is recorded.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT title FROM sessions WHERE id = ?", (session_id,),
            ) as cursor:
                row = await cursor.fetchone()
            await self.db.execute("DELETE FROM session_file_snapshots WHERE session_id = ?", (session_id,))
            # Agent transcript items before their records (their foreign
            # key); the cascade is a second line of defence.
            await self.db.execute("DELETE FROM session_agent_events WHERE session_id = ?", (session_id,))
            await self.db.execute("DELETE FROM session_agents WHERE session_id = ?", (session_id,))
            await self.db.execute("DELETE FROM session_events WHERE session_id = ?", (session_id,))
            await self.db.execute("DELETE FROM session_usage WHERE session_id = ?", (session_id,))
            await self.db.execute("DELETE FROM channel_sessions WHERE session_id = ?", (session_id,))
            # What the session's widgets saved goes with it.
            await self.db.execute("DELETE FROM widget_states WHERE session_id = ?", (session_id,))
            # The proposals of the session to the skills library: their
            # decisions go into this session only.
            await self.db.execute("DELETE FROM library_proposals WHERE session_id = ?", (session_id,))
            # The records of the session's shares. The artifacts stay on the
            # platform until a person unpublishes them or they expire.
            await self.db.execute("DELETE FROM chat_shares WHERE session_id = ?", (session_id,))
            await self.db.execute("DELETE FROM messages WHERE session_id = ?", (session_id,))
            await self.db.execute("DELETE FROM sessions WHERE id = ?", (session_id,))
            if row is not None:
                await self.db.execute(
                    """INSERT INTO session_deletions
                           (session_id, title, deleted_at, actor_id, caused_by_actor_id)
                       VALUES (?, ?, ?, ?, ?)
                       ON CONFLICT(session_id) DO UPDATE SET
                           title = excluded.title,
                           deleted_at = excluded.deleted_at,
                           actor_id = excluded.actor_id,
                           caused_by_actor_id = excluded.caused_by_actor_id""",
                    (
                        session_id, row[0], datetime.now(timezone.utc).isoformat(),
                        attribution.actor_id, attribution.caused_by_actor_id,
                    ),
                )
        self._session_causes.pop(session_id, None)
        return row is not None

    async def get_session_deletion(self, session_id: str) -> dict | None:
        """The record of the last delete of ``session_id``, or ``None``."""
        async with self.db.execute(
            "SELECT * FROM session_deletions WHERE session_id = ?", (session_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def session_ids_with_prefix(self, prefix: str) -> list[str]:
        """The IDs that start with ``prefix`` (not empty): of the sessions,
        and of the deleted sessions that ``session_deletions`` records.

        A range of the primary keys, so that no character of the prefix is
        a wildcard."""
        upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        async with self.db.execute(
            "SELECT id FROM sessions WHERE id >= ? AND id < ?"
            " UNION SELECT session_id FROM session_deletions"
            " WHERE session_id >= ? AND session_id < ?",
            (prefix, upper, prefix, upper),
        ) as cursor:
            return [row[0] async for row in cursor]

    async def sessions_with_prefix(self, prefix: str) -> list[dict]:
        """The ``id``, ``status`` and ``created_by_actor_id`` of the sessions
        whose ID starts with ``prefix`` (not empty). A range of the primary
        keys, as :meth:`session_ids_with_prefix`."""
        upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        async with self.db.execute(
            "SELECT id, status, created_by_actor_id FROM sessions WHERE id >= ? AND id < ?",
            (prefix, upper),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def closed_session_reason(self, session_id: str) -> str | None:
        """``archived`` for an archived session, ``deleted`` for an id that
        has no row and a ``session_deletions`` record, else ``None``."""
        session = await self.get_session(session_id)
        if session is not None:
            return "archived" if session.get("status") == "archived" else None
        if await self.get_session_deletion(session_id) is not None:
            return "deleted"
        return None

    async def update_session_metadata(self, session_id: str, metadata: dict) -> None:
        """Update the metadata JSON for a session.

        Also syncs dedicated columns (sdk_session_id, connected_at) for
        backward compatibility with callers that still use the metadata blob.
        Both updates run in one transaction (the column sync is inlined —
        calling :meth:`update_session_fields` here would deadlock on the
        non-reentrant write lock).

        The session's effort pick (``metadata["effort"]``) is not this
        method's to change: :meth:`set_session_effort` owns it. The stored
        value is kept whatever ``metadata`` says, so a caller that read the
        metadata before an effort change and writes its copy back afterwards
        cannot undo the change. The same holds for the session's context
        window pick (``metadata["context_window"]``,
        :meth:`set_session_context_window`), and for what limits its MCP
        servers and tools (:meth:`set_session_tool_access`): a stale copy must
        not lift a limit.
        """
        col_sync: dict[str, str | None] = {}
        if "sdk_session_id" in metadata:
            col_sync["sdk_session_id"] = metadata["sdk_session_id"]
        if "connected_at" in metadata:
            col_sync["connected_at"] = metadata["connected_at"]
        built = self._build_session_fields_update(session_id, col_sync)
        async with self._atomic():
            async with self.db.execute(
                "SELECT metadata FROM sessions WHERE id = ?", (session_id,),
            ) as cursor:
                row = await cursor.fetchone()
            stored = row["metadata"] if row else None
            stored_effort = effort_from_metadata(stored)
            stored_window = context_window_from_metadata(stored)
            out = {
                k: v for k, v in metadata.items()
                if k not in (
                    EFFORT_METADATA_KEY, CONTEXT_WINDOW_METADATA_KEY, MCP_SELECTION_KEY,
                )
            }
            # As it is stored, also when it cannot be read: that is a limit too.
            try:
                stored_meta = json.loads(stored or "{}")
            except (TypeError, ValueError):
                stored_meta = {}
            if isinstance(stored_meta, dict) and MCP_SELECTION_KEY in stored_meta:
                out[MCP_SELECTION_KEY] = stored_meta[MCP_SELECTION_KEY]
            if stored_effort is not None:
                out[EFFORT_METADATA_KEY] = stored_effort
            if stored_window is not None:
                out[CONTEXT_WINDOW_METADATA_KEY] = stored_window
            await self.db.execute(
                "UPDATE sessions SET metadata = ? WHERE id = ?",
                (json.dumps(out), session_id),
            )
            if built is not None:
                await self.db.execute(*built)

    async def session_ids_with_metadata_flag(self, key: str) -> list[str]:
        """Ids of the sessions whose metadata holds ``key`` set to ``true``.

        ``LIKE`` narrows the rows and the JSON decides, so a row with
        metadata that is not valid JSON is skipped rather than failing the
        query.
        """
        async with self.db.execute(
            "SELECT id, metadata FROM sessions WHERE metadata LIKE ?",
            (f'%"{key}"%',),
        ) as cursor:
            rows = await cursor.fetchall()
        ids: list[str] = []
        for session_id, raw in rows:
            try:
                metadata = json.loads(raw or "{}")
            except (TypeError, ValueError):
                continue
            if isinstance(metadata, dict) and metadata.get(key) is True:
                ids.append(session_id)
        return ids

    @staticmethod
    def _build_session_fields_update(
        session_id: str, fields: dict,
    ) -> tuple[str, tuple] | None:
        """Build the (sql, params) for a whitelisted session-columns UPDATE.

        Returns ``None`` when no allowed field is present. Shared by
        :meth:`update_session_fields` and :meth:`update_session_metadata`.

        Deliberately does NOT touch ``updated_at``: it means "last message
        activity" and is bumped only by the ``add_message*`` methods (and
        the explicit :meth:`touch_session`). Metadata writes — status flips,
        open/switch bookkeeping, star/rename, memorization watermarks — must
        not reorder the session list.
        """
        allowed = {
            "status", "sdk_session_id", "connected_at", "last_activity_at",
            "archived_at", "title", "message_count", "total_cost_usd",
            "parent_session_id", "forked_from_message", "last_memorized_at",
            "starred", "model", "backend", "cwd", "title_source",
            "fork_source_native_id", "fork_source_turn_id",
        }
        set_clauses: list[str] = []
        params: list = []
        for key, value in fields.items():
            if key in allowed:
                set_clauses.append(f"{key} = ?")
                params.append(value)
        if not set_clauses:
            return None
        params.append(session_id)
        return (
            f"UPDATE sessions SET {', '.join(set_clauses)} WHERE id = ?",
            tuple(params),
        )

    async def update_session_fields(self, session_id: str, fields: dict) -> None:
        """Update specific session columns atomically. Merges, doesn't replace."""
        built = self._build_session_fields_update(session_id, fields)
        if built is None:
            return
        await self._write(*built)

    async def update_unarchived_session_fields(
        self, session_id: str, fields: dict,
    ) -> bool:
        """Like :meth:`update_session_fields`, but only for a session that is
        not archived.

        The runtime's status writes use it, so that only unarchive takes a
        session out of ``archived``. Returns ``True`` when a row was written,
        ``False`` for an archived or missing session.
        """
        built = self._build_session_fields_update(session_id, fields)
        if built is None:
            return False
        sql, params = built
        result = await self._write(f"{sql} AND status != 'archived'", params)
        return (result.rowcount or 0) > 0

    async def change_session_fields(
        self,
        session_id: str,
        fields: dict,
        *,
        attribution: Attribution = UNATTRIBUTED,
        reason: str | None = None,
        only_from: dict[str, tuple] | None = None,
    ) -> list[str] | None:
        """Write session fields and record each tracked change as an event.

        Like :meth:`update_session_fields`. In the same transaction, each
        tracked field (``title``, ``starred``, ``model``,
        ``parent_session_id``) whose stored value differs from the new value
        gets one session event with ``attribution``: ``title_changed``,
        ``starred`` or ``unstarred``, ``model_changed``, ``parent_changed``.
        The details hold the new and the ``previous`` value, and ``reason``
        when it is set (for example ``generated`` for a title that the agent
        made). A field that keeps its value records nothing.

        ``only_from`` maps columns to the values they must hold for the write
        to happen.

        Returns the event types written, in the order of ``fields``, or
        ``None`` when nothing was written: no such session, or ``only_from``
        did not hold.
        """
        built = self._build_session_fields_update(session_id, fields)
        if built is None:
            return []
        written: list[str] = []
        async with self._atomic():
            async with self.db.execute(
                "SELECT * FROM sessions WHERE id = ?", (session_id,),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None:
                return None
            before = dict(row)
            if only_from and any(
                before.get(column) not in allowed
                for column, allowed in only_from.items()
            ):
                return None
            await self.db.execute(*built)
            for field, value in fields.items():
                previous = before.get(field)
                if field == "starred":
                    if bool(previous) == bool(value):
                        continue
                    event_type = "starred" if value else "unstarred"
                    details: dict = {}
                elif field in _TRACKED_FIELDS:
                    if previous == value:
                        continue
                    event_type, key = _TRACKED_FIELDS[field]
                    details = {key: value, "previous": previous}
                else:
                    continue
                if reason:
                    details["reason"] = reason
                await self.db.execute(
                    _SESSION_EVENT_SQL,
                    _session_event_params(session_id, event_type, details, attribution),
                )
                written.append(event_type)
        return written

    async def set_session_effort(
        self,
        session_id: str,
        effort: str | None,
        *,
        attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Set the session's effort pick, or clear it with ``None`` (Default).

        The only writer of ``metadata["effort"]`` (``update_session_metadata``
        keeps the stored value). ``effort`` must already be a valid level or
        ``None`` (see :func:`nerve.agent.effort.normalize_effort`). In the
        same transaction a change records an ``effort_changed`` session event
        with ``attribution``; its details hold the new value and the
        ``previous`` one, ``None`` standing for Default.

        Returns whether the stored value changed. An unknown session returns
        ``False`` and writes nothing.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT metadata FROM sessions WHERE id = ?", (session_id,),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None:
                return False
            try:
                meta = json.loads(row["metadata"] or "{}")
            except (TypeError, ValueError):
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            previous = effort_from_metadata(meta)
            if previous == effort:
                return False
            if effort is None:
                meta.pop(EFFORT_METADATA_KEY, None)
            else:
                meta[EFFORT_METADATA_KEY] = effort
            await self.db.execute(
                "UPDATE sessions SET metadata = ? WHERE id = ?",
                (json.dumps(meta), session_id),
            )
            await self.db.execute(
                _SESSION_EVENT_SQL,
                _session_event_params(
                    session_id, "effort_changed",
                    {"effort": effort, "previous": previous}, attribution,
                ),
            )
        return True

    async def set_session_context_window(
        self,
        session_id: str,
        context_window: int | None,
        *,
        attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Set the session's context window pick, in tokens, or clear it with
        ``None`` (the default).

        The only writer of ``metadata["context_window"]`` of a session that
        exists (``update_session_metadata`` keeps the stored value; a new
        session can be created with one).
        ``context_window`` must already be a valid size or ``None`` (see
        :func:`nerve.agent.context_window.parse_context_window`). In the same
        transaction a change records a ``context_window_changed`` session
        event with ``attribution``; its details hold the new value and the
        ``previous`` one, ``None`` standing for the default.

        Returns whether the stored value changed. An unknown session returns
        ``False`` and writes nothing.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT metadata FROM sessions WHERE id = ?", (session_id,),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None:
                return False
            try:
                meta = json.loads(row["metadata"] or "{}")
            except (TypeError, ValueError):
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            previous = context_window_from_metadata(meta)
            if previous == context_window:
                return False
            if context_window is None:
                meta.pop(CONTEXT_WINDOW_METADATA_KEY, None)
            else:
                meta[CONTEXT_WINDOW_METADATA_KEY] = context_window
            await self.db.execute(
                "UPDATE sessions SET metadata = ? WHERE id = ?",
                (json.dumps(meta), session_id),
            )
            await self.db.execute(
                _SESSION_EVENT_SQL,
                _session_event_params(
                    session_id, "context_window_changed",
                    {"context_window": context_window, "previous": previous},
                    attribution,
                ),
            )
        return True

    async def set_session_tool_access(
        self,
        session_id: str,
        selection: McpSelection,
        *,
        attribution: Attribution | None = None,
    ) -> bool:
        """Set which MCP servers and tools the session gets
        (:mod:`nerve.agent.mcp_selection`).

        The only writer of ``metadata["mcp_selection"]`` of a session that
        exists. With ``attribution``, a person's change, a
        ``tool_access_changed`` session event is recorded in the same
        transaction; a cron run that stamps its job's choice records none.

        Returns whether the stored value changed. An unknown session returns
        ``False`` and writes nothing.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT metadata FROM sessions WHERE id = ?", (session_id,),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None:
                return False
            try:
                meta = json.loads(row["metadata"] or "{}")
            except (TypeError, ValueError):
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            # From the stored text: metadata that cannot be read holds no
            # server and no tool, so a write of the same is no change.
            previous = selection_from_metadata(row["metadata"])
            if previous == selection:
                return False
            if selection:
                meta[MCP_SELECTION_KEY] = selection.to_metadata()
            else:
                meta.pop(MCP_SELECTION_KEY, None)
            await self.db.execute(
                "UPDATE sessions SET metadata = ? WHERE id = ?",
                (json.dumps(meta), session_id),
            )
            if attribution is not None:
                await self.db.execute(
                    _SESSION_EVENT_SQL,
                    _session_event_params(
                        session_id, "tool_access_changed",
                        {
                            "tool_access": selection.to_access(),
                            "previous": previous.to_access(),
                        },
                        attribution,
                    ),
                )
        return True

    async def change_session_status(
        self,
        session_id: str,
        status: str,
        *,
        event_type: str,
        fields: dict | None = None,
        only_from: tuple[str, ...] | None = None,
        touch: bool = False,
        details: dict | None = None,
        attribution: Attribution = UNATTRIBUTED,
    ) -> bool:
        """Change the status of a session and record the change as an event.

        One transaction reads the status, writes ``status`` and ``fields``,
        and appends the ``event_type`` event with ``details`` and
        ``attribution``. Nothing is written when the session does not exist,
        when it has ``status`` already, or when ``only_from`` is set and the
        status is not in it. So of two people who make the same change at the
        same time, only the one whose change has an effect is recorded.
        ``touch`` also sets ``updated_at``. Returns ``True`` when the status
        changed.
        """
        built = self._build_session_fields_update(
            session_id, {**(fields or {}), "status": status},
        )
        assert built is not None  # ``status`` is an allowed field
        async with self._atomic():
            async with self.db.execute(
                "SELECT status FROM sessions WHERE id = ?", (session_id,),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None or row[0] == status:
                return False
            if only_from is not None and row[0] not in only_from:
                return False
            await self.db.execute(*built)
            if touch:
                await self.db.execute(
                    "UPDATE sessions SET updated_at = ? WHERE id = ?",
                    (datetime.now(timezone.utc).isoformat(), session_id),
                )
            await self.db.execute(
                _SESSION_EVENT_SQL,
                _session_event_params(session_id, event_type, details, attribution),
            )
        return True

    async def bind_native_thread(
        self, backend: str, native_thread_id: str, session_id: str,
    ) -> None:
        """Bind one backend-native thread to exactly one Nerve session.

        The unique backend/session constraint prevents a session from silently
        switching native threads while the primary key prevents rollout/MCP
        ingestion from creating a duplicate satellite for a Nerve-owned thread.
        """
        if not backend or not native_thread_id or not session_id:
            raise ValueError("backend, native_thread_id, and session_id are required")
        async with self._atomic():
            await self.db.execute(
                "DELETE FROM session_native_threads "
                "WHERE backend = ? AND session_id = ? AND native_thread_id != ?",
                (backend, session_id, native_thread_id),
            )
            await self.db.execute(
                """INSERT INTO session_native_threads
                       (backend, native_thread_id, session_id, updated_at)
                   VALUES (?, ?, ?, datetime('now'))
                   ON CONFLICT(backend, native_thread_id) DO UPDATE SET
                       session_id = excluded.session_id,
                       updated_at = excluded.updated_at""",
                (backend, native_thread_id, session_id),
            )

    async def get_session_for_native_thread(
        self, backend: str, native_thread_id: str,
    ) -> str | None:
        async with self.db.execute(
            "SELECT session_id FROM session_native_threads "
            "WHERE backend = ? AND native_thread_id = ?",
            (backend, native_thread_id),
        ) as cursor:
            row = await cursor.fetchone()
        return str(row[0]) if row else None

    async def get_sessions_with_metadata_key(self, key: str) -> list[dict]:
        """Find sessions whose metadata JSON contains a specific key.

        Legacy method — prefer querying dedicated columns instead.
        """
        async with self._read("SELECT * FROM sessions") as cursor:
            results = []
            async for row in cursor:
                d = dict(row)
                meta = json.loads(d.get("metadata", "{}") or "{}")
                if key in meta:
                    d["_parsed_metadata"] = meta
                    results.append(d)
            return results

    async def archive_session(self, old_id: str, new_id: str) -> None:
        """Rename a session (move messages to new ID)."""
        async with self._atomic():
            await self.db.execute("UPDATE session_events SET session_id = ? WHERE session_id = ?", (new_id, old_id))
            await self.db.execute("UPDATE messages SET session_id = ? WHERE session_id = ?", (new_id, old_id))
            await self.db.execute("UPDATE sessions SET id = ? WHERE id = ?", (new_id, old_id))

    # --- Session lifecycle operations (V3) ---

    async def log_session_event(
        self, session_id: str, event_type: str, details: dict | None = None,
        *, attribution: Attribution = UNATTRIBUTED,
    ) -> int:
        """Log a session lifecycle event.

        ``attribution`` names who made the change that the event records and
        on whose behalf. Events that record the state of the runtime keep it
        unattributed.
        """
        result = await self._write(
            _SESSION_EVENT_SQL,
            _session_event_params(session_id, event_type, details, attribution),
        )
        return result.lastrowid

    async def get_session_events(
        self, session_id: str, limit: int = 50, *, event_type: str | None = None,
    ) -> list[dict]:
        """Get lifecycle events for a session, newest first; with
        ``event_type``, only the events of that type."""
        where, params = "session_id = ?", [session_id]
        if event_type is not None:
            where += " AND event_type = ?"
            params.append(event_type)
        async with self.db.execute(
            f"SELECT * FROM session_events WHERE {where} ORDER BY created_at DESC LIMIT ?",
            (*params, limit),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("details"):
                try:
                    row["details"] = json.loads(row["details"])
                except (json.JSONDecodeError, TypeError):
                    pass
        return rows

    async def latest_session_events(
        self, session_id: str, *, event_type: str, limit: int = 50,
    ) -> list[dict]:
        """The newest events of ``event_type`` of a session, by event ID (the
        order in which they were written), newest first. Not by
        ``created_at``: two events can have the same time, and the clock can
        step back."""
        async with self.db.execute(
            "SELECT * FROM session_events WHERE session_id = ? AND event_type = ?"
            " ORDER BY id DESC LIMIT ?",
            (session_id, event_type, limit),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("details"):
                try:
                    row["details"] = json.loads(row["details"])
                except (json.JSONDecodeError, TypeError):
                    pass
        return rows

    async def session_ids_with_origin_detail(
        self, *, created_by_actor_id: str, trigger: str, detail: dict[str, str],
        limit: int = 2,
    ) -> list[str]:
        """The IDs of the sessions that ``created_by_actor_id`` created with
        ``trigger`` and each ``detail`` value in their origin details, the
        session inserted last first. The keys of ``detail`` are ``DETAIL_*``
        names."""
        where = ["created_by_actor_id = ?", "trigger = ?"]
        params: list[object] = [created_by_actor_id, trigger]
        for key, value in detail.items():
            if not key.isidentifier():
                raise ValueError(f"not an origin detail name: {key!r}")
            where.append("json_extract(origin_detail, ?) = ?")
            params.extend((f"$.{key}", value))
        async with self.db.execute(
            f"SELECT id FROM sessions WHERE {' AND '.join(where)}"
            " ORDER BY rowid DESC LIMIT ?",
            (*params, limit),
        ) as cursor:
            return [row[0] async for row in cursor]

    async def sessions_spawned_by(
        self, session_id: str, *, idempotency_key: str | None = None,
        since: str | None = None, limit: int = -1,
    ) -> list[dict]:
        """The sessions that the session ``session_id`` started with the
        agent's ``session_create`` tool (origin detail ``spawned_by``), the
        session inserted last first, at most ``limit`` (``-1``: all). With
        ``idempotency_key``, only the session of that key; with ``since`` (an
        ISO time in UTC), only the sessions created at or after it."""
        where = ["source = 'agent'", "json_extract(origin_detail, '$.spawned_by') = ?"]
        params: list[object] = [session_id]
        if idempotency_key is not None:
            where.append("json_extract(origin_detail, '$.idempotency_key') = ?")
            params.append(idempotency_key)
        if since is not None:
            where.append("created_at >= ?")
            params.append(since)
        async with self.db.execute(
            f"SELECT * FROM sessions WHERE {' AND '.join(where)}"
            " ORDER BY rowid DESC LIMIT ?",
            (*params, limit),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def session_events_after(
        self, after_id: int, *, event_type: str, session_id: str | None = None,
        limit: int = -1,
    ) -> list[dict]:
        """The events of ``event_type`` with an ID above ``after_id``, of all
        sessions or of ``session_id``, oldest first (by ID), at most ``limit``
        (``-1``: all)."""
        where, params = "id > ? AND event_type = ?", [after_id, event_type]
        if session_id is not None:
            where += " AND session_id = ?"
            params.append(session_id)
        async with self.db.execute(
            f"SELECT * FROM session_events WHERE {where} ORDER BY id LIMIT ?",
            (*params, limit),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        for row in rows:
            if row.get("details"):
                try:
                    row["details"] = json.loads(row["details"])
                except (json.JSONDecodeError, TypeError):
                    pass
        return rows

    async def newest_session_event_detail(self, event_type: str, key: str) -> object:
        """The value of ``key`` in the details of the newest event of
        ``event_type`` that has it, of all sessions, or ``None``."""
        path = f"$.{key}"
        async with self.db.execute(
            "SELECT json_extract(details, ?) FROM session_events"
            " WHERE event_type = ? AND json_extract(details, ?) IS NOT NULL"
            " ORDER BY id DESC LIMIT 1",
            (path, event_type, path),
        ) as cursor:
            row = await cursor.fetchone()
        return row[0] if row else None

    async def max_session_event_id(self) -> int:
        """The highest session event ID, or 0."""
        async with self.db.execute("SELECT MAX(id) FROM session_events") as cursor:
            row = await cursor.fetchone()
        return int(row[0] or 0) if row else 0

    # --- Channel session mapping (V3) ---

    async def get_channel_session(self, channel_key: str) -> dict | None:
        """Get the persisted session for a channel."""
        async with self.db.execute(
            "SELECT * FROM channel_sessions WHERE channel_key = ?", (channel_key,)
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def list_channel_sessions_for_conversation(
        self,
        channel_key: str,
        limit: int = 20,
        exclude_statuses: tuple[str, ...] = (),
    ) -> list[dict]:
        """List one conversation mapping and delimiter-bounded descendants.

        Channel keys are otherwise opaque. A descendant is explicitly a key
        beginning with ``<channel_key>:``; arbitrary string prefixes such as
        ``chat:1`` and ``chat:12`` never share a scope.
        """
        escaped = (
            channel_key.replace("\\", "\\\\")
            .replace("%", "\\%")
            .replace("_", "\\_")
        )
        sql = """
            SELECT cs.channel_key, cs.session_id, cs.updated_at,
                   s.title, s.status, s.starred
            FROM channel_sessions cs
            JOIN sessions s ON s.id = cs.session_id
            WHERE (cs.channel_key = ? OR cs.channel_key LIKE ? ESCAPE '\\')
        """
        params: list = [channel_key, f"{escaped}:%"]
        if exclude_statuses:
            placeholders = ",".join("?" for _ in exclude_statuses)
            sql += f" AND s.status NOT IN ({placeholders})"
            params.extend(exclude_statuses)
        sql += " ORDER BY cs.updated_at DESC LIMIT ?"
        params.append(limit)
        async with self.db.execute(sql, tuple(params)) as cursor:
            return [dict(row) async for row in cursor]

    async def set_channel_session(self, channel_key: str, session_id: str) -> None:
        """Persist a channel-to-session mapping."""
        now = datetime.now(timezone.utc).isoformat()
        await self._write(
            "INSERT OR REPLACE INTO channel_sessions (channel_key, session_id, updated_at) VALUES (?, ?, ?)",
            (channel_key, session_id, now),
        )

    # --- Session cleanup queries (V3) ---

    async def get_sessions_by_status(self, statuses: list[str]) -> list[dict]:
        """Find sessions with any of the given statuses."""
        placeholders = ",".join("?" for _ in statuses)
        async with self._read(
            f"SELECT * FROM sessions WHERE status IN ({placeholders})",
            tuple(statuses),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def list_child_sessions(self, parent_id: str) -> list[dict]:
        """Direct children of ``parent_id`` (the sidebar nesting relationship).

        Returns full rows regardless of status so an archive cascade sees the
        whole subtree; callers walk this recursively to resolve descendants.
        """
        async with self.db.execute(
            "SELECT * FROM sessions WHERE parent_session_id = ?",
            (parent_id,),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_stale_sessions(
        self, before_iso: str, exclude_ids: list[str] | None = None,
    ) -> list[dict]:
        """Get idle/stopped/error sessions not updated since before_iso.

        Starred sessions are excluded: a starred session is never
        auto-archived, regardless of how long it has been idle.
        """
        excludes = exclude_ids or []
        if excludes:
            placeholders = ",".join("?" for _ in excludes)
            query = f"""
                SELECT * FROM sessions
                WHERE status IN ('idle', 'stopped', 'error')
                AND starred = 0
                AND updated_at < ?
                AND id NOT IN ({placeholders})
            """
            params = (before_iso, *excludes)
        else:
            query = """
                SELECT * FROM sessions
                WHERE status IN ('idle', 'stopped', 'error')
                AND starred = 0
                AND updated_at < ?
            """
            params = (before_iso,)
        async with self._read(query, params) as cursor:
            return [dict(row) async for row in cursor]

    async def get_stale_interactive_sessions(
        self, before_iso: str, sources: list[str],
    ) -> list[dict]:
        """Idle/stopped/error *interactive* sessions not updated since before_iso.

        Scoped by ``source`` (web/telegram/…) so cron and persistent sessions
        keep their own long rotation and are never archived at the short
        interactive cutoff. Starred sessions are also excluded — a starred
        session is never auto-archived. Returns [] when ``sources`` is empty.
        """
        if not sources:
            return []
        src = ",".join("?" for _ in sources)
        query = f"""
            SELECT * FROM sessions
            WHERE status IN ('idle', 'stopped', 'error')
              AND starred = 0
              AND source IN ({src})
              AND updated_at < ?
        """
        async with self._read(query, (*sources, before_iso)) as cursor:
            return [dict(row) async for row in cursor]

    async def count_active_sessions(
        self, exclude_starred: bool = False, group: str | None = None,
    ) -> int:
        """Count non-archived sessions.

        When ``exclude_starred`` is set, starred sessions are omitted: they are
        off-budget for the ``max_sessions`` cap, so the overflow check counts
        only cap-eligible sessions. With ``group`` (a key of
        :data:`CAP_GROUPS`), only one group is counted: the conversations,
        the system sessions (the runs of cron jobs and hooks) or the spawned
        sessions (started by the agent's session tools). The cap counts each
        group by itself.
        """
        query = "SELECT COUNT(*) FROM sessions WHERE status != 'archived'"
        if exclude_starred:
            query += " AND starred = 0"
        if group is not None:
            query += f" AND {CAP_GROUPS[group]}"
        async with self._read(query) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

    async def get_oldest_sessions(
        self, count: int, exclude_ids: list[str] | None = None, group: str | None = None,
    ) -> list[dict]:
        """Get the oldest non-active, non-archived sessions for cleanup.

        Starred sessions are excluded: they are never evicted to enforce the
        session-count limit. With ``group`` (a key of :data:`CAP_GROUPS`),
        the sessions come from that group only.
        """
        excludes = exclude_ids or []
        conditions = ["status NOT IN ('active', 'archived')", "starred = 0"]
        if excludes:
            conditions.append(f"id NOT IN ({','.join('?' for _ in excludes)})")
        if group is not None:
            conditions.append(CAP_GROUPS[group])
        query = (
            f"SELECT * FROM sessions WHERE {' AND '.join(conditions)}"
            " ORDER BY updated_at ASC LIMIT ?"
        )
        params = (*excludes, count)
        async with self._read(query, params) as cursor:
            return [dict(row) async for row in cursor]

    async def increment_message_count(self, session_id: str) -> None:
        """Atomically increment the message counter for a session."""
        await self._write(
            "UPDATE sessions SET message_count = COALESCE(message_count, 0) + 1 WHERE id = ?",
            (session_id,),
        )

    async def get_sessions_needing_memorization(self) -> list[dict]:
        """Find non-archived sessions that have un-memorized messages.

        Returns sessions where:
        - status is not 'archived'
        - message_count > 0
        - last_memorized_at is NULL (never memorized) OR
          messages exist with created_at > last_memorized_at

        The ``last_memorized_at`` value is normalised in the comparison to
        match SQLite's ``CURRENT_TIMESTAMP`` format (``YYYY-MM-DD HH:MM:SS``)
        so the string comparison works correctly regardless of the stored
        format (ISO 8601 with ``T``/``Z`` or plain space-separated).
        """
        async with self._read("""
            SELECT s.* FROM sessions s
            WHERE s.status != 'archived'
            AND s.message_count > 0
            AND (
                s.last_memorized_at IS NULL
                OR EXISTS (
                    SELECT 1 FROM messages m
                    WHERE m.session_id = s.id
                    AND m.created_at > SUBSTR(
                        REPLACE(REPLACE(s.last_memorized_at, 'T', ' '), 'Z', ''),
                        1, 19
                    )
                )
            )
        """) as cursor:
            return [dict(row) async for row in cursor]

    async def get_last_telegram_channel_key(self) -> str | None:
        """Get the most recently updated telegram:* channel key."""
        async with self.db.execute(
            "SELECT channel_key FROM channel_sessions WHERE channel_key LIKE 'telegram:%' ORDER BY updated_at DESC LIMIT 1",
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else None

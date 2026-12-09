"""Satellite session resolver — map MCP connections to Nerve sessions.

Each MCP connection (one per ``mcp-session-id`` header in HTTP transport)
gets a corresponding row in the ``sessions`` table with ``source="external"``,
so external tool calls show up in the UI's session list alongside native
sessions. The session ID is deterministic from
``(client_name, client_session_id_or_mcp_session_id)`` so re-resolves are
idempotent — useful for tests and for clients that reconnect with the
same session id.

No DB migration is needed: the satellite is just a regular ``sessions``
row with ``source="external"`` and ``metadata`` JSON carrying the client
name, the raw mcp-session-id, and an optional client-supplied id.

A person's client (external mode, see :mod:`nerve.mcp_server.person`) gets
one open satellite session for each client name, which the person creates and
causes. A person's request has no MCP session, so each request finds the
session again, from the person and the client name. Each request of that
client uses the same session, until the person archives or deletes it; then
the next call starts a new one. Its ID contains the person's actor ID (see
:meth:`SatelliteSessionResolver.resolve_person`).
"""

from __future__ import annotations

import asyncio
import logging
import re
import weakref
from collections import OrderedDict
from typing import TYPE_CHECKING

from nerve.session_origin import external_origin

if TYPE_CHECKING:
    from nerve.db import Database
    from nerve.identity import Actor

logger = logging.getLogger(__name__)


def _sanitize_client_name(name: str | None) -> str:
    """Coerce an arbitrary client identifier into a session-id-safe slug.

    Session IDs are used in URLs and filesystem paths, so we restrict
    them to ``[A-Za-z0-9_.-]`` plus colons (which we use as separators).
    Anything else becomes ``_``.
    """
    if not name:
        return "external"
    safe = "".join(c if (c.isalnum() or c in "_.-") else "_" for c in name)
    return safe or "external"


_CODEX_CLIENT_NAMES = {"codex", "codex_exec", "codex_tui"}

# The client name in a person's satellite session ID is at most this long.
# The client says its name itself, in its initialize request.
_PERSON_CLIENT_NAME_MAX = 64


def _person_client(name: str | None) -> str:
    """The client name of a person's satellite session: made safe, and cut."""
    return _sanitize_client_name(name)[:_PERSON_CLIENT_NAME_MAX]


# The generation at the end of a person's satellite session ID.
_GENERATION = re.compile(r"[1-9][0-9]{0,8}")

# The resolver keeps the satellite session of at most this many pairs of a
# person and a client name in memory. The pair used least recently goes first.
_PERSON_SESSIONS_CACHED = 1024

# The attempts of one resolve when the row of the generation that it creates
# is not a new open session (another writer made it archived, or it is gone).
_PERSON_CREATE_ATTEMPTS = 3


class SatelliteSessionRefused(Exception):
    """A satellite session ID that names a session of another actor."""


def _looks_like_codex_thread_id(value: str | None) -> bool:
    """Heuristic: is this a UUID-like Codex thread id?

    Codex thread ids are UUIDv7-shaped (8-4-4-4-12 hex digits with
    dashes). We accept anything 36 chars long with four dashes — cheap
    to evaluate and false positives are harmless (worst case the MCP
    server creates a ``codex:<X>`` row that just won't match a sync
    record).
    """
    if not value or len(value) != 36:
        return False
    return value.count("-") == 4


class SatelliteSessionResolver:
    """Resolve an MCP connection to a Nerve satellite session record.

    Constructed once per HTTP mount. Each ``resolve()`` call ensures a
    session row exists in the DB and returns its id. Callers should cache
    the result for the lifetime of the underlying MCP connection so we
    don't hit the DB per tool call.

    Codex convergence: when the connecting client identifies as
    ``codex`` and supplies a thread-shaped ``client_session_id``, the
    satellite is created under the canonical ``codex:<thread_id>`` id
    that the rollout sync also uses (see
    :mod:`nerve.sources.codex_threads.ingester`). That way an MCP tool
    call and a synced rollout for the same Codex thread land on a
    single session row instead of two siblings.
    """

    def __init__(self, db: "Database") -> None:
        self.db = db
        # The satellite session that resolve_person gave last, by actor ID and
        # client name.
        self._person_sessions: OrderedDict[tuple[str, str], str] = OrderedDict()
        # One database resolve at a time for each pair, so that two requests
        # do not choose and create generations at the same time. A lock goes
        # when no request holds it.
        self._person_locks: weakref.WeakValueDictionary[tuple[str, str], asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )

    @staticmethod
    def build_session_id(client_name: str, identifier: str) -> str:
        """Build the canonical satellite session id.

        Format: ``external:<client_name>:<identifier>``.

        ``identifier`` is either a client-supplied stable id (preferred —
        survives reconnects) or the per-connection mcp-session-id
        (best-effort fallback).
        """
        return f"external:{_sanitize_client_name(client_name)}:{identifier}"

    @staticmethod
    def build_person_session_id(
        client_name: str | None, actor_id: str, generation: int,
    ) -> str:
        """Build the satellite session ID of a person's client.

        Format: ``external:<client_name>:<actor_id>:<generation>``, with the
        client name made safe and cut at 64 characters. The actor ID makes
        the IDs of two people different, also for the same client name. The
        generation is 1 for the first session of the person and client, and
        one more for each session after an archive or a delete.
        """
        return f"external:{_person_client(client_name)}:{actor_id}:{generation}"

    @staticmethod
    def build_codex_session_id(thread_id: str) -> str:
        """Build the convergent Codex thread satellite id.

        Must match :func:`nerve.sources.codex_threads.ingester.codex_session_id`.
        """
        return f"codex:{thread_id}"

    async def resolve(
        self,
        *,
        client_name: str | None,
        mcp_session_id: str,
        client_session_id: str | None = None,
    ) -> str:
        """Return the satellite session id, creating the row if needed.

        Args:
            client_name: From the MCP ``initialize`` request's
                ``clientInfo.name`` field, e.g. ``"codex"``, ``"claude-code"``.
                ``None`` is tolerated and mapped to ``"external"``.
            mcp_session_id: The transport-level session id (HTTP
                ``mcp-session-id`` header). Always present.
            client_session_id: Optional stable id supplied by the client
                (e.g. a Codex thread id). When provided, the satellite
                session id is stable across reconnects.

        Raises whatever stopped the row being created — including an
        unresolvable system principal. The returned id becomes the
        ``ToolContext.session_id`` a tool handler runs under and the key its
        audit row is written against, so an id with no row behind it would let
        a tool with real side effects run with neither a session nor an audit
        trail. Failing here refuses the call instead: the dispatcher catches
        it and answers with a context error before the handler is reached.
        """
        safe_client = _sanitize_client_name(client_name)

        # Codex convergence: when we recognise the client AND a
        # thread-shaped id was supplied, use the same session id the
        # rollout sync will use. The two paths now merge transparently.
        if (
            safe_client in _CODEX_CLIENT_NAMES
            and _looks_like_codex_thread_id(client_session_id)
        ):
            assert client_session_id is not None  # type narrowing
            sid = self.build_codex_session_id(client_session_id)
            existing = await self.db.get_session(sid)
            if existing is not None:
                return sid
            metadata = {
                "client_name": safe_client,
                "mcp_session_id": mcp_session_id,
                "client_session_id": client_session_id,
                "codex_thread_id": client_session_id,
                "runtime": "codex-external",
                "origin_ids": ["nerve-mcp-detected"],
            }
            title = f"Codex/mcp ({client_session_id[:8]})"
            try:
                await self.db.create_session(
                    session_id=sid,
                    title=title,
                    source="external",
                    metadata=metadata,
                    status="active",
                    actor=self.db.system_actor,
                    # The agent behind it runs outside this instance.
                    cause=None,
                    origin=external_origin(safe_client),
                )
                logger.info(
                    "Created Codex satellite session %s via MCP (mcp=%s)",
                    sid, mcp_session_id,
                )
            except Exception:
                await self._survivable_or_raise(sid)
            return sid

        identifier = client_session_id or mcp_session_id
        sid = self.build_session_id(safe_client, identifier)

        existing = await self.db.get_session(sid)
        if existing is not None:
            return sid

        metadata = {
            "client_name": safe_client,
            "mcp_session_id": mcp_session_id,
            "client_session_id": client_session_id,
            "runtime": f"{safe_client}-external",
        }
        title = f"{safe_client} ({mcp_session_id[:8]})"
        try:
            await self.db.create_session(
                session_id=sid,
                title=title,
                source="external",
                metadata=metadata,
                status="active",
                actor=self.db.system_actor,
                # The agent behind it runs outside this instance.
                cause=None,
                origin=external_origin(safe_client),
            )
            logger.info(
                "Created satellite session %s (client=%s, mcp=%s)",
                sid, safe_client, mcp_session_id,
            )
        except Exception:
            await self._survivable_or_raise(sid)

        return sid

    async def resolve_person(
        self, actor: "Actor", *, client_name: str | None = None,
    ) -> str:
        """Return the satellite session ID of a person's MCP client.

        Without *client_name*, the client name is ``external``. One open
        session for each person and client name, created at the
        first tool call: the person is its creator and its cause, so the
        work of the person's tool calls is attributed to the person. Each
        request of the client uses the same session: a person's request has
        no MCP session, and a client that starts again many times a day does
        not add a session each time.

        The resolver keeps the session of each pair in memory. A request
        uses the kept session when it is open and the person created it,
        else it finds the session as follows.

        The session is the open session (not archived, not deleted) with the
        highest generation (see :meth:`build_person_session_id`); an older
        session that the person restores counts too. When no session of the
        person and client is open (the first call, or the person archived or
        deleted each one), the call creates the next generation: above every
        generation of the sessions and of the deleted sessions that the
        resolver saw (a deleted session keeps its ``session_deletions``
        record, so its generation is never made again). So a call never
        writes into an archived or a deleted session, never brings one back,
        and makes no second open session. The resolves of one pair run one
        at a time. When the created row is not a new open session (another
        writer made it archived, or it is gone at once), the call reads the
        generations again, at most :data:`_PERSON_CREATE_ATTEMPTS` times. The
        Codex thread convergence of :meth:`resolve` does not apply.

        Raises :class:`SatelliteSessionRefused` when the newest open session
        of the pair, or the created row, has another creator, or when no
        session is open after those attempts, and whatever stopped the row
        being created (see :meth:`resolve`).
        """
        client = _person_client(client_name)
        key = (actor.actor_id, client)
        kept = self._person_sessions.get(key)
        if kept is not None:
            # Marked as used before the await: another request can change the
            # kept sessions while this one reads the row.
            self._person_sessions.move_to_end(key)
            row = await self.db.get_session(kept)
            if (
                row is not None
                and row.get("status") != "archived"
                and row.get("created_by_actor_id") == actor.actor_id
            ):
                return kept
        sid = await self._find_person_session(actor, client)
        self._person_sessions[key] = sid
        self._person_sessions.move_to_end(key)
        while len(self._person_sessions) > _PERSON_SESSIONS_CACHED:
            self._person_sessions.popitem(last=False)
        return sid

    async def _find_person_session(self, actor: "Actor", client: str) -> str:
        """The person's satellite session of *client*, from the database: see
        :meth:`resolve_person`."""
        key = (actor.actor_id, client)
        lock = self._person_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._person_locks[key] = lock
        async with lock:
            return await self._find_person_session_locked(actor, client)

    async def _person_generations(
        self, actor: "Actor", client: str,
    ) -> tuple[int, dict[int, dict]]:
        """The highest generation of the person's sessions of *client*, of
        the sessions and of the deleted sessions, and the rows of the
        sessions by generation."""
        prefix = f"external:{client}:{actor.actor_id}:"

        def _generation(sid: str) -> int | None:
            tail = sid[len(prefix):]
            return int(tail) if _GENERATION.fullmatch(tail) else None

        highest = max(
            (
                generation
                for sid in await self.db.session_ids_with_prefix(prefix)
                if (generation := _generation(sid)) is not None
            ),
            default=0,
        )
        rows = {
            generation: row
            for row in await self.db.sessions_with_prefix(prefix)
            if (generation := _generation(row["id"])) is not None
        }
        return highest, rows

    async def _find_person_session_locked(self, actor: "Actor", client: str) -> str:
        seen = 0
        for _attempt in range(_PERSON_CREATE_ATTEMPTS):
            highest, rows = await self._person_generations(actor, client)
            open_rows = [g for g, row in rows.items() if row.get("status") != "archived"]
            if open_rows:
                row = rows[max(open_rows)]
                if row.get("created_by_actor_id") != actor.actor_id:
                    raise SatelliteSessionRefused("This MCP session belongs to another actor")
                return row["id"]
            # No open session: the first call, or the person archived or
            # deleted each one.
            seen = max(seen, highest) + 1
            sid = self.build_person_session_id(client, actor.actor_id, seen)
            try:
                await self.db.create_session(
                    session_id=sid,
                    title=f"{client} ({actor.display_name or actor.actor_id[:8]})",
                    source="external",
                    metadata={"client_name": client, "runtime": f"{client}-external"},
                    status="active",
                    actor=actor,
                    origin=external_origin(client),
                )
            except Exception:
                await self._survivable_or_raise(sid)
            # Read again: the insert does not replace a row that another
            # writer made with this ID, and the row can be gone at once.
            row = await self.db.get_session(sid)
            if row is None or row.get("status") == "archived":
                continue
            if row.get("created_by_actor_id") != actor.actor_id:
                raise SatelliteSessionRefused("This MCP session belongs to another actor")
            logger.info("Created satellite session %s for a person", sid)
            return sid
        raise SatelliteSessionRefused(
            "No open satellite session could be made for this client",
        )

    async def _survivable_or_raise(self, sid: str) -> None:
        """Swallow a lost create race only when the required row now exists."""
        if await self.db.get_session(sid) is None:
            logger.exception(
                "Failed to create satellite session %s — refusing the call", sid,
            )
            raise
        logger.info(
            "Satellite session %s was created concurrently; continuing", sid,
        )

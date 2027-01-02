"""Core Database class — connection management, write lock, migrations, and FTS health check.

The Database class composes internal domain-specific stores via multiple
inheritance. Production code calls services and workflows; the storage methods
are not a public API.
"""

from __future__ import annotations

import asyncio
import logging
import os
import stat
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import AsyncIterator, NamedTuple

import aiosqlite

from nerve.db.accounts import AccountStore
from nerve.db.agents import AgentStore
from nerve.db.audit import AuditStore
from nerve.db.chat_shares import ChatShareStore
from nerve.db.connections import ReadPool, watched
from nerve.db.cron import CronStore
from nerve.db.files import FileStore
from nerve.db.library_proposals import LibraryProposalStore
from nerve.db.maintenance import MaintenanceStore
from nerve.db.mcp import McpStore
from nerve.db.messages import MessageStore
from nerve.db.migrations.runner import (
    FORK_TRACK,
    check_schema,
    code_version,
    discover_migrations,
    newer_schema_allowed,
    run_migrations,
)
from nerve.db.notifications import NotificationStore
from nerve.db.observations import ObservationStore
from nerve.db.onboarding import OnboardingStore
from nerve.db.plans import PlanStore
from nerve.db.published_artifacts import PublishedArtifactStore
from nerve.db.push_subscriptions import PushSubscriptionStore
from nerve.db.reply_routes import ReplyRouteStore
from nerve.db.review_loops import ReviewLoopStore
from nerve.db.sessions import SessionStore
from nerve.db.skills import SkillStore
from nerve.db.sources import SourceStore
from nerve.db.task_links import TaskLinkStore
from nerve.db.task_relations import TaskRelationStore
from nerve.db.task_statuses import TaskStatusStore
from nerve.db.tasks import TaskStore
from nerve.db.tour import TourStore
from nerve.db.unseen_posts import UnseenPostStore
from nerve.db.usage import UsageStore
from nerve.db.wakeups import WakeupStore
from nerve.db.widget_states import WidgetStateStore
from nerve.db.workflow_runs import WorkflowRunStore
from nerve.identity import ACTOR_KIND_SYSTEM, Actor

logger = logging.getLogger(__name__)

# SCHEMA_VERSION is derived from the highest migration file number.
# This keeps a single source of truth (the migration files themselves).
SCHEMA_VERSION = max(v for v, _ in discover_migrations()) if discover_migrations() else 0
# The same for the fork track (migrations/fork/), which is numbered on its own.
# It is 0 upstream, which ships no fork migration.
FORK_SCHEMA_VERSION = code_version(FORK_TRACK)


class WriteResult(NamedTuple):
    """Outcome of a single-statement write executed via :meth:`Database._write`.

    Mirrors the two cursor attributes writer call sites actually use. The
    live cursor is closed before the commit, so callers can never fetch from
    a cursor whose transaction has already ended.
    """

    lastrowid: int | None
    rowcount: int


# Connection pragmas applied on every ``connect()``. These mirror the tuning
# memU already uses for its own SQLite connections (see
# ``nerve/memory/memu_bridge.py``) — the primary operational DB is where the
# heaviest cron/CLI/backup contention happens, yet it was never tuned.
#
# Why each one matters:
#   journal_mode=WAL   — readers don't block the single writer. This setting is
#                        durable (persists in the DB file), but re-asserting it
#                        on every open is harmless and keeps intent explicit.
#   busy_timeout=10000 — milliseconds to wait+retry on a locked DB instead of
#                        failing instantly with "database is locked". The
#                        gateway, every CLI command (``nerve sync``/``doctor``/
#                        ``db prune``), and the scheduled backup are separate
#                        connections to one file; WAL allows a single writer,
#                        so the others must briefly queue rather than error.
#   synchronous=NORMAL — safe under WAL (no corruption risk; only the most
#                        recent transaction can be lost on an OS/power crash)
#                        and skips the fsync that FULL forces on *every* commit
#                        — the per-commit cost behind write-lock "wait hours".
#   foreign_keys=ON    — enforce FK constraints (per-connection; off by default).
#   temp_store=MEMORY  — keep temp tables/indices in RAM.
#   cache_size=-16000  — ~16 MB page cache (negative value = KiB).
#   journal_size_limit — cut the write-ahead log file back to 64 MiB when it is
#                        restarted. SQLite cannot restart the log while a read
#                        is running on another connection, so the file grows by
#                        what is written during a long read, or while the reads
#                        of the read connections overlap without a pause. It is
#                        cut back by the writes that follow. Without a limit it
#                        keeps its largest size for good.
#
# All but ``journal_mode`` are *per-connection* and must be re-applied on every
# open — which is exactly why this is centralized rather than set inline.
_DEFAULT_PRAGMAS: dict[str, object] = {
    "journal_mode": "WAL",
    "busy_timeout": 10000,
    "synchronous": "NORMAL",
    "foreign_keys": "ON",
    "temp_store": "MEMORY",
    "cache_size": -16000,
    "journal_size_limit": 64 * 1024 * 1024,
}

# The read connections take these from the table above. The others are about
# writing, or (journal_mode) a property of the file itself.
_READ_PRAGMAS = ("busy_timeout", "temp_store", "cache_size")

# How many read-only connections serve the reads that can cover a large part of
# a table (Database._read). 0: every read uses the main connection. Two, so
# that a quick list does not wait for a long scan. More is not faster: reads
# that are busy building rows take turns on the interpreter lock, and 400
# lists of 1,600 rows took 4 s on one connection, 6 s on two and 10 s on three.
DEFAULT_READ_CONNECTIONS = 2

# A statement or a transaction that keeps a connection busy this long is logged
# (nerve.db.connections). 0: no log.
DEFAULT_SLOW_STATEMENT_SECONDS = 3.0

# True while the current task is inside a transaction of the main connection
# (Database._atomic or Database._read_snapshot). Its reads must then stay on
# that connection: another connection sees neither the writes that are not
# committed yet nor the snapshot.
_IN_TRANSACTION: ContextVar[bool] = ContextVar("nerve_db_in_transaction", default=False)


# nerve.db can hold the generated JWT signing secret (``instance_secrets``), so
# the state directory and database files are owner-only. connect() applies
# these modes every time, which also covers old installs and restored files.
_STATE_DIR_MODE = 0o700
_DB_FILE_MODE = 0o600
# The main file and every sidecar SQLite can create.
_DB_FILE_SUFFIXES = ("", "-wal", "-shm", "-journal")


# Write access for another user on the files or the directory lets that user
# replace or change the database (integrity). Group/world read on the files lets
# another user copy the signing secret (confidentiality). Read on the directory
# is ordinary traversal and is permitted.
_GROUP_WRITE = 0o020
_WORLD_WRITE = 0o002
_GROUP_WORLD_READ = 0o044

# _mode_of result for a path that does not exist. ``None`` means the path
# exists but its mode cannot be read, which is treated as unsafe.
_ABSENT = object()


class InsecureStateStorage(RuntimeError):
    """The state directory or database files are not safe to use.

    :meth:`Database.connect` raises it before it opens the database when
    another user can write to a database file, a sidecar or the state
    directory, or when a mode cannot be read. Another user may have changed the
    contents, so the operator must check them and fix the modes by hand. The
    bootstrap also raises it when a generated signing secret would go into a
    readable file.
    """


class IdentityInvariantError(RuntimeError):
    """The migration-guaranteed singleton system actor is corrupt."""


def _mode_of(path: Path):
    """Permission bits of ``path``, ``_ABSENT`` if it does not exist, or
    ``None`` if its mode cannot be read."""
    try:
        return stat.S_IMODE(os.stat(path).st_mode)
    except FileNotFoundError:
        return _ABSENT
    except OSError as e:
        logger.warning("Could not inspect permissions on %s: %s", path, e)
        return None


def _group_is_owner_only(path: Path) -> bool:
    """Whether the group of ``path`` contains only its owner.

    True for a per-user group: the current user owns ``path``, and its group is
    that user's primary group, has the same name and has no other members. A
    ``002`` umask with per-user groups gives group write, which then gives no
    other user access. Any lookup failure returns ``False``.
    """
    try:
        import grp
        import pwd

        st = os.stat(path)
        owner = pwd.getpwuid(st.st_uid)
        group = grp.getgrgid(st.st_gid)
        if st.st_uid != os.geteuid() or st.st_gid != owner.pw_gid:
            return False
        if group.gr_name != owner.pw_name or set(group.gr_mem) - {owner.pw_name}:
            return False
        return not any(
            user.pw_gid == st.st_gid and user.pw_name != owner.pw_name
            for user in pwd.getpwall()
        )
    except (ImportError, KeyError, OSError):
        return False


def _writable_by_others(path: Path, mode: int) -> bool:
    """Whether a user other than the owner can write to ``path``.

    World write always counts. Group write counts unless the group contains
    only the owner (:func:`_group_is_owner_only`).
    """
    if mode & _WORLD_WRITE:
        return True
    return bool(mode & _GROUP_WRITE) and not _group_is_owner_only(path)


@dataclass
class StatePermissions:
    """The modes of the state directory and database files, classified.

    ``writable`` (by another user) and ``uninspectable`` are integrity hazards:
    connect() refuses to open and repairs nothing. ``readable`` (files only) is a
    confidentiality hazard: connect() repairs it, and the bootstrap refuses only
    if the repair failed and the secret would be stored in the database.
    ``exposed_before_repair`` is set when a database file was readable before
    any repair; a stored signing secret may have been copied and is rotated.
    """

    writable: list[tuple[Path, int]] = field(default_factory=list)
    uninspectable: list[Path] = field(default_factory=list)
    readable: list[tuple[Path, int]] = field(default_factory=list)
    exposed_before_repair: bool = False

    @property
    def integrity_hazards(self) -> list[str]:
        return [f"{p} is {m:04o} (writable by other users)" for p, m in self.writable] + [
            f"{p} has a mode that cannot be read" for p in self.uninspectable
        ]

    @property
    def readable_hazards(self) -> list[str]:
        return [f"{p} is {m:04o}" for p, m in self.readable]

    @property
    def secured(self) -> bool:
        return not (self.writable or self.uninspectable or self.readable)


def _state_targets(db_path: Path) -> list[tuple[Path, int, bool]]:
    """(path, desired mode, is a database file) for the directory and each
    database file."""
    targets = [(db_path.parent, _STATE_DIR_MODE, False)]
    targets.extend(
        (Path(f"{db_path}{suffix}"), _DB_FILE_MODE, True) for suffix in _DB_FILE_SUFFIXES
    )
    return targets


def _inspect_state_permissions(db_path: Path) -> StatePermissions:
    """Classify the current modes without changing anything.

    connect() calls this before it opens the database.
    """
    perms = StatePermissions()
    for path, _desired, is_db_file in _state_targets(db_path):
        mode = _mode_of(path)
        if mode is _ABSENT:
            continue
        if mode is None:
            perms.uninspectable.append(path)
            continue
        if _writable_by_others(path, mode):
            perms.writable.append((path, mode))
        if is_db_file and (mode & _GROUP_WORLD_READ):
            perms.readable.append((path, mode))
            perms.exposed_before_repair = True
    return perms


def _repair_state_permissions(db_path: Path) -> StatePermissions:
    """Set the directory to 0700 and the database files to 0600, then classify
    what is still not secure.

    Each change is verified by reading the mode again: on a filesystem without
    Unix modes, chmod can succeed and change nothing.
    """
    perms = StatePermissions()
    for path, desired, is_db_file in _state_targets(db_path):
        pre = _mode_of(path)
        if pre is _ABSENT:
            continue
        if pre is None:
            perms.uninspectable.append(path)
            continue
        if is_db_file and (pre & _GROUP_WORLD_READ):
            perms.exposed_before_repair = True
        final = pre
        if pre != desired:
            try:
                os.chmod(path, desired)
            except OSError as e:
                logger.warning(
                    "Could not restrict permissions on %s to %04o (currently %04o): %s",
                    path, desired, pre, e,
                )
            final = _mode_of(path)  # trust the filesystem, not chmod's return
            if final is _ABSENT:
                continue
            if final is None:
                perms.uninspectable.append(path)
                continue
            if final != pre:
                logger.info(
                    "Restricted permissions on %s from %04o to %04o", path, pre, final,
                )
        if _writable_by_others(path, final):
            perms.writable.append((path, final))
        elif is_db_file and (final & _GROUP_WORLD_READ):
            perms.readable.append((path, final))
    return perms


def _refusal_message(db_path: Path, perms: StatePermissions) -> str:
    """The actionable text for an :class:`InsecureStateStorage` at open."""
    files = " ".join(
        str(p) for p in (Path(f"{db_path}{s}") for s in _DB_FILE_SUFFIXES) if p.exists()
    ) or str(db_path)
    return (
        f"Refusing to open {db_path}: {'; '.join(perms.integrity_hazards)}. Another "
        f"user could have altered the state (accounts, actors, history), so it is "
        f"not repaired automatically. If you trust the contents, fix the modes "
        f"yourself (chmod 700 {db_path.parent}; chmod 600 {files}), then start again."
    )


async def check_database_file(db_path: Path) -> None:
    """The newer-schema guard (:func:`check_schema`) on the database file at
    ``db_path``, read-only and without migrating it.

    The gateway calls this to refuse before uvicorn starts. Step 1 of the
    state-file policy (:meth:`Database.connect`) comes first: when another user
    can write to a database file, a sidecar or the state directory, or a mode
    cannot be read, nothing in the files is trusted. Then this reads nothing,
    and the real open refuses the storage. A database that is missing or
    cannot be read is left to the real open as well, which reports the
    problem itself. With the override set, there is nothing to refuse, and
    the real open logs the warning.
    """
    if newer_schema_allowed() or not db_path.is_file():
        return
    pre = _inspect_state_permissions(db_path)
    if pre.writable or pre.uninspectable:
        return
    try:
        db = await aiosqlite.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
    except Exception:  # noqa: BLE001 — the real open reports it
        return
    try:
        await check_schema(db)
    finally:
        await db.close()


class Database(
    SessionStore,
    MessageStore,
    TaskStore,
    TaskLinkStore,
    TaskRelationStore,
    TaskStatusStore,
    PlanStore,
    NotificationStore,
    ObservationStore,
    ReplyRouteStore,
    UnseenPostStore,
    SourceStore,
    CronStore,
    SkillStore,
    McpStore,
    AuditStore,
    UsageStore,
    FileStore,
    WakeupStore,
    WorkflowRunStore,
    ReviewLoopStore,
    AccountStore,
    MaintenanceStore,
    AgentStore,
    OnboardingStore,
    PushSubscriptionStore,
    WidgetStateStore,
    LibraryProposalStore,
    ChatShareStore,
    PublishedArtifactStore,
    TourStore,
):
    """Async SQLite database wrapper.

    Provides connection management, write serialization, schema migrations,
    and all domain-specific data access methods via mixin inheritance.
    """

    def __init__(
        self,
        db_path: Path,
        workspace: Path | None = None,
        *,
        read_connections: int = DEFAULT_READ_CONNECTIONS,
        slow_statement_seconds: float = DEFAULT_SLOW_STATEMENT_SECONDS,
    ):
        self.db_path = db_path
        # Workspace root used to resolve task file_path values during FTS
        # reseed. Defaults to the DB's parent dir for backward compatibility,
        # but production passes the configured workspace (task files live in
        # the workspace, NOT next to the DB in ~/.nerve).
        self.workspace = workspace
        self._db: aiosqlite.Connection | None = None
        self._read_connections = read_connections
        self._slow_statement_seconds = slow_statement_seconds
        self._read_pool: ReadPool | None = None
        self._write_lock = asyncio.Lock()
        # Per-connection pragmas (see _DEFAULT_PRAGMAS). Copied per instance so
        # a caller or test can tune them before connect() (e.g. busy_timeout=0).
        self._pragmas: dict[str, object] = dict(_DEFAULT_PRAGMAS)
        self._system_actor: Actor | None = None
        # Each session's stored cause (sessions.caused_by_actor_id). Loaded at
        # connect and kept by create_session, get_session and delete_session;
        # a session's cause never changes. Read through session_cause().
        self._session_causes: dict[str, str | None] = {}
        # Actor ID to the kind and the last display name that
        # upsert_external_actor() wrote.
        self._external_actor_names: dict[str, tuple[str, str | None]] = {}
        # The state-file modes connect() found after its repair. The identity
        # bootstrap reads this before it stores a signing secret in the
        # database (nerve.migrate._refuse_insecure_secret_storage).
        self.state_permissions: StatePermissions = StatePermissions()

    @property
    def state_secured(self) -> bool:
        """Whether the state directory and database files are owner-only."""
        return self.state_permissions.secured

    async def _apply_pragmas(self) -> None:
        """Apply the connection pragmas (see :data:`_DEFAULT_PRAGMAS`).

        Pragma names and values are module-controlled constants, never user
        input, so interpolating them into the statement is safe.
        """
        for name, value in self._pragmas.items():
            await self.db.execute(f"PRAGMA {name}={value}")

    async def _journal_mode(self) -> str:
        """The journal mode the file is really in.

        The read connections need the write-ahead log: only there a read on
        one connection and a write on another do not wait for each other.
        SQLite keeps another mode where it cannot use the log (some network
        file systems, an in-memory database), and then every read stays on
        the main connection.
        """
        async with self.db.execute("PRAGMA journal_mode") as cursor:
            row = await cursor.fetchone()
        return str(row[0]).lower() if row else ""

    def _connect_options(self, role: str) -> dict:
        """Extra arguments for ``aiosqlite.connect``: the slow-statement log."""
        if self._slow_statement_seconds > 0:
            return {"factory": watched(role, self._slow_statement_seconds)}
        return {}

    async def _open_read_connection(self) -> aiosqlite.Connection:
        """Open one read-only connection to the database file (for the pool)."""
        conn = await aiosqlite.connect(
            f"{self.db_path.resolve().as_uri()}?mode=ro", uri=True,
            **self._connect_options("read"),
        )
        try:
            conn.row_factory = aiosqlite.Row
            for name in _READ_PRAGMAS:
                if name in self._pragmas:
                    async with conn.execute(f"PRAGMA {name}={self._pragmas[name]}"):
                        pass
        except BaseException:
            await conn.close()
            raise
        return conn

    async def connect(self) -> None:
        """Open the database connection, tune it, and apply migrations.

        Every opener goes through this state-file policy:

        1. If another user can write to a database file, a sidecar or the state
           directory, or a mode cannot be read, refuse to open. Another user may
           have changed the contents, so nothing is repaired.
        2. Set the directory to 0700 and the files to 0600, and verify the
           result. This also removes group write when the group contains only
           the owner, as a ``002`` umask with per-user groups gives.
        3. Migrate. If a database file was readable before step 2, delete the
           stored signing secret, which may have been copied.
        """
        # A new directory is created owner-only. An existing one is checked
        # below as it is.
        self.db_path.parent.mkdir(mode=_STATE_DIR_MODE, parents=True, exist_ok=True)
        pre = _inspect_state_permissions(self.db_path)
        if pre.writable or pre.uninspectable:
            raise InsecureStateStorage(_refusal_message(self.db_path, pre))
        if not self.db_path.exists():
            # Create the file owner-only before SQLite creates it with the
            # umask mode. SQLite gives the -wal/-shm sidecars the main file's
            # mode, so this covers them too.
            self.db_path.touch(mode=_DB_FILE_MODE)
        self._db = await aiosqlite.connect(
            str(self.db_path), **self._connect_options("main"),
        )
        # aiosqlite runs a non-daemon thread for the connection, and that thread
        # keeps the process alive. Close the connection on any failure below,
        # including cancellation.
        try:
            self._db.row_factory = aiosqlite.Row
            # Apply pragmas BEFORE migrations so the migration writes also run
            # under the tuned busy_timeout/synchronous settings and contend
            # politely.
            await self._apply_pragmas()
            # After journal_mode=WAL, so existing -wal/-shm files are included.
            self.state_permissions = _repair_state_permissions(self.db_path)
            if self.state_permissions.writable or self.state_permissions.uninspectable:
                # A backstop: the check before open covers the known cases.
                raise InsecureStateStorage(
                    _refusal_message(self.db_path, self.state_permissions)
                )
            exposed = (
                pre.exposed_before_repair or self.state_permissions.exposed_before_repair
            )
            if self.state_permissions.readable:
                logger.error(
                    "Database files are readable by other users and could not be "
                    "tightened: %s (expected %04o). No signing secret will be kept in "
                    "this database; the bootstrap refuses unless auth.jwt_secret is "
                    "configured.",
                    "; ".join(self.state_permissions.readable_hazards), _DB_FILE_MODE,
                )
            await run_migrations(self._db)
            await self._cache_system_actor()
            await self._cache_session_causes()
            # After migrations, so the table exists. A key that other users
            # could read is compromised.
            if exposed:
                await self._rotate_exposed_signing_secret()
            await self._check_fts_integrity()
            if self._read_connections > 0 and await self._journal_mode() == "wal":
                # Connections are opened when a read first needs one.
                self._read_pool = ReadPool(
                    self._read_connections, self._open_read_connection,
                )
        except BaseException:
            db, self._db = self._db, None
            self._system_actor = None
            self._session_causes = {}
            try:
                await db.close()
            except Exception as e:  # noqa: BLE001 — never mask the real failure
                logger.warning(
                    "Closing %s after a failed connect raised: %s", self.db_path, e,
                )
            raise

    async def _cache_system_actor(self) -> None:
        """Validate and cache the one system actor created by migrations.

        Called at connect, and again after the identity bootstrap changes the
        ID (:meth:`AccountStore._rekey_system_actor`).
        """
        async with self.db.execute(
            "SELECT id, display_name FROM actor_refs WHERE kind = 'system'"
        ) as cursor:
            rows = await cursor.fetchall()
        if len(rows) != 1:
            raise IdentityInvariantError(
                "actor identity is corrupt: expected exactly one "
                f"actor_refs(kind='system') row, found {len(rows)}"
            )
        actor_id = rows[0]["id"]
        if not isinstance(actor_id, str) or not actor_id:
            raise IdentityInvariantError(
                "actor identity is corrupt: the system actor has no invariant id"
            )
        self._system_actor = Actor(
            actor_id=actor_id,
            kind=ACTOR_KIND_SYSTEM,
            display_name=rows[0]["display_name"],
        )

    @property
    def system_actor(self) -> Actor:
        """The actor for autonomous work, validated and cached at connect.

        Schema triggers prevent a change to its id or kind. The one exception
        is the identity bootstrap at startup, which can give the system actor
        the ID of the agent's system principal before anything refers to it,
        and which then refreshes this cache. So no other caller has to read
        the row again.
        """
        if self._system_actor is None:
            raise RuntimeError("Database not connected. Call connect() first.")
        return self._system_actor

    @property
    def system_actor_id(self) -> str:
        """The migration-validated system actor id for this connection."""
        return self.system_actor.actor_id

    async def _rotate_exposed_signing_secret(self) -> None:
        """Delete a stored signing secret that other users could read, and
        unpin it if this process uses it.

        The key may have been copied, so fixing the file mode is not enough.
        Requests fail closed until the bootstrap generates and pins a new key.
        A database with no stored key has nothing to rotate.
        """
        from nerve.db.accounts import JWT_SECRET_NAME

        async with self.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='instance_secrets'"
        ) as cur:
            if await cur.fetchone() is None:
                return  # pre-v047 or a non-nerve database
        stored = await self._get_instance_secret(JWT_SECRET_NAME)
        if stored is None:
            return
        await self._delete_instance_secret(JWT_SECRET_NAME)
        logger.warning(
            "%s (or a sidecar) was readable by other users; the stored JWT signing "
            "secret is treated as compromised and has been retired. A fresh one is "
            "generated at bootstrap and existing sessions must re-authenticate. If "
            "this is not the daemon's own process and the daemon is running, restart "
            "it: it may still hold the retired key pinned until then.",
            self.db_path,
        )
        # A pinned copy of the deleted key would still verify tokens signed with
        # it. Imported here to keep the gateway module out of this import path.
        from nerve.gateway.auth import pinned_jwt_secret, unpin_jwt_secret

        if pinned_jwt_secret() == stored:
            unpin_jwt_secret()
            logger.warning(
                "The retired signing secret was the one pinned in this process; it "
                "has been unpinned, so requests fail closed until the bootstrap pins "
                "its replacement.",
            )

    async def close(self) -> None:
        """Close the read connections, then the main one.

        In that order, so that the main connection is the last one to close:
        only it can write the last of the write-ahead log into the database
        file. In a ``finally``, so that a cancellation of this call (a
        shutdown that is itself being cancelled) still closes the main
        connection: its thread would keep the process alive.
        """
        pool, self._read_pool = self._read_pool, None
        try:
            if pool is not None:
                await pool.close()
        finally:
            if self._db:
                db, self._db = self._db, None
                self._system_actor = None
                self._session_causes = {}
                self._external_actor_names.clear()
                await db.close()

    @property
    def db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("Database not connected. Call connect() first.")
        return self._db

    # -- Read path ----------------------------------------------------------

    @asynccontextmanager
    async def _read(
        self, sql: str, params: tuple | list = (),
    ) -> AsyncIterator[aiosqlite.Cursor]:
        """Run one read that can cover a large part of a table: a list, a
        statistic, a scan. Use it like ``self.db.execute`` in an ``async with``.

        The statement runs on a read-only connection of its own
        (:class:`nerve.db.connections.ReadPool`), so it holds up neither the
        statements of the main connection nor the commit of a write. It sees
        what was committed when it started. Inside a transaction of this task
        (``_atomic``, ``_read_snapshot``) it runs on the main connection
        instead, where it sees that transaction; so it does when the pool is
        off (``read_connections`` 0) or cannot open the file once more.

        When the body raises or is cancelled, the statement may still be
        running on the connection's thread (a cancelled fetch, a time limit
        around a fetch). The pool then interrupts it and closes that
        connection, so the caller does not wait for the statement.

        A lookup by key stays on ``self.db.execute``: it is quick anywhere, and
        only the main connection keeps its page cache from one statement to the
        next (SQLite empties a connection's cache when another one commits).
        """
        pool = self._read_pool
        conn = None
        if pool is not None and not _IN_TRANSACTION.get():
            conn = await pool.acquire()
        if conn is None:
            async with self.db.execute(sql, params) as cursor:
                yield cursor
            return
        clean = False
        try:
            cursor = await conn.execute(sql, params)
            yield cursor
            # Only after a body that ended normally. Closing the cursor waits
            # for a statement that is still running on the connection's thread.
            await cursor.close()
            clean = True
        finally:
            pool.release(conn, clean)

    # -- Write path ---------------------------------------------------------
    #
    # All writes on the single shared connection MUST go through ``_atomic()``
    # (multi-statement transactions) or ``_write()`` (single statements).
    # Both serialize under ``_write_lock`` and guarantee the connection is
    # never left inside an open transaction — on success they COMMIT, on any
    # error (including ``asyncio.CancelledError``) they ROLLBACK.
    #
    # Why this is load-bearing (production outage, 2026-07-06): a write task
    # was abandoned mid-transaction, leaving the shared connection inside an
    # open transaction pinned to a WAL read snapshot. A second process then
    # committed to the same DB file, making that snapshot stale. From that
    # moment every write on the shared connection failed *instantly* with
    # "database is locked" (SQLITE_BUSY_SNAPSHOT — the busy handler is
    # deliberately not invoked for snapshot conflicts, so ``busy_timeout``
    # does not apply), reads silently served the frozen snapshot, and nothing
    # ever called ROLLBACK — wedging the daemon for 10 hours until a restart.
    # ``_heal_leaked_txn()`` is the belt-and-suspenders guard that recovers
    # from that state even if some future code path leaks a transaction.

    @asynccontextmanager
    async def _atomic(self) -> AsyncIterator[None]:
        """Serialize a multi-statement write and make it a real transaction.

        Once a coroutine begins a multi-statement write, no other coroutine
        can interleave writes before the commit. The transaction begins before
        the body runs, so its reads and the writes based on them are one
        transaction against other connections too. The body's statements are
        committed on success and rolled back on any exception — including
        task cancellation — so a failed body neither half-commits nor leaves
        the shared connection inside an open (poisoned) transaction.

        Statements inside the body must use ``self.db.execute(...)`` directly
        (never ``_write()``, which would deadlock on the non-reentrant lock).
        """
        async with self._write_lock:
            await self._heal_leaked_txn()
            outer = _IN_TRANSACTION.get()
            _IN_TRANSACTION.set(True)
            try:
                # IMMEDIATE takes the database write lock before the first read.
                # A deferred BEGIN would pin a read snapshot that another
                # connection's commit turns into SQLITE_BUSY_SNAPSHOT.
                await self.db.execute("BEGIN IMMEDIATE")
                yield
                # Shield so a cancellation arriving mid-commit cannot abandon
                # a half-finished transaction: the inner task runs to
                # completion on aiosqlite's worker thread regardless.
                await asyncio.shield(self.db.commit())
            except BaseException:
                await self._rollback_quietly()
                raise
            finally:
                _IN_TRANSACTION.set(outer)

    @asynccontextmanager
    async def _read_snapshot(self) -> AsyncIterator[None]:
        """Run several reads against one snapshot of the database.

        A deferred BEGIN takes no write lock: the snapshot starts at the first
        read and lasts until the rollback at the end. The body must not write.
        The write lock of this connection is held, so no write on this
        connection can commit or end the transaction while the body runs.
        """
        async with self._write_lock:
            await self._heal_leaked_txn()
            outer = _IN_TRANSACTION.get()
            _IN_TRANSACTION.set(True)
            try:
                await self.db.execute("BEGIN")
                yield
            finally:
                _IN_TRANSACTION.set(outer)
                await self._rollback_quietly()

    async def _write(self, sql: str, params: tuple | list = ()) -> WriteResult:
        """Execute one write statement and commit, under the write lock.

        The single-statement counterpart of :meth:`_atomic` with the same
        guarantees: serialized against all other writers (so its commit can
        never flush someone else's in-flight transaction) and commit-or-
        rollback semantics (so an error or cancellation can never leave the
        connection mid-transaction).
        """
        async with self._write_lock:
            await self._heal_leaked_txn()
            try:
                cursor = await self.db.execute(sql, params)
                result = WriteResult(cursor.lastrowid, cursor.rowcount)
                await cursor.close()
                await asyncio.shield(self.db.commit())
                return result
            except BaseException:
                await self._rollback_quietly()
                raise

    async def _heal_leaked_txn(self) -> None:
        """Roll back a leaked open transaction on the shared connection.

        Called under ``_write_lock``. Every legitimate transaction commits or
        rolls back before releasing the lock, so ``in_transaction`` being true
        here means some code path abandoned a transaction (see the write-path
        comment above for the outage this causes). Recover loudly.
        """
        if self.db.in_transaction:
            logger.error(
                "Leaked open transaction detected on the shared connection — "
                "rolling back to prevent a wedged write path "
                "(SQLITE_BUSY_SNAPSHOT poisoning)",
            )
            await self._rollback_quietly()

    async def _rollback_quietly(self) -> None:
        """Best-effort ROLLBACK that never raises and survives cancellation."""
        try:
            await asyncio.shield(self.db.rollback())
        except asyncio.CancelledError:
            # The shielded rollback still runs to completion on the worker
            # thread; re-raise so the caller's cancellation proceeds.
            raise
        except Exception:
            logger.exception("Rollback failed on the shared connection")

    async def _check_fts_integrity(self) -> None:
        """FTS integrity check — runs every startup.

        If the tasks table and tasks_fts index are out of sync, reseed FTS
        from disk files (the source of truth).
        """
        async with self.db.execute("SELECT COUNT(*) FROM tasks") as cur:
            task_count = (await cur.fetchone())[0]
        async with self.db.execute("SELECT COUNT(*) FROM tasks_fts") as cur:
            fts_count = (await cur.fetchone())[0]
        if task_count != fts_count:
            logger.warning(
                "FTS index mismatch: %d tasks vs %d FTS entries — reseeding",
                task_count, fts_count,
            )
            # Read content from disk files (source of truth) instead of seeding
            # empty. Task file_path values are relative to the workspace root,
            # which is NOT the DB directory (~/.nerve) — fall back to it only
            # when no workspace was provided.
            workspace = (self.workspace or self.db_path.parent).expanduser()
            async with self._atomic():
                await self.db.execute("DELETE FROM tasks_fts")
                async with self.db.execute(
                    "SELECT id, title, file_path FROM tasks",
                ) as cur:
                    rows = await cur.fetchall()
                for row in rows:
                    content = ""
                    try:
                        fp = workspace / row["file_path"]
                        if fp.exists():
                            content = await asyncio.to_thread(
                                fp.read_text, encoding="utf-8",
                            )
                    except Exception as e:
                        logger.warning("Failed to read %s for FTS reseed: %s", row["file_path"], e)
                    await self.db.execute(
                        "INSERT INTO tasks_fts (task_id, title, content) VALUES (?, ?, ?)",
                        (row["id"], row["title"], content),
                    )
            logger.info("FTS reseeded with %d tasks (content from disk)", task_count)

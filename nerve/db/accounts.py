"""Internal storage for accounts, actor identity, and instance secrets."""

from __future__ import annotations

import re
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

class ActorKindConflict(ValueError):
    """An actor that the gateway names has a stored row of another kind."""


BOOTSTRAP_CREDENTIAL_SOURCES = ("config", "none")
CREDENTIAL_SOURCES = ("config", "local", "none")
JWT_SECRET_NAME = "jwt_secret"

# The trigger that keeps the ID of the system actor stable, and the statement
# that v047 creates it with, character for character. Only
# AccountStore._rekey_system_actor drops it, and it creates it again with
# this statement in the same transaction.
SYSTEM_ACTOR_ID_TRIGGER = "system_actor_id_cannot_change"
SYSTEM_ACTOR_ID_TRIGGER_SQL = """CREATE TRIGGER IF NOT EXISTS system_actor_id_cannot_change
BEFORE UPDATE OF id ON actor_refs
FOR EACH ROW WHEN OLD.kind = 'system' AND NEW.id IS NOT OLD.id
BEGIN
    SELECT RAISE(ABORT, 'the system actor id cannot change');
END;"""

# Every (table, column) that has a foreign key to actor_refs(id), read from
# the schema. A foreign key without a column list refers to the primary key,
# and PRAGMA foreign_key_list gives NULL for its "to" column.
ACTOR_REF_COLUMNS_SQL = """
SELECT m.name, p."from"
  FROM sqlite_master AS m
  JOIN pragma_foreign_key_list(m.name) AS p
 WHERE m.type = 'table'
   AND p."table" = 'actor_refs' COLLATE NOCASE
   AND (p."to" IS NULL OR p."to" = 'id' COLLATE NOCASE)
 ORDER BY m.name, p."from"
"""

SYSTEM_ACTOR_ID_TAKEN = "another actor already has the new ID"

# The ``instance_secrets`` row that records the system principal ID the
# system actor took. It is not a secret: ``instance_secrets`` is the existing
# name/value table for instance state. AccountStore._rekey_system_actor writes
# it in the same transaction as the change of the ID, and refuses every later
# different ID while it exists, so a database takes a system principal ID at
# most once. A backup made with ``--no-secrets`` keeps this row and deletes the
# secrets (nerve.backup._scrub_instance_secrets).
SYSTEM_PRINCIPAL_CLAIM_NAME = "system_principal_id"

# The ``instance_secrets`` row that marks a database whose state was moved
# here from another installation, so its system actor has an ID and a history
# from there. Nerve never writes ``true``: whatever moved the state does.
# While the value is ``true``, AccountStore._rekey_system_actor gives the
# system actor the system principal ID although rows refer to it: it changes
# those rows to the new ID and sets the value to ``false`` in the same
# transaction as the change of the ID, so a mark is used at most once. Any
# other value, and no row, mean that the mark is not set. Like the claim it
# is instance state, not a secret, but a backup made with ``--no-secrets``
# does not keep it: a restored database that lost the mark keeps its ID, as
# an unmarked one does.
SYSTEM_ACTOR_MIGRATION_NAME = "system_actor_migration_pending"
SYSTEM_ACTOR_MIGRATION_PENDING = "true"
SYSTEM_ACTOR_MIGRATION_DONE = "false"


def _already_claimed(claimed_id: str) -> str:
    return f"the system actor already took the ID {claimed_id} once, and its ID changes only once"

# Sentinel for "leave this field alone" in partial updates, distinct from None
# (which clears a nullable field).
_UNSET = object()


# Usernames are mutable lookup keys, never actor identities. ASCII-only storage
# makes SQLite's NOCASE uniqueness complete.
USERNAME_PATTERN = r"^[a-z0-9][a-z0-9._-]{1,31}$"
_USERNAME_RE = re.compile(USERNAME_PATTERN)
USERNAME_MIN_LENGTH = 2
USERNAME_MAX_LENGTH = 32

# Token subjects and authority-like/path names must not become logins.
RESERVED_USERNAMES = frozenset({
    "user",
    "admin",
    "system",
    "nerve",
    "agent-system",
    "backend-agent",
    "external-agent-mcp",
    "root",
    "me",
})


class AccountError(ValueError):
    """A rule about accounts was broken. Ingress turns these into 4xx."""


class InvalidUsernameError(AccountError):
    """The username is empty, too short or long, or outside the character set."""


class ReservedUsernameError(AccountError):
    """The username is one this instance keeps for itself."""


class UsernameTakenError(AccountError):
    """Another account already has this username (compared case-insensitively)."""


class PasswordlessInstanceError(AccountError):
    """A second account cannot exist while the first has no password."""


class UnnamedAccountError(AccountError):
    """An existing account needs a username before a second can exist."""


class NotClaimableError(AccountError):
    """The claim target is not exactly one unsecured account."""


class LastAccountError(AccountError):
    """The last enabled account cannot be disabled."""


def normalise_username(raw: str | None) -> str:
    """Strip, lower-case and validate a username, or raise."""
    if raw is None:
        raise InvalidUsernameError("A username is required")
    candidate = str(raw).strip().lower()
    if not candidate:
        raise InvalidUsernameError("A username is required")
    if not _USERNAME_RE.match(candidate):
        raise InvalidUsernameError(
            f"Usernames are {USERNAME_MIN_LENGTH}–{USERNAME_MAX_LENGTH} characters, "
            "start with a letter or digit, and may otherwise contain letters, "
            "digits, '.', '_' and '-'."
        )
    if candidate in RESERVED_USERNAMES:
        raise ReservedUsernameError(f"'{candidate}' is reserved; choose another username")
    return candidate


@dataclass(frozen=True, slots=True)
class LoginState:
    """Non-identifying facts shared by login and legacy-token resolution."""

    single_account: bool
    # A named account without a credential is still passwordless.
    passwordless: bool
    # An ``instance_setup`` row exists.
    setup_complete: bool
    sole_account_id: str | None = None


def login_state_from(accounts: list[dict], *, setup_complete: bool) -> LoginState:
    """Build login state from rows a caller may already need for timing."""
    if len(accounts) != 1:
        return LoginState(
            single_account=False, passwordless=False, setup_complete=setup_complete,
        )
    sole = accounts[0]
    return LoginState(
        single_account=True,
        passwordless=sole["credential_source"] == "none",
        setup_complete=setup_complete,
        sole_account_id=sole["id"],
    )


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _new_id() -> str:
    return str(uuid.uuid4())


def _account(row) -> dict:
    value = dict(row)
    value["enabled"] = bool(value["enabled"])
    return value


@dataclass(frozen=True)
class BootstrapAccount:
    created: bool
    account_id: str | None = None
    actor_id: str | None = None


@dataclass(frozen=True)
class SystemActorRekey:
    """The result of :meth:`AccountStore._rekey_system_actor` or of
    :meth:`AccountStore._preview_system_actor_rekey`."""

    # The stored ID of the system actor before the call, and the ID after it.
    # For a preview, ``actor_id`` is the ID that the change would give.
    previous_id: str
    actor_id: str
    # Why the ID did not change, or ``None``.
    blocker: str | None = None
    # True when the change includes the rows that refer to the system actor,
    # because the database is marked as migrated
    # (:data:`SYSTEM_ACTOR_MIGRATION_NAME`).
    migrated: bool = False
    # How many references the change gave the new ID: one for each column of
    # a row that held the old ID. Zero for a preview.
    moved_references: int = 0

    @property
    def changed(self) -> bool:
        return self.previous_id != self.actor_id


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


@dataclass(frozen=True)
class _Probe:
    """One check that must find no row before the system actor gets a new ID."""

    sql: str
    params: tuple[str]
    # The checked column, as ``table.column``.
    label: str
    # Why the ID cannot change when the query returns a row.
    reason: str

    def failure(self, error: Exception) -> str:
        """Why the ID cannot change when the query cannot run."""
        return f"the check of {self.label} could not run ({error})"


def _rekey_probes(
    columns: list[tuple[str, str]], current_id: str, new_id: str,
) -> list[_Probe]:
    """The checks that must all find no row before the system actor gets a new ID.

    ``columns`` comes from :data:`ACTOR_REF_COLUMNS_SQL`, so the names are
    from the schema, never from a caller. Each comparison uses ``COLLATE
    BINARY``, as the foreign key does with ``actor_refs.id``, so the declared
    collation of a column is never loaded.

    For a database that is marked as migrated, the callers give no columns:
    the rows that refer to the current ID change with it, so only the check
    that no other actor has the new ID remains.
    """
    probes = [
        _Probe(
            "SELECT 1 FROM actor_refs WHERE id COLLATE BINARY = ? LIMIT 1",
            (new_id,), "actor_refs.id", SYSTEM_ACTOR_ID_TAKEN,
        ),
    ]
    for table, column in columns:
        probes.append(_Probe(
            f"SELECT 1 FROM {_quote_identifier(table)} "
            f"WHERE {_quote_identifier(column)} COLLATE BINARY = ? LIMIT 1",
            (current_id,),
            f"{table}.{column}",
            f"{table}.{column} refers to the current ID",
        ))
    return probes


class AccountStore:
    """Database mixin; callers use higher-level account and identity services."""

    # -- actor_refs ----------------------------------------------------------

    # An actor row plus the login name of the account behind it, so a label can
    # fall back to the username when no display name is set. ``accounts.actor_id``
    # is UNIQUE, so the join never multiplies rows; the system actor and an
    # account without a username read ``NULL``.
    _ACTOR_REF_SELECT = (
        "SELECT r.*, a.username FROM actor_refs r "
        "LEFT JOIN accounts a ON a.actor_id = r.id"
    )

    async def get_actor_ref(self, actor_id: str) -> dict | None:
        async with self.db.execute(
            f"{self._ACTOR_REF_SELECT} WHERE r.id = ?", (actor_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def list_actor_refs(self, *, kind: str | None = None) -> list[dict]:
        if kind is None:
            sql, params = f"{self._ACTOR_REF_SELECT} ORDER BY r.created_at, r.id", ()
        else:
            sql = f"{self._ACTOR_REF_SELECT} WHERE r.kind = ? ORDER BY r.created_at, r.id"
            params = (kind,)
        async with self.db.execute(sql, params) as cursor:
            return [dict(row) async for row in cursor]

    async def update_actor_profile(
        self,
        actor_id: str,
        *,
        display_name: str | None | object = _UNSET,
    ) -> dict | None:
        """Rename an actor without rewriting authorship references."""
        if display_name is _UNSET:
            return await self.get_actor_ref(actor_id)
        await self._write(
            "UPDATE actor_refs SET display_name = ? WHERE id = ?",
            (display_name, actor_id),
        )
        return await self.get_actor_ref(actor_id)

    async def upsert_external_actor(
        self, actor_id: str, display_name: str | None, *, kind: str = "human",
    ) -> None:
        """Add an actor that the gateway names, or write its new name.

        *kind* is ``human`` for a person and ``agent`` for another agent
        (see :mod:`nerve.identity`). ``_external_actor_names`` holds the kind
        and the last name written for each ID in this process. When both are
        the same, no statement runs, so a normal request does not take the
        SQLite write lock.

        Raises :class:`sqlite3.IntegrityError` for the system actor's ID: the
        trigger ``system_actor_cannot_be_replaced`` aborts the insert. Raises
        :class:`ActorKindConflict`, and writes nothing, when the row of the ID
        has another kind: an ID never changes its kind.
        """
        written = self._external_actor_names
        if written.get(actor_id) == (kind, display_name):
            return
        await self._write(
            """INSERT INTO actor_refs (id, kind, display_name, created_at)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET display_name = excluded.display_name
               WHERE actor_refs.kind = excluded.kind
                 AND actor_refs.display_name IS NOT excluded.display_name""",
            (actor_id, kind, display_name, _now()),
        )
        async with self.db.execute(
            "SELECT kind FROM actor_refs WHERE id = ?", (actor_id,)
        ) as cursor:
            row = await cursor.fetchone()
        if row is None or row[0] != kind:
            raise ActorKindConflict(f"actor {actor_id} is not of kind {kind!r}")
        written[actor_id] = (kind, display_name)

    async def ensure_external_actor(
        self, actor_id: str, display_name: str | None = None,
    ) -> str | None:
        """Add a human actor that the gateway names, and return its display name.

        For an event that names a person, such as a hosted channel message.
        *display_name* is the name that the event gives the person. It is
        written only when the row has no name, so a name that a web request
        stored stays.

        Raises :class:`sqlite3.IntegrityError` for the system actor's ID: the
        trigger ``system_actor_cannot_be_replaced`` aborts the insert. Raises
        :class:`ActorKindConflict`, and writes nothing, when the row of the ID
        is not a person (another agent): such an ID never acts as a person.
        """
        await self._write(
            """INSERT INTO actor_refs (id, kind, display_name, created_at)
               VALUES (?, 'human', ?, ?)
               ON CONFLICT(id) DO UPDATE SET display_name = excluded.display_name
               WHERE actor_refs.kind = 'human'
                 AND actor_refs.display_name IS NULL
                 AND excluded.display_name IS NOT NULL""",
            (actor_id, display_name or None, _now()),
        )
        async with self.db.execute(
            "SELECT display_name, kind FROM actor_refs WHERE id = ?", (actor_id,)
        ) as cursor:
            row = await cursor.fetchone()
        if row is not None and row[1] != "human":
            raise ActorKindConflict(f"actor {actor_id} is not a person")
        return row[0] if row else None

    # -- system actor ID -----------------------------------------------------

    async def _actor_ref_columns(self) -> list[tuple[str, str]]:
        """Every ``(table, column)`` with a foreign key to ``actor_refs(id)``.

        Read from the schema, so a column that a later migration adds is
        included without a change here.
        """
        async with self.db.execute(ACTOR_REF_COLUMNS_SQL) as cursor:
            return [(row[0], row[1]) async for row in cursor]

    async def _system_actor_rekey_blocker(
        self, current_id: str, new_id: str, *, migrated: bool = False,
    ) -> str | None:
        """Why the system actor cannot change from ``current_id`` to ``new_id``.

        ``None`` when no actor has ``new_id`` and no column with a foreign key
        to ``actor_refs`` holds ``current_id``. A check that cannot run is a
        reason too, so the ID changes only when every check found no row.
        With ``migrated``, a row that holds ``current_id`` is no reason: the
        change gives it the new ID.
        """
        columns = [] if migrated else await self._actor_ref_columns()
        for probe in _rekey_probes(columns, current_id, new_id):
            try:
                async with self.db.execute(probe.sql, probe.params) as cursor:
                    found = await cursor.fetchone() is not None
            except sqlite3.Error as e:
                return probe.failure(e)
            if found:
                return probe.reason
        return None

    async def _decide_system_actor_rekey(
        self, new_id: str,
    ) -> tuple[str, str | None, bool]:
        """Read the stored system actor ID and decide whether it can become ``new_id``.

        Call inside a transaction. Returns ``(stored_id, blocker, migrated)``.
        The ID changes at most once: a recorded claim
        (:data:`SYSTEM_PRINCIPAL_CLAIM_NAME`) refuses every different ID, also
        from a process that opened the database after the change. Without a
        claim, the stored ID must still be the ID that this connection has
        cached: when another connection changed it, this one does not change
        it again, because the other connection uses the ID it set.

        ``migrated`` is true when the database is marked as migrated
        (:data:`SYSTEM_ACTOR_MIGRATION_NAME`) and the decision used the mark:
        rows that refer to the stored ID did not count as a blocker, so a
        change must give them the new ID.
        """
        async with self.db.execute(
            "SELECT id FROM actor_refs WHERE kind = 'system'"
        ) as cursor:
            row = await cursor.fetchone()
        if row is None:
            from nerve.db.base import IdentityInvariantError

            raise IdentityInvariantError("actor identity is corrupt: there is no system actor")
        stored_id = row[0]
        if stored_id == new_id:
            return stored_id, None, False
        claimed_id = await self._get_instance_secret(SYSTEM_PRINCIPAL_CLAIM_NAME)
        if claimed_id is not None:
            return stored_id, _already_claimed(claimed_id), False
        cached_id = self.system_actor_id
        if stored_id != cached_id:
            return stored_id, (
                f"another process changed the ID from {cached_id} to {stored_id} "
                "after this process read it"
            ), False
        migrated = (
            await self._get_instance_secret(SYSTEM_ACTOR_MIGRATION_NAME)
            == SYSTEM_ACTOR_MIGRATION_PENDING
        )
        blocker = await self._system_actor_rekey_blocker(
            stored_id, new_id, migrated=migrated,
        )
        return stored_id, blocker, migrated

    async def _move_actor_references(self, previous_id: str, new_id: str) -> int:
        """Give ``new_id`` to every row that refers to ``previous_id``.

        Call inside the transaction that changes the ID. The columns are the
        ones that :meth:`_system_actor_rekey_blocker` checks, read from the
        schema. Returns the number of references changed: a row with the ID
        in two columns counts twice.
        """
        moved = 0
        for table, column in await self._actor_ref_columns():
            name = _quote_identifier(column)
            cursor = await self.db.execute(
                f"UPDATE {_quote_identifier(table)} SET {name} = ? "
                f"WHERE {name} COLLATE BINARY = ?",
                (new_id, previous_id),
            )
            moved += cursor.rowcount
            await cursor.close()
        return moved

    async def _rekey_system_actor(self, new_id: str) -> SystemActorRekey:
        """Give the system actor ``new_id`` while no row refers to it.

        One transaction reads the stored ID again, checks it with
        :meth:`_decide_system_actor_rekey`, drops
        ``system_actor_id_cannot_change``, changes the ID, creates the trigger
        again with :data:`SYSTEM_ACTOR_ID_TRIGGER_SQL`, and records the claim
        (:data:`SYSTEM_PRINCIPAL_CLAIM_NAME`). A failure rolls back all of it,
        so no other transaction sees the table without the trigger, or the new
        ID without the claim. When a blocker exists, nothing changes and the
        result names it. The result gives the IDs of this transaction. The
        cached :attr:`system_actor` is read again in all cases.

        A database that is marked as migrated
        (:data:`SYSTEM_ACTOR_MIGRATION_NAME`) takes the ID although rows refer
        to the system actor. The same transaction gives those rows the new ID
        and sets the mark to :data:`SYSTEM_ACTOR_MIGRATION_DONE`. The foreign
        keys are checked at its commit: when a row still refers to the old
        ID, or the database refuses a statement of the change, nothing
        changes, the mark stays, and the result names the reason. So a
        database that cannot take the change still starts.
        """
        previous_id, blocker, migrated = "", None, False
        changed, moved = False, 0
        try:
            async with self._atomic():
                previous_id, blocker, migrated = await self._decide_system_actor_rekey(new_id)
                changed = previous_id != new_id and blocker is None
                if changed:
                    if migrated:
                        # The parent row changes before the rows that refer
                        # to it. SQLite ends this setting at the commit or
                        # rollback.
                        await self.db.execute("PRAGMA defer_foreign_keys = ON")
                    await self.db.execute(f"DROP TRIGGER IF EXISTS {SYSTEM_ACTOR_ID_TRIGGER}")
                    await self.db.execute(
                        "UPDATE actor_refs SET id = ? WHERE id = ? AND kind = 'system'",
                        (new_id, previous_id),
                    )
                    if migrated:
                        moved = await self._move_actor_references(previous_id, new_id)
                        await self.db.execute(
                            "UPDATE instance_secrets SET value = ? WHERE name = ?",
                            (SYSTEM_ACTOR_MIGRATION_DONE, SYSTEM_ACTOR_MIGRATION_NAME),
                        )
                    await self.db.execute(SYSTEM_ACTOR_ID_TRIGGER_SQL)
                    await self.db.execute(
                        "INSERT INTO instance_secrets (name, value) VALUES (?, ?)",
                        (SYSTEM_PRINCIPAL_CLAIM_NAME, new_id),
                    )
        except sqlite3.Error as e:
            # Without the mark, an error is a defect and stops the caller, as
            # before. With it, the old ID stays and the start goes on.
            if not (changed and migrated):
                raise
            changed, moved = False, 0
            blocker = f"the rows that refer to the current ID could not get the new ID ({e})"
        await self._cache_system_actor()
        return SystemActorRekey(
            previous_id, new_id if changed else previous_id, blocker,
            migrated=changed and migrated, moved_references=moved,
        )

    async def _preview_system_actor_rekey(self, new_id: str) -> SystemActorRekey:
        """What :meth:`_rekey_system_actor` would do, from one snapshot, with no write."""
        async with self._read_snapshot():
            previous_id, blocker, migrated = await self._decide_system_actor_rekey(new_id)
        changed = previous_id != new_id and blocker is None
        actor_id = new_id if blocker is None else previous_id
        return SystemActorRekey(previous_id, actor_id, blocker, migrated=changed and migrated)

    # -- accounts ------------------------------------------------------------

    async def get_account(self, account_id: str) -> dict | None:
        async with self.db.execute(
            "SELECT * FROM accounts WHERE id = ?", (account_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return _account(row) if row else None

    async def get_account_by_actor(self, actor_id: str) -> dict | None:
        async with self.db.execute(
            "SELECT * FROM accounts WHERE actor_id = ?", (actor_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return _account(row) if row else None

    async def get_account_by_username(self, username: str) -> dict | None:
        """Case-insensitive lookup, matching the unique index."""
        async with self.db.execute(
            "SELECT * FROM accounts WHERE username = ? COLLATE NOCASE", (username,)
        ) as cursor:
            row = await cursor.fetchone()
            return _account(row) if row else None

    async def list_accounts(self, *, include_disabled: bool = True) -> list[dict]:
        sql = "SELECT * FROM accounts"
        if not include_disabled:
            sql += " WHERE enabled = 1"
        sql += " ORDER BY created_at, id"
        async with self.db.execute(sql) as cursor:
            return [_account(row) async for row in cursor]

    async def count_accounts(self, *, enabled_only: bool = False) -> int:
        sql = "SELECT COUNT(*) FROM accounts"
        if enabled_only:
            sql += " WHERE enabled = 1"
        async with self.db.execute(sql) as cursor:
            return (await cursor.fetchone())[0]

    async def _count_accounts(self) -> int:
        async with self.db.execute("SELECT COUNT(*) FROM accounts") as cursor:
            return (await cursor.fetchone())[0]

    async def _account_rows(self) -> list[dict]:
        async with self.db.execute(
            "SELECT * FROM accounts ORDER BY created_at, id"
        ) as cursor:
            return [_account(row) async for row in cursor]

    async def _account_identity(self, account_id: str) -> dict | None:
        """The request-resolution fields for one account, or ``None``."""
        async with self.db.execute(
            """SELECT a.id AS account_id, a.enabled,
                      r.id AS actor_id, r.kind AS actor_kind, r.display_name
                 FROM accounts a
                 LEFT JOIN actor_refs r ON r.id = a.actor_id
                WHERE a.id = ?""",
            (account_id,),
        ) as cursor:
            row = await cursor.fetchone()
        if row is None:
            return None
        value = dict(row)
        value["enabled"] = bool(value["enabled"])
        return value

    async def _sole_account_identity(self) -> dict | None:
        """The request-resolution fields when exactly one account exists."""
        async with self.db.execute(
            """SELECT a.id AS account_id, a.enabled,
                      r.id AS actor_id, r.kind AS actor_kind, r.display_name
                 FROM accounts a
                 LEFT JOIN actor_refs r ON r.id = a.actor_id
                ORDER BY a.created_at, a.id
                LIMIT 2"""
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        if len(rows) != 1:
            return None
        rows[0]["enabled"] = bool(rows[0]["enabled"])
        return rows[0]

    async def _bootstrap_first_account(
        self, *, credential_source: str, display_name: str | None = None,
    ) -> BootstrapAccount:
        """Create the first human account atomically; never recreate one."""
        if credential_source not in BOOTSTRAP_CREDENTIAL_SOURCES:
            raise ValueError(
                "bootstrap credential_source must be one of "
                f"{BOOTSTRAP_CREDENTIAL_SOURCES}, "
                f"got {credential_source!r}"
            )
        async with self._atomic():
            if await self._count_accounts():
                return BootstrapAccount(created=False)
            actor_id, account_id, now = _new_id(), _new_id(), _now()
            await self.db.execute(
                """INSERT INTO actor_refs (id, kind, display_name, created_at)
                   VALUES (?, 'human', ?, ?)""",
                (actor_id, display_name, now),
            )
            await self.db.execute(
                """INSERT INTO accounts
                       (id, actor_id, username, credential_source, credential,
                        enabled, created_at)
                   VALUES (?, ?, NULL, ?, NULL, 1, ?)""",
                (account_id, actor_id, credential_source, now),
            )
        return BootstrapAccount(True, account_id, actor_id)

    async def _set_bootstrap_credential_source(
        self, account_id: str, credential_source: str,
    ) -> None:
        if credential_source not in ("config", "none"):
            raise ValueError("bootstrap credentials must remain in configuration")
        await self._write(
            "UPDATE accounts SET credential_source = ?, credential = NULL WHERE id = ?",
            (credential_source, account_id),
        )

    # -- account management --------------------------------------------------
    # Guards share their BEGIN IMMEDIATE transaction with the mutation. Accounts
    # are disabled, never deleted, so single-account relaxations cannot return.

    async def login_state(self) -> LoginState:
        """The account-shaped facts that decide how a caller may log in.

        One read, one predicate — see :class:`LoginState`. ``passwordless``
        keys off ``credential_source = 'none'``; a ``config`` row counts as
        having a credential because the startup mirror keeps that value in step
        with ``auth.password_hash``. A row remains on ``config`` only while a
        configured hash exists, and startup copies that hash to ``local``.
        """
        return login_state_from(
            await self.list_accounts(),
            setup_complete=await self.setup_completed(),
        )

    async def setup_completed(self) -> bool:
        """Whether ``instance_setup`` records a completed setup."""
        async with self.db.execute("SELECT 1 FROM instance_setup") as cursor:
            return await cursor.fetchone() is not None

    async def _record_setup_complete(self) -> None:
        """Mark setup complete. Call inside the caller's write transaction."""
        await self.db.execute(
            "INSERT OR IGNORE INTO instance_setup (id, completed_at) VALUES (1, ?)",
            (_now(),),
        )

    async def complete_passwordless_setup(
        self, *, invalidate_secret_name: str | None = None,
    ) -> bool:
        """Record the installer's passwordless choice. Checks no setup token.

        Returns ``False`` unless exactly one account exists and it has no
        credential. The caller checks ``auth.password_hash``.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT credential_source FROM accounts"
            ) as cursor:
                rows = [row[0] async for row in cursor]
            if rows != ["none"]:
                return False
            await self._record_setup_complete()
            if invalidate_secret_name is not None:
                await self._secure_delete_secret_in_transaction(invalidate_secret_name)
        return True

    async def _secure_delete_secret_in_transaction(self, name: str) -> None:
        await self.db.execute("PRAGMA secure_delete=ON")
        try:
            await self.db.execute(
                "DELETE FROM instance_secrets WHERE name = ?", (name,),
            )
        finally:
            await self.db.execute("PRAGMA secure_delete=OFF")

    async def create_managed_account(
        self,
        *,
        username: str,
        credential: str,
        display_name: str | None = None,
    ) -> dict:
        """Atomically create a human actor and its password-bearing account."""
        username = normalise_username(username)
        if not credential:
            raise AccountError("A new account needs a password")

        actor_id, account_id = _new_id(), _new_id()
        async with self._atomic():
            async with self.db.execute(
                "SELECT username, credential_source FROM accounts"
            ) as cursor:
                existing = [dict(row) async for row in cursor]

            if len(existing) == 1 and existing[0]["credential_source"] == "none":
                raise PasswordlessInstanceError(
                    "This instance is passwordless, so a second account could not "
                    "be told apart from the first. Set a password on the existing "
                    "account before adding anyone."
                )
            if existing and any(not row["username"] for row in existing):
                raise UnnamedAccountError(
                    "An existing account has no username, and an account without "
                    "one cannot be logged into once a second account exists. Give "
                    "the existing account a username first."
                )

            async with self.db.execute(
                "SELECT 1 FROM accounts WHERE username = ? COLLATE NOCASE", (username,)
            ) as cursor:
                if await cursor.fetchone() is not None:
                    raise UsernameTakenError(
                        f"The username '{username}' is already taken"
                    )

            now = _now()
            await self.db.execute(
                """INSERT INTO actor_refs (id, kind, display_name, created_at)
                   VALUES (?, 'human', ?, ?)""",
                (actor_id, display_name, now),
            )
            try:
                await self.db.execute(
                    """INSERT INTO accounts
                           (id, actor_id, username, credential_source, credential,
                            enabled, created_at)
                       VALUES (?, ?, ?, 'local', ?, 1, ?)""",
                    (account_id, actor_id, username, credential, now),
                )
            except sqlite3.IntegrityError as e:
                # The unique index is the real arbiter of the check above: two
                # processes racing on the same name are serialised by it, not by
                # the SELECT. The actor insert rolls back with this.
                raise UsernameTakenError(
                    f"The username '{username}' is already taken"
                ) from e

        return await self.get_account(account_id)  # type: ignore[return-value]

    async def update_account_login(
        self,
        account_id: str,
        *,
        username: str | object = _UNSET,
        credential: str | object = _UNSET,
    ) -> dict | None:
        """Change a username and/or move its password to the account row."""
        sets: list[str] = []
        params: list = []
        if username is not _UNSET:
            normalised = normalise_username(username)  # type: ignore[arg-type]
            sets.append("username = ?")
            params.append(normalised)
        if credential is not _UNSET:
            if not credential:
                raise AccountError("A password is required")
            sets.append("credential_source = 'local'")
            sets.append("credential = ?")
            params.append(credential)
        if not sets:
            return await self.get_account(account_id)

        async with self._atomic():
            async with self.db.execute(
                "SELECT 1 FROM accounts WHERE id = ?", (account_id,)
            ) as cursor:
                if await cursor.fetchone() is None:
                    return None
            params.append(account_id)
            try:
                await self.db.execute(
                    f"UPDATE accounts SET {', '.join(sets)} WHERE id = ?", tuple(params),
                )
            except sqlite3.IntegrityError as e:
                raise UsernameTakenError("That username is already taken") from e
        return await self.get_account(account_id)

    async def replace_credential_if_unchanged(
        self, account_id: str, *, expected: str, credential: str,
    ) -> bool:
        """Replace a local hash only if its source and value are unchanged."""
        if not expected or not credential:
            raise AccountError("both the expected and the new credential are required")
        result = await self._write(
            """UPDATE accounts
                  SET credential = ?
                WHERE id = ? AND credential = ? AND credential_source = 'local'""",
            (credential, account_id, expected),
        )
        return result.rowcount > 0

    async def set_account_credential_if_source(
        self,
        account_id: str,
        *,
        expected_source: str,
        credential_source: str,
        credential: str | None = None,
    ) -> bool:
        """Move a credential only while its source is still the one observed."""
        for source in (expected_source, credential_source):
            if source not in CREDENTIAL_SOURCES:
                raise ValueError(
                    f"credential_source must be one of {CREDENTIAL_SOURCES}, "
                    f"got {source!r}"
                )
        if credential_source == "local":
            if not credential:
                raise ValueError(
                    "credential is required when moving to credential_source='local'"
                )
        else:
            credential = None
        result = await self._write(
            """UPDATE accounts
                  SET credential_source = ?, credential = ?
                WHERE id = ? AND credential_source = ?""",
            (credential_source, credential, account_id, expected_source),
        )
        return result.rowcount > 0

    async def claim_sole_account(
        self,
        *,
        username: str | None,
        credential: str | None,
        display_name: str | None = None,
        invalidate_secret_name: str | None = None,
    ) -> dict:
        """Atomically complete setup on exactly one unclaimed account.

        ``credential=None`` is the passwordless choice, and then ``username`` is
        optional. One transaction checks the precondition, writes the account
        and display name, records setup as complete and deletes
        ``invalidate_secret_name``. Of two concurrent claims, the loser raises
        :class:`NotClaimableError`.

        The caller must check the setup token first.
        """
        if credential is not None and not credential:
            raise AccountError("A password is required")
        if credential is not None or (username is not None and username.strip()):
            username = normalise_username(username)
        else:
            username = None

        async with self._atomic():
            async with self.db.execute(
                "SELECT id, actor_id, credential_source FROM accounts"
            ) as cursor:
                rows = [dict(row) async for row in cursor]
            if len(rows) != 1:
                raise NotClaimableError(
                    "Claiming is for an install with exactly one account; this "
                    f"one has {len(rows)}."
                )
            account = rows[0]
            if account["credential_source"] != "none":
                raise NotClaimableError(
                    "This account already has a password, so it has been claimed "
                    "already. Sign in instead."
                )
            if await self.setup_completed():
                raise NotClaimableError(
                    "Setup of this instance is already complete. Sign in instead."
                )

            if credential is not None:
                sql = """UPDATE accounts
                            SET username = ?, credential_source = 'local',
                                credential = ?
                          WHERE id = ?"""
                params: tuple = (username, credential, account["id"])
            else:
                sql = """UPDATE accounts
                            SET username = COALESCE(?, username)
                          WHERE id = ?"""
                params = (username, account["id"])
            try:
                await self.db.execute(sql, params)
            except sqlite3.IntegrityError as e:  # pragma: no cover - one account
                raise UsernameTakenError(
                    f"The username '{username}' is already taken"
                ) from e
            if display_name is not None:
                await self.db.execute(
                    "UPDATE actor_refs SET display_name = ? WHERE id = ?",
                    (display_name or None, account["actor_id"]),
                )
            await self._record_setup_complete()
            if invalidate_secret_name is not None:
                await self._secure_delete_secret_in_transaction(invalidate_secret_name)
        return await self.get_account(account["id"])  # type: ignore[return-value]

    async def disable_account(self, account_id: str) -> dict | None:
        """Idempotently disable an account unless it is the last enabled one."""
        async with self._atomic():
            account = await self.get_account(account_id)
            if account is None:
                return None
            if not account["enabled"]:
                return account
            cursor = await self.db.execute(
                """UPDATE accounts
                      SET enabled = 0
                    WHERE id = ? AND enabled = 1
                      AND (SELECT COUNT(*) FROM accounts WHERE enabled = 1) > 1""",
                (account_id,),
            )
            changed = cursor.rowcount
            await cursor.close()
            if not changed:
                raise LastAccountError(
                    "This is the last enabled account. Disabling it would lock "
                    "everybody out, so it is refused — add another account first, "
                    "or disable a different one."
                )
        return await self.get_account(account_id)

    async def enable_account(self, account_id: str) -> dict | None:
        """Re-enable an account. Idempotent; ``None`` if there is no such account."""
        async with self._atomic():
            account = await self.get_account(account_id)
            if account is None:
                return None
            if account["enabled"]:
                return account
            await self.db.execute(
                "UPDATE accounts SET enabled = 1 WHERE id = ?",
                (account_id,),
            )
        return await self.get_account(account_id)

    async def _get_instance_secret(self, name: str) -> str | None:
        async with self.db.execute(
            "SELECT value FROM instance_secrets WHERE name = ?", (name,)
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else None

    async def _ensure_instance_secret(self, name: str, value: str) -> str:
        """Store once so concurrent secret generators converge."""
        await self._write(
            "INSERT OR IGNORE INTO instance_secrets (name, value) VALUES (?, ?)",
            (name, value),
        )
        stored = await self._get_instance_secret(name)
        return stored if stored is not None else value

    async def _delete_instance_secret(self, name: str) -> bool:
        """Retire a secret without leaving its value in freed SQLite pages."""
        async with self._atomic():
            await self.db.execute("PRAGMA secure_delete=ON")
            try:
                cursor = await self.db.execute(
                    "DELETE FROM instance_secrets WHERE name = ?", (name,)
                )
                deleted = cursor.rowcount > 0
                await cursor.close()
            finally:
                await self.db.execute("PRAGMA secure_delete=OFF")
        return deleted


def _read_only(db_path: Path) -> sqlite3.Connection | None:
    db_path = Path(db_path)
    if not db_path.is_file():
        return None
    try:
        return sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return None


def read_instance_secret(db_path: Path, name: str) -> str:
    """Read a daemon-held secret from another process, or return ``""``."""
    conn = _read_only(db_path)
    if conn is None:
        return ""
    try:
        row = conn.execute(
            "SELECT value FROM instance_secrets WHERE name = ?", (name,)
        ).fetchone()
        return str(row[0]) if row and row[0] else ""
    except sqlite3.Error:
        return ""
    finally:
        conn.close()


def read_system_actor_id(db_path: Path) -> str | None:
    """Read the system actor ID from another process, or return ``None``.

    ``None`` when the database does not exist, cannot be read, or does not
    hold exactly one system actor.
    """
    conn = _read_only(db_path)
    if conn is None:
        return None
    try:
        rows = conn.execute(
            "SELECT id FROM actor_refs WHERE kind = 'system'"
        ).fetchall()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    if len(rows) != 1 or not isinstance(rows[0][0], str) or not rows[0][0]:
        return None
    return rows[0][0]


def read_setup_required(db_path: Path, *, configured_password: bool) -> bool:
    """Read from another process whether setup is required; ``False`` if unknown.

    The same rule as ``nerve.gateway.routes.accounts.setup_required``.
    """
    if configured_password:
        return False
    conn = _read_only(db_path)
    if conn is None:
        return False
    try:
        sources = [
            row[0] for row in conn.execute("SELECT credential_source FROM accounts")
        ]
        complete = conn.execute("SELECT 1 FROM instance_setup").fetchone()
        return sources == ["none"] and complete is None
    except sqlite3.Error:
        return False
    finally:
        conn.close()


def inspect_system_actor(db_path: Path, wanted_id: str) -> tuple[str, str | None] | None:
    """Read-only: the stored system actor ID, and why it cannot become ``wanted_id``.

    Returns ``(actor_id, blocker)``. ``blocker`` is ``None`` when the stored
    ID is ``wanted_id`` or when the identity bootstrap can change it (see
    ``AccountStore._system_actor_rekey_blocker``). Returns ``None`` when the
    database does not exist, has no system actor yet, or cannot be read. All
    reads use one snapshot, so a concurrent change gives a consistent answer.
    """
    conn = _read_only(db_path)
    if conn is None:
        return None
    try:
        conn.execute("BEGIN")
        rows = conn.execute("SELECT id FROM actor_refs WHERE kind = 'system'").fetchall()
        if len(rows) != 1:
            return None
        current_id = str(rows[0][0])
        if current_id == wanted_id:
            return current_id, None
        claimed = conn.execute(
            "SELECT value FROM instance_secrets WHERE name = ?", (SYSTEM_PRINCIPAL_CLAIM_NAME,),
        ).fetchone()
        if claimed is not None:
            return current_id, _already_claimed(str(claimed[0]))
        mark = conn.execute(
            "SELECT value FROM instance_secrets WHERE name = ?", (SYSTEM_ACTOR_MIGRATION_NAME,),
        ).fetchone()
        if mark is not None and mark[0] == SYSTEM_ACTOR_MIGRATION_PENDING:
            columns = []
        else:
            columns = [(row[0], row[1]) for row in conn.execute(ACTOR_REF_COLUMNS_SQL)]
        for probe in _rekey_probes(columns, current_id, wanted_id):
            try:
                found = conn.execute(probe.sql, probe.params).fetchone() is not None
            except sqlite3.Error as e:
                return current_id, probe.failure(e)
            if found:
                return current_id, probe.reason
        return current_id, None
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def inspect_bootstrap_state(db_path: Path) -> tuple[list[str], bool] | None:
    """Read-only dry-run state: credential sources and stored-secret presence."""
    conn = _read_only(db_path)
    if conn is None:
        return None
    try:
        sources = [
            str(row[0])
            for row in conn.execute(
                "SELECT credential_source FROM accounts ORDER BY created_at, id"
            ).fetchall()
        ]
        stored = conn.execute(
            "SELECT 1 FROM instance_secrets WHERE name = ?", (JWT_SECRET_NAME,)
        ).fetchone()
        return sources, stored is not None
    except sqlite3.Error:
        return None
    finally:
        conn.close()

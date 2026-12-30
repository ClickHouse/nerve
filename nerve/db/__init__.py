"""Nerve database package.

Re-exports the public API so that ``from nerve.db import Database`` (and
friends) continues to work without changes to any importing module.
"""

from __future__ import annotations

from pathlib import Path

from nerve import paths
from nerve.db.base import FORK_SCHEMA_VERSION, SCHEMA_VERSION, Database

# Global database instance
_db: Database | None = None


async def get_db() -> Database:
    """Get the global database instance."""
    global _db
    if _db is None:
        raise RuntimeError("Database not initialized. Call init_db() first.")
    return _db


def connection_settings(config) -> dict:
    """The :class:`Database` settings a config asks for (its ``database`` section)."""
    return {
        "read_connections": config.database.read_connections,
        "slow_statement_seconds": config.database.slow_statement_seconds,
    }


async def init_db(
    db_path: Path | None = None, workspace: Path | None = None, **settings,
) -> Database:
    """Initialize the global database.

    Args:
        db_path: Path to the SQLite file. Defaults to ``~/.nerve/nerve.db``.
        workspace: Workspace root for resolving task file paths during FTS
            reseed. When omitted, the DB falls back to the DB's parent dir.
        settings: ``read_connections`` and ``slow_statement_seconds`` of
            :class:`Database` (the ``database`` section of the config).

    The global is set only after ``connect()`` succeeds, so ``get_db()`` never
    returns a database that failed to open or migrate.
    """
    global _db
    if db_path is None:
        db_path = paths.db_path()
    db = Database(db_path, workspace=workspace, **settings)
    await db.connect()
    _db = db
    return _db


async def close_db() -> None:
    """Close the global database."""
    global _db
    if _db:
        await _db.close()
        _db = None


def global_system_actor_id() -> str | None:
    """The system actor ID of the global database.

    ``None`` before :func:`init_db` and after the database closes. Reads the
    connection's cache, so a system actor that startup re-keyed gives its
    new ID.
    """
    db = _db
    if db is None:
        return None
    try:
        return db.system_actor_id
    except RuntimeError:  # closed without close_db()
        return None


__all__ = [
    "Database",
    "SCHEMA_VERSION",
    "FORK_SCHEMA_VERSION",
    "get_db",
    "init_db",
    "close_db",
    "connection_settings",
    "global_system_actor_id",
]

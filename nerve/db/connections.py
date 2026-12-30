"""How the Database reaches its file: the slow-statement log and the read connections.

Two pieces, both used by :class:`nerve.db.base.Database`:

* :func:`watched` gives a ``sqlite3.Connection`` class that logs a statement or a
  transaction that ran long. aiosqlite runs every call of a connection on one
  thread, one after the other, and these classes do their timing on that
  thread. So a logged time is the time a statement kept the connection busy,
  never the time its caller waited behind other statements. That is the
  difference a caller cannot see: a lookup by key that took a minute to come
  back was waiting, and this log names what it was waiting for.

* :class:`ReadPool` holds read-only connections for the reads that can cover a
  large part of a table (lists, statistics, scans). On the main connection such
  a read holds up every other statement, and when it runs between a write and
  its commit, the file's write lock stays taken until the read is done. Each
  read has a connection to itself until its cursor is closed: two statements
  on one connection share one snapshot of the database, so a read that started
  while another one was still open would not see a write that was committed in
  between.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from typing import Awaitable, Callable

import aiosqlite

logger = logging.getLogger(__name__)

_SQL_LOG_LIMIT = 300

# How often a connection that is being closed is interrupted again (seconds).
_INTERRUPT_EVERY = 0.05


def _one_line(sql: str | None) -> str:
    """A statement as one log line: whitespace collapsed, a long text cut.

    Only the statement text is ever logged. Its parameters can hold message
    text or credentials and stay out of the log.
    """
    text = " ".join((sql or "").split())
    if len(text) > _SQL_LOG_LIMIT:
        text = text[:_SQL_LOG_LIMIT] + "..."
    return text


# How a statement that does not write begins. A transaction is named by its
# first statement outside this list.
_READS = ("SELECT", "BEGIN", "COMMIT", "ROLLBACK", "PRAGMA", "EXPLAIN", "VALUES", "WITH")


def _is_read(sql: str) -> bool:
    return sql.lstrip().upper().startswith(_READS)


class _WatchedCursor(sqlite3.Cursor):
    """Adds up the time one statement spends on its connection's thread.

    A scan that returns its rows in many small fetches is slow as a whole
    while no single call is, so the time is counted from ``execute`` to
    ``close`` and reported once.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._sql: str | None = None
        self._spent = 0.0
        self._calls = 0

    def _run(self, call, *args, **kwargs):
        started = time.perf_counter()
        try:
            return call(*args, **kwargs)
        finally:
            ended = time.perf_counter()
            self._spent += ended - started
            self._calls += 1
            self.connection._after_call(started, ended, self._sql)

    def _start(self, sql: str) -> None:
        self._report()  # the cursor is used again: close out its last statement
        self._sql = sql

    def _report(self) -> None:
        sql, spent, calls = self._sql, self._spent, self._calls
        self._sql, self._spent, self._calls = None, 0.0, 0
        if sql is None:
            return
        connection = self.connection
        if spent >= connection.slow_seconds:
            logger.warning(
                "Slow statement: %.1f s on the %s database connection in %d %s: %s",
                spent, connection.role, calls, "call" if calls == 1 else "calls",
                _one_line(sql),
            )

    def execute(self, sql, parameters=(), /):
        self._start(sql)
        return self._run(super().execute, sql, parameters)

    def executemany(self, sql, seq_of_parameters, /):
        self._start(sql)
        return self._run(super().executemany, sql, seq_of_parameters)

    def executescript(self, sql_script, /):
        self._start(sql_script)
        return self._run(super().executescript, sql_script)

    def fetchone(self):
        return self._run(super().fetchone)

    def fetchmany(self, *args, **kwargs):
        return self._run(super().fetchmany, *args, **kwargs)

    def fetchall(self):
        return self._run(super().fetchall)

    def close(self):
        try:
            return self._run(super().close)
        finally:
            self._report()

    def __del__(self):
        # A cursor that was dropped without close() still gets its line.
        try:
            self._report()
        except Exception:  # noqa: BLE001 - never raise from a finalizer
            pass


class _WatchedConnection(sqlite3.Connection):
    """A connection whose statements and transactions are timed on its thread.

    ``role`` and ``slow_seconds`` are set by :func:`watched`.
    """

    role = "main"
    slow_seconds = 0.0

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._txn_started: float | None = None
        self._txn_sql: str | None = None

    def cursor(self, factory=_WatchedCursor):
        return super().cursor(factory)

    # sqlite3 builds the cursor of these three shortcuts in C, past cursor()
    # above, so they are spelled out: a new cursor, then the same call on it.
    def execute(self, sql, parameters=(), /):
        return self.cursor().execute(sql, parameters)

    def executemany(self, sql, parameters, /):
        return self.cursor().executemany(sql, parameters)

    def executescript(self, sql_script, /):
        return self.cursor().executescript(sql_script)

    def commit(self):
        return self._timed("COMMIT", super().commit)

    def rollback(self):
        return self._timed("ROLLBACK", super().rollback)

    def _timed(self, sql: str, call):
        started = time.perf_counter()
        try:
            return call()
        finally:
            ended = time.perf_counter()
            if ended - started >= self.slow_seconds:
                logger.warning(
                    "Slow statement: %.1f s on the %s database connection in 1 call: %s",
                    ended - started, self.role, sql,
                )
            self._after_call(started, ended, sql)

    def _after_call(self, started: float, ended: float, sql: str | None) -> None:
        """Note where a transaction began and report one that stayed open long.

        A write transaction holds the file's write lock from its first write to
        its commit, whatever else the connection does in between.
        """
        if self.in_transaction:
            if self._txn_started is None:
                self._txn_started = started
            # Name the transaction by its first statement that is not a read:
            # the reads of other tasks run on this connection in between.
            if self._txn_sql is None and sql and not _is_read(sql):
                self._txn_sql = sql
        elif self._txn_started is not None:
            held, first = ended - self._txn_started, self._txn_sql
            self._txn_started = self._txn_sql = None
            if held >= self.slow_seconds:
                logger.warning(
                    "A transaction stayed open for %.1f s on the %s database "
                    "connection; its first write was: %s",
                    held, self.role, _one_line(first) or "(none)",
                )


def watched(role: str, slow_seconds: float) -> type[sqlite3.Connection]:
    """The ``factory`` for ``sqlite3.connect``: a connection that logs what ran
    for ``slow_seconds`` or longer. ``role`` names the connection in the log.
    """
    return type(
        "_WatchedConnection", (_WatchedConnection,),
        {"role": role, "slow_seconds": slow_seconds},
    )


class ReadPool:
    """Read-only connections to the database file, one read on each at a time.

    A connection is opened when a read first needs one, up to ``size`` of them;
    a read beyond that waits for one to come back.
    """

    def __init__(
        self, size: int, open_connection: Callable[[], Awaitable[aiosqlite.Connection]],
    ):
        self._open = open_connection
        self._slots = asyncio.Semaphore(size)
        self._idle: list[aiosqlite.Connection] = []
        self._all: set[aiosqlite.Connection] = set()
        self._opening = 0
        self._closing: set[asyncio.Task] = set()
        self._closed = False
        self._open_failed = False

    async def acquire(self) -> aiosqlite.Connection | None:
        """A connection for one read, to give back with :meth:`release`.

        ``None`` when there is none to give: the pool is closed, or the file
        cannot be opened once more. The caller then reads on the main
        connection, as every read did before there was a pool.
        """
        if self._closed:
            return None
        await self._slots.acquire()
        if self._closed:
            self._slots.release()
            return None
        if self._idle:
            return self._idle.pop()
        # Counted as being opened until it is in ``_all`` or being closed. The
        # count goes down where that happens, with no await in between: after
        # its opening ends, the connection is in no set until this read runs
        # again, and :meth:`close` must not take the pool for empty meanwhile.
        self._opening += 1
        opening = asyncio.ensure_future(self._open())
        try:
            # Shielded: a connection whose opening is cut off half-way would
            # be left for the garbage collector to close.
            conn = await asyncio.shield(opening)
        except Exception as e:  # noqa: BLE001 - the read still has the main connection
            self._opening -= 1
            self._slots.release()
            if not self._open_failed:
                self._open_failed = True
                logger.warning(
                    "Could not open a read connection to the database (%s); "
                    "reads use the main connection", e,
                )
            return None
        except BaseException:
            # The read was cancelled. The open goes on; close what it gives.
            self._slots.release()
            opening.add_done_callback(self._close_unclaimed)
            raise
        self._opening -= 1
        self._open_failed = False
        if self._closed:  # closed while this one was being opened
            self._slots.release()
            self._close(conn)
            return None
        self._all.add(conn)
        return conn

    def _close_unclaimed(self, opening: asyncio.Future) -> None:
        self._opening -= 1
        if not opening.cancelled() and opening.exception() is None:
            self._close(opening.result())

    def release(self, conn: aiosqlite.Connection, clean: bool) -> None:
        """Give a connection back. ``clean`` says its cursor was closed.

        A connection whose read was cut off (cancelled, or failed before its
        cursor was closed) may still hold that read's snapshot, and the
        statement may still be running on its thread. It is closed instead of
        used again; the next read opens a new one.
        """
        try:
            if clean and not self._closed and conn in self._all:
                self._idle.append(conn)
            else:
                self._start_closing(conn)
        finally:
            self._slots.release()

    def _start_closing(self, conn: aiosqlite.Connection) -> None:
        """Begin to close a connection, once. :meth:`close` can reach a
        connection that a read still holds, and that read gives it back
        afterwards: a second close of the same connection would never return.
        """
        if conn not in self._all:
            return
        self._all.discard(conn)
        self._close(conn)

    def _close(self, conn: aiosqlite.Connection) -> None:
        """Close a connection now, also when a statement is running on it.

        ``stop()`` (aiosqlite 0.22.1) puts the close in line on the
        connection's thread at once, so the thread ends even if no task of
        this loop runs again (a shutdown that is being cancelled). The close
        waits behind a running statement, so a task interrupts that statement.
        """
        stopped = conn.stop()
        task = asyncio.ensure_future(self._interrupt_until(conn, stopped))
        self._closing.add(task)
        task.add_done_callback(self._closing.discard)

    async def _interrupt_until(
        self, conn: aiosqlite.Connection, stopped: asyncio.Future | None,
    ) -> None:
        """Interrupt the connection's statement until its thread has stopped.

        More than once: SQLite ignores an interrupt that arrives before the
        statement has started on the thread.
        """
        while stopped is not None and not stopped.done():
            try:
                await conn.interrupt()
            except Exception:  # noqa: BLE001 - the connection is closed by now
                pass
            await asyncio.wait({stopped}, timeout=_INTERRUPT_EVERY)

    async def close(self) -> None:
        """Close every connection, also one that a read still holds (that read
        fails) and one that is being opened, so that no connection thread
        outlives the pool.

        The close of every open connection is in line on its thread before
        the first wait here. A cancellation of this call therefore ends the
        wait, not those closes.
        """
        self._closed = True
        self._idle.clear()
        for conn in list(self._all):
            self._start_closing(conn)
        while self._closing or self._opening:
            if self._closing:
                await asyncio.wait(set(self._closing))
            else:  # it is closed as soon as it is open
                await asyncio.sleep(_INTERRUPT_EVERY)

"""The read connections of nerve.db, the slow-statement log and the read-path indexes."""

import asyncio
import gc
import logging
import threading
import time
import warnings
from contextlib import asynccontextmanager

import anyio
import pytest
import pytest_asyncio

from nerve.config import DatabaseConfig, NerveConfig
from nerve.db import Database, connection_settings, connections

# Counts in SQLite, with no table to read: long enough to see on a clock.
_COUNT_TO = (
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?) "
    "SELECT count(*) FROM c"
)


# The first row at once, the second one after the whole count.
_ONE_ROW_THEN_A_LONG_WAIT = (
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?) "
    "SELECT x FROM c WHERE x = 1 OR x = ?"
)

# A long statement that reads a table first, so it holds a snapshot of the database.
_COUNT_WITH_A_SNAPSHOT = _COUNT_TO + " WHERE (SELECT count(*) FROM sessions) >= 0"


async def _hold_main_connection(db: Database):
    """Keep the main connection's thread inside one statement until the
    returned event is set. Returns ``(release, statement task)``."""
    entered, release = threading.Event(), threading.Event()

    def held() -> int:
        entered.set()
        release.wait(10)
        return 1

    await db.db.create_function("held", 0, held)
    statement = asyncio.ensure_future(db.db.execute_fetchall("SELECT held()"))
    assert await asyncio.to_thread(entered.wait, 5)
    return release, statement


async def _wait_for(condition, seconds: float = 5.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "the condition never became true"
        await asyncio.sleep(0.01)


def _connection_threads() -> int:
    return threading.active_count()


@pytest.mark.asyncio
class TestReadConnections:
    async def test_a_list_read_does_not_wait_for_the_main_connection(self, db: Database):
        release, statement = await _hold_main_connection(db)
        try:
            count = await asyncio.wait_for(db.count_sessions(), 5)
            assert count == 0
            assert not statement.done()  # the main connection is still busy
        finally:
            release.set()
            await statement

    async def test_with_no_read_connections_the_same_read_waits(self, tmp_path):
        # The control for the test above: on the main connection the read is
        # in line behind the statement that holds it.
        db = Database(tmp_path / "test.db", read_connections=0)
        await db.connect()
        try:
            release, statement = await _hold_main_connection(db)
            try:
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(db.count_sessions(), 0.3)
            finally:
                release.set()
                await statement
            assert await db.count_sessions() == 0
        finally:
            await db.close()

    async def test_a_read_sees_every_write_committed_before_it(self, db: Database):
        for n in range(1, 16):
            await db.create_session(f"s{n}", source="web", actor=None)
            assert await db.count_sessions() == n
            assert len(await db.list_sessions(limit=100)) == n

    async def test_inside_a_transaction_a_read_stays_on_the_main_connection(
        self, db: Database,
    ):
        started, proceed = asyncio.Event(), asyncio.Event()

        async def another_task() -> int:
            started.set()
            await proceed.wait()
            return await db.count_sessions()

        # Made before the transaction: a task made inside one is part of it.
        outside = asyncio.ensure_future(another_task())
        await started.wait()
        async with db._atomic():
            await db.db.execute(
                "INSERT INTO sessions (id, source, status) VALUES ('new', 'web', 'idle')"
            )
            assert await db.count_sessions() == 1  # its own write, not committed yet
            proceed.set()
            assert await outside == 0  # another task sees only what is committed
        assert await db.count_sessions() == 1

    async def test_a_read_that_was_cut_off_leaves_nothing_behind(self, db: Database):
        async def long_read():
            async with db._read(_COUNT_TO, (200_000_000,)) as cursor:
                await cursor.fetchone()

        pool = db._read_pool
        task = asyncio.ensure_future(long_read())
        await _wait_for(lambda: pool._all)  # the statement is on its connection
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # The statement was stopped and its connection closed, not kept.
        await _wait_for(lambda: not pool._all and not pool._closing)

        await db.create_session("after", source="web", actor=None)
        counts = await asyncio.wait_for(
            asyncio.gather(*(db.count_sessions() for _ in range(6))), 5,
        )
        assert counts == [1] * 6

    async def test_a_read_cancelled_while_it_fetches_is_stopped(self, db: Database):
        reached = asyncio.Event()

        async def read():
            async with db._read(_ONE_ROW_THEN_A_LONG_WAIT, (200_000_000,) * 2) as cursor:
                reached.set()  # execute is back: it stops at the first row
                # sqlite3 hands a row out once it has found the next one,
                # which is 200 million steps away.
                await cursor.fetchone()

        pool = db._read_pool
        task = asyncio.ensure_future(read())
        await reached.wait()
        await asyncio.sleep(0.05)  # the fetch is running
        task.cancel()
        # The task ends now, not when the fetch would have.
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        await _wait_for(lambda: not pool._all and not pool._closing)
        assert await asyncio.wait_for(db.count_sessions(), 5) == 0

    async def test_a_time_limit_inside_the_body_does_not_wait_for_the_statement(
        self, db: Database,
    ):
        async def read():
            async with db._read(_ONE_ROW_THEN_A_LONG_WAIT, (200_000_000,) * 2) as cursor:
                await asyncio.wait_for(cursor.fetchone(), 0.2)

        pool = db._read_pool
        started = time.monotonic()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(read(), 20)
        assert time.monotonic() - started < 3  # the fetch itself goes on for much longer
        await _wait_for(lambda: not pool._all and not pool._closing)

    async def test_a_read_cancelled_while_its_connection_opens_leaves_nothing_behind(
        self, tmp_path,
    ):
        before = _connection_threads()
        db = Database(tmp_path / "test.db")
        await db.connect()
        pool = db._read_pool
        is_open, go_on, open_connection = asyncio.Event(), asyncio.Event(), pool._open

        async def held_open():
            conn = await open_connection()
            is_open.set()  # the connection has its thread now
            await go_on.wait()
            return conn

        pool._open = held_open
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                reading = asyncio.ensure_future(db.count_sessions())
                await is_open.wait()
                reading.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(reading, 5)  # it does not wait for the open
                del reading
                go_on.set()
                # The connection that was opened for nobody is closed by the
                # pool. It is not left for the garbage collector, which would
                # close it with a warning.
                await _wait_for(lambda: not pool._opening and not pool._closing)
                await asyncio.sleep(0.05)  # the loop lets go of the cancelled read
                gc.collect()
            assert not [w for w in caught if issubclass(w.category, ResourceWarning)]
            assert not pool._all
            await _wait_for(lambda: _connection_threads() == before + 1)  # the main one
            counts = await asyncio.wait_for(
                asyncio.gather(*(db.count_sessions() for _ in range(4))), 5,
            )
            assert counts == [0] * 4
        finally:
            go_on.set()
            await db.close()
        await _wait_for(lambda: _connection_threads() == before)

    async def test_the_write_ahead_log_file_has_a_size_limit(self, db: Database):
        # A read on another connection keeps SQLite from restarting the log,
        # so the file must not keep the size it grew to meanwhile.
        async with db.db.execute("PRAGMA journal_size_limit") as cursor:
            assert (await cursor.fetchone())[0] == 64 * 1024 * 1024

    async def test_reads_share_the_configured_number_of_connections(self, tmp_path):
        db = Database(tmp_path / "test.db", read_connections=1)
        await db.connect()
        try:
            async def read() -> int:
                async with db._read(_COUNT_TO, (200_000,)) as cursor:
                    return (await cursor.fetchone())[0]

            assert await asyncio.gather(*(read() for _ in range(4))) == [200_000] * 4
            assert len(db._read_pool._all) == 1
        finally:
            await db.close()

    async def test_close_stops_every_connection_thread(self, tmp_path):
        before = _connection_threads()
        db = Database(tmp_path / "test.db")
        await db.connect()
        try:
            async def read(count_to: int):
                async with db._read(_COUNT_TO, (count_to,)) as cursor:
                    await cursor.fetchone()

            pool = db._read_pool
            await read(10)  # leaves one connection idle
            in_flight = [asyncio.ensure_future(read(200_000_000)) for _ in range(2)]
            # Both statements are on a connection: the idle one and a new one.
            await _wait_for(lambda: len(pool._all) == 2 and not pool._idle)
        finally:
            try:
                await asyncio.wait_for(db.close(), 10)
            except asyncio.TimeoutError:
                # Fail here, not at the end of the test run: the main
                # connection's thread would keep the process from exiting.
                await db.db.close()
                raise
        for task in in_flight:
            with pytest.raises(Exception):  # its connection was closed under it
                await task
        await _wait_for(lambda: _connection_threads() == before)


@pytest.mark.asyncio
class TestClose:
    """Every connection has a thread that keeps the process alive until the
    connection is closed."""

    async def _open(self, tmp_path) -> Database:
        db = Database(tmp_path / "test.db")
        await db.connect()
        assert await db.count_sessions() == 0  # a read connection exists
        return db

    async def test_a_cancelled_close_still_closes_every_connection(self, tmp_path):
        before = _connection_threads()
        db = await self._open(tmp_path)
        try:
            closing = asyncio.ensure_future(db.close())
            await asyncio.sleep(0)  # it waits for the read connections
            closing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await closing
            await _wait_for(lambda: _connection_threads() == before)
        finally:
            await db.close()

    async def test_a_close_inside_a_cancelled_scope_closes_every_connection(self, tmp_path):
        # A shutdown that is itself being cancelled: every await of the close
        # is cancelled, the first one included.
        before = _connection_threads()
        db = await self._open(tmp_path)
        try:
            with anyio.CancelScope() as scope:
                scope.cancel()
                await db.close()
            assert scope.cancelled_caught
            await _wait_for(lambda: _connection_threads() == before)
        finally:
            await db.close()

    async def test_close_waits_for_a_connection_that_is_being_opened(self, tmp_path):
        before = set(threading.enumerate())
        db = Database(tmp_path / "test.db")
        await db.connect()
        pool = db._read_pool
        opened, open_connection = asyncio.Event(), pool._open

        async def held_open():
            conn = await open_connection()
            await opened.wait()
            return conn

        pool._open = held_open
        reading = asyncio.ensure_future(db.count_sessions())  # opens the first one
        closing = None
        try:
            await _wait_for(lambda: pool._opening)
            closing = asyncio.ensure_future(db.close())
            await asyncio.sleep(0.2)
            assert not closing.done()  # it waits for that connection
        finally:
            opened.set()
            if closing is not None:
                await closing
        # aiosqlite reports the close of a connection just before its thread
        # ends. So the test waits for the threads, but with no turn of the
        # event loop: a thread that the close did not stop does not end here.
        for thread in set(threading.enumerate()) - before:
            thread.join(5)
        assert set(threading.enumerate()) <= before
        # The read ends too: the main connection serves it if the read gets
        # there before the close, and refuses it if not.
        await asyncio.wait({reading}, timeout=5)
        assert reading.done()
        reading.exception()

    async def test_close_waits_until_an_opened_connection_is_handed_over(
        self, tmp_path, monkeypatch,
    ):
        # When its opening ends, a connection is in no set of the pool until
        # the read that asked for it runs again and closes it. A close that
        # looks at the pool in between must not take the pool for empty. With
        # no pause between its looks, the close looks in every such moment.
        monkeypatch.setattr(connections, "_INTERRUPT_EVERY", 0)
        db = Database(tmp_path / "test.db")
        await db.connect()
        pool = db._read_pool
        opened, open_connection = asyncio.Event(), pool._open
        closed, close_connection = [], pool._close

        async def held_open():
            conn = await open_connection()
            await opened.wait()
            return conn

        def recorded_close(conn):
            close_connection(conn)
            closed.append(conn)

        async def close_and_look():
            await pool.close()
            return len(closed), len(pool._closing)  # at the return, not later

        pool._open, pool._close = held_open, recorded_close
        reading = asyncio.ensure_future(db.count_sessions())  # opens the first one
        try:
            await _wait_for(lambda: pool._opening)
            closing = asyncio.ensure_future(close_and_look())
            await asyncio.sleep(0.05)
            assert not closing.done()
            opened.set()
            assert await asyncio.wait_for(closing, 10) == (1, 0)
        finally:
            opened.set()
            await asyncio.wait_for(db.close(), 10)
        await asyncio.wait({reading}, timeout=5)
        assert reading.done()
        reading.exception()

    async def test_no_read_connections_when_the_file_is_not_in_wal_mode(self, tmp_path):
        # Without the write-ahead log a read on another connection and a write
        # wait for each other, up to "database is locked".
        db = Database(tmp_path / "test.db")
        db._pragmas["journal_mode"] = "DELETE"
        await db.connect()
        try:
            assert db._read_pool is None
            await db.create_session("s", source="web", actor=None)
            assert await db.count_sessions() == 1
        finally:
            await db.close()

    async def test_the_checkpoint_does_not_wait_for_a_read(self, db: Database):
        await db.create_session("s", source="web", actor=None)  # frames in the log

        async def long_read():
            async with db._read(_COUNT_WITH_A_SNAPSHOT, (200_000_000,)) as cursor:
                await cursor.fetchone()

        pool = db._read_pool
        reading = asyncio.ensure_future(long_read())
        await _wait_for(lambda: pool._all and not pool._idle)
        await asyncio.sleep(0.1)  # the read holds its snapshot
        started = time.monotonic()
        await asyncio.wait_for(db.checkpoint(), 20)
        assert time.monotonic() - started < 3  # busy_timeout is 10 s
        async with db.db.execute("PRAGMA busy_timeout") as cursor:
            assert (await cursor.fetchone())[0] == 10000
        reading.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reading


@pytest_asyncio.fixture
async def watched_db(tmp_path):
    """A database that logs what kept a connection busy for 0.1 s."""
    database = Database(tmp_path / "test.db", slow_statement_seconds=0.1)
    await database.connect()
    await database.db.create_function("nap", 1, lambda seconds: time.sleep(seconds) or 1)
    yield database
    await database.close()


def _lines(caplog, start: str) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == "nerve.db.connections" and r.getMessage().startswith(start)
    ]


@pytest.mark.asyncio
class TestSlowStatementLog:
    async def test_a_statement_that_ran_long_is_logged_without_its_parameters(
        self, watched_db: Database, caplog,
    ):
        caplog.set_level(logging.WARNING, logger="nerve.db.connections")
        await watched_db.db.execute_fetchall("SELECT nap(0.3), ?", ("PARAMETER-VALUE",))
        await watched_db.db.execute_fetchall("SELECT 1, ?", ("quick",))

        [line] = _lines(caplog, "Slow statement")
        assert "main database connection" in line
        assert line.endswith("SELECT nap(0.3), ?")
        assert "PARAMETER-VALUE" not in caplog.text

    async def test_a_statement_that_only_waited_is_not_logged(
        self, watched_db: Database, caplog,
    ):
        caplog.set_level(logging.WARNING, logger="nerve.db.connections")
        slow = asyncio.ensure_future(watched_db.db.execute_fetchall("SELECT nap(0.4)"))
        await asyncio.sleep(0.05)  # the slow statement is running
        started = time.monotonic()
        await watched_db.db.execute_fetchall("SELECT 'in line'")
        assert time.monotonic() - started > 0.2  # it did wait behind the slow one
        await slow

        [line] = _lines(caplog, "Slow statement")
        assert line.endswith("SELECT nap(0.4)")

    async def test_a_read_in_many_quick_fetches_is_logged_once_with_its_total(
        self, watched_db: Database, caplog,
    ):
        caplog.set_level(logging.WARNING, logger="nerve.db.connections")
        rows = "SELECT nap(0.03) FROM (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 " \
               "UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6)"
        async with watched_db.db.execute(rows) as cursor:
            while await cursor.fetchone() is not None:
                pass

        # No single call took 0.1 s: execute, seven fetches (six rows and the
        # end) and close.
        [line] = _lines(caplog, "Slow statement")
        assert "in 9 calls" in line
        assert line.endswith(rows)

    async def test_a_slow_read_is_logged_for_its_own_connection(
        self, watched_db: Database, caplog,
    ):
        caplog.set_level(logging.WARNING, logger="nerve.db.connections")
        async with watched_db._read(_COUNT_TO, (3_000_000,)) as cursor:
            assert (await cursor.fetchone())[0] == 3_000_000

        [line] = _lines(caplog, "Slow statement")
        assert "read database connection" in line
        assert "3000000" not in line

    async def test_a_transaction_that_stayed_open_is_logged(
        self, watched_db: Database, caplog,
    ):
        caplog.set_level(logging.WARNING, logger="nerve.db.connections")
        async with watched_db._atomic():
            # A read comes first, as the lookups of other tasks do on this
            # connection: the line names the write.
            await watched_db.get_session("none")
            await watched_db.db.execute(
                "UPDATE sessions SET title = ? WHERE id = ?", ("PARAMETER-VALUE", "none"),
            )
            await asyncio.sleep(0.25)
        await watched_db._write("UPDATE sessions SET title = title WHERE id = 'none'")

        [line] = _lines(caplog, "A transaction stayed open")
        assert "main database connection" in line
        assert line.endswith("its first write was: UPDATE sessions SET title = ? WHERE id = ?")
        assert "PARAMETER-VALUE" not in caplog.text
        assert not _lines(caplog, "Slow statement")  # no statement of it was slow

    async def test_zero_switches_the_log_off(self, tmp_path, caplog):
        caplog.set_level(logging.WARNING, logger="nerve.db.connections")
        db = Database(tmp_path / "test.db", slow_statement_seconds=0)
        await db.connect()
        try:
            await db.db.create_function("nap", 1, lambda seconds: time.sleep(seconds) or 1)
            await db.db.execute_fetchall("SELECT nap(0.2)")
        finally:
            await db.close()
        assert not _lines(caplog, "")


async def _plans(db: Database, call) -> list[str]:
    """The query plans of the statements ``call`` sends through ``Database._read``."""
    statements: list[tuple[str, tuple]] = []
    real = db._read

    @asynccontextmanager
    async def recording(sql, params=()):
        statements.append((sql, tuple(params)))
        async with real(sql, params) as cursor:
            yield cursor

    db._read = recording
    try:
        await call()
    finally:
        del db._read
    plans = []
    for sql, params in statements:
        async with db.db.execute("EXPLAIN QUERY PLAN " + sql, params) as cursor:
            plans.append(" | ".join([row[3] async for row in cursor]))
    return plans


@pytest.mark.asyncio
class TestReadPathQueries:
    """Each of these read a whole table before. The plan is what tells: on a
    test database every plan is quick."""

    async def test_the_cron_session_lookup_searches_the_primary_key(self, db: Database):
        [plan] = await _plans(db, lambda: db.get_latest_cron_session_id("job-a"))
        assert "SCAN sessions" not in plan
        assert "SEARCH sessions USING INDEX sqlite_autoindex_sessions_1 (id=?)" in plan
        assert "SEARCH sessions USING INDEX sqlite_autoindex_sessions_1 (id>? AND id<?)" in plan

    async def test_the_cron_session_lookup_reads_only_the_newest_runs(self, db: Database):
        for day in range(1, 26):
            await db.create_session(f"cron:job:202601{day:02d}-000000", source="cron", actor=None)

        async def active(day: int, at: str) -> None:
            await db._write(
                "UPDATE sessions SET last_activity_at = ? WHERE id = ?",
                (at, f"cron:job:202601{day:02d}-000000"),
            )

        # Among the newest runs the one that was active last wins, not the newest id.
        await active(24, "2027-01-01T00:00:00+00:00")
        assert await db.get_latest_cron_session_id("job") == "cron:job:20260124-000000"
        # A run older than the newest 20 is not read, whatever its activity.
        await active(3, "2028-01-01T00:00:00+00:00")
        assert await db.get_latest_cron_session_id("job") == "cron:job:20260124-000000"
        # The persistent session is always read.
        await db.create_session("cron:job", source="cron", actor=None)
        await db._write(
            "UPDATE sessions SET last_activity_at = '2029-01-01T00:00:00+00:00' WHERE id = 'cron:job'"
        )
        assert await db.get_latest_cron_session_id("job") == "cron:job"

    async def test_the_cron_session_lookup_takes_the_job_id_as_it_is(self, db: Database):
        for session_id in (
            "cron:job%:20260101-000000",   # % is a character of this job's name
            "cron:JOB:20260101-000000",    # another job: ids are case-sensitive
            "cron:job;x",                  # just past the end of the range
            "cron:job",                    # the persistent session of "job"
        ):
            await db.create_session(session_id, source="cron", actor=None)
        assert await db.get_latest_cron_session_id("job%") == "cron:job%:20260101-000000"
        assert await db.get_latest_cron_session_id("job") == "cron:job"
        assert await db.get_latest_cron_session_id("jo") is None

    async def test_the_cron_session_lookup_leaves_out_the_jobs_named_after_this_one(
        self, db: Database,
    ):
        # "cron:sync:github:<run>" is a run of the job "sync:github", and it
        # sorts after every run of "sync".
        await db.create_session("cron:sync:20260101-000000-0000abcd", source="cron", actor=None)
        for day in range(1, 26):
            for job in ("sync:github", "sync:2fa"):
                await db.create_session(
                    f"cron:{job}:202602{day:02d}-000000-0000abcd", source="cron", actor=None,
                )
        await db._write(
            "UPDATE sessions SET last_activity_at = '2027-01-01T00:00:00+00:00' "
            "WHERE id LIKE 'cron:sync:%:%'"
        )
        assert await db.get_latest_cron_session_id("sync") == "cron:sync:20260101-000000-0000abcd"
        assert (
            await db.get_latest_cron_session_id("sync:github")
            == "cron:sync:github:20260225-000000-0000abcd"
        )
        assert await db.get_latest_cron_session_id("sync:2fa") == "cron:sync:2fa:20260225-000000-0000abcd"

    async def test_the_newest_notifications_come_from_an_index(self, db: Database):
        [plan] = await _plans(db, lambda: db.list_notifications())
        assert "idx_notifications_created" in plan
        assert "TEMP B-TREE" not in plan  # no sort of the whole table

    async def test_the_memorization_sweep_reads_only_sessions_not_archived(
        self, db: Database,
    ):
        [plan] = await _plans(db, lambda: db.get_sessions_needing_memorization())
        assert plan.startswith("SCAN s USING INDEX idx_sessions_not_archived")

    async def test_mcp_statistics_are_read_from_an_index_alone(self, db: Database):
        [stats] = await _plans(db, lambda: db.get_mcp_server_stats())
        assert "SCAN mcp_tool_usage USING COVERING INDEX idx_mcp_tool_usage_stats" in stats
        [breakdown] = await _plans(db, lambda: db.get_mcp_tool_breakdown("server"))
        assert "USING COVERING INDEX idx_mcp_tool_usage_stats (server_name=?)" in breakdown

    async def test_mcp_statistics_still_add_up(self, db: Database):
        await db.upsert_mcp_server("alpha", "http")
        await db.record_mcp_tool_usage("alpha", "read", duration_ms=10)
        await db.record_mcp_tool_usage("alpha", "read", duration_ms=30, success=False)
        await db.record_mcp_tool_usage("alpha", "write", duration_ms=50)

        [server] = await db.get_mcp_server_stats()
        assert (server["total_invocations"], server["success_count"]) == (3, 2)
        assert server["avg_duration_ms"] == 30
        tools = {t["tool_name"]: t for t in await db.get_mcp_tool_breakdown("alpha")}
        assert tools["read"]["invocations"] == 2 and tools["read"]["success_count"] == 1
        assert tools["write"]["invocations"] == 1


class TestDatabaseSettings:
    def test_defaults(self):
        assert connection_settings(NerveConfig()) == {
            "read_connections": 2, "slow_statement_seconds": 3.0,
        }

    def test_values_from_the_config_file(self):
        config = NerveConfig.from_dict(
            {"database": {"read_connections": 0, "slow_statement_seconds": "1.5"}}
        )
        assert connection_settings(config) == {
            "read_connections": 0, "slow_statement_seconds": 1.5,
        }

    def test_an_empty_section_gives_the_defaults(self):
        config = NerveConfig.from_dict({"database": None})  # "database:" with nothing under it
        assert connection_settings(config) == connection_settings(NerveConfig())

    def test_a_negative_value_is_zero_and_a_wrong_one_the_default(self):
        section = DatabaseConfig.from_dict(
            {"read_connections": -2, "slow_statement_seconds": "soon"}
        )
        assert (section.read_connections, section.slow_statement_seconds) == (0, 3.0)

    @pytest.mark.asyncio
    async def test_zero_read_connections_means_no_pool(self, tmp_path):
        db = Database(tmp_path / "test.db", read_connections=0)
        await db.connect()
        try:
            assert db._read_pool is None
            assert await db.count_sessions() == 0
        finally:
            await db.close()

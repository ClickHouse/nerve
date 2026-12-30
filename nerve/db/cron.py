"""Cron log data access methods."""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable
from datetime import UTC, datetime

from nerve.db.usage import _CRON_RUN_STAMP_GLOB
from nerve.identity import UNATTRIBUTED, Attribution
from nerve.utils.time import utc_now_iso

#: A source run that found nothing new. Agent and workflow runs have no
#: ``records`` (NULL), so they never match. ``IS`` keeps the result true or
#: false for a NULL, so ``NOT EMPTY_RUN`` keeps those rows.
EMPTY_RUN = "(records IS 0 AND status IS 'success')"


#: The finished runs that tell whether a job works. A missed run did not run,
#: a run that was stopped (``stopped``) did not fail and did not succeed, and a
#: run that is still going has no result.
_COMPLETED = "status IN ('success', 'error')"


#: What follows ``cron:<job>:`` in the id of a session of one run or one
#: generation of the job: the run id that ``new_cron_run_id`` makes, and the
#: older one without the random tail.
_RUN_ID_GLOBS = (
    _CRON_RUN_STAMP_GLOB + "-" + "[0-9a-f]" * 8,
    _CRON_RUN_STAMP_GLOB,
)


def _utc_text(moment: datetime, caller: str) -> str:
    """*moment* in UTC, in the form of SQLite's ``CURRENT_TIMESTAMP``. A
    naive time raises ``ValueError``: it would be read as the machine's
    local time."""
    if moment.utcoffset() is None:
        raise ValueError(f"{caller}() needs a timezone-aware time, not {moment!r}")
    return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")


def _cron_session_of(expr: str, job_id: str) -> tuple[str, list]:
    """SQL, with its parameters, that is true when *expr* is the id of a cron
    session of *job_id*: ``cron:<job>`` or ``cron:<job>:<run id>``.

    The job id is compared as text, never as a pattern, and what follows it
    must be a run id: ``cron:a:b`` is the session of the job ``a:b``, not a
    run of ``a``.
    """
    prefix = f"cron:{job_id}:"
    rest = f"substr({expr}, ?)"
    return (
        f"({expr} = ? OR (substr({expr}, 1, ?) = ? "
        f"AND ({rest} GLOB ? OR {rest} GLOB ?)))",
        [
            f"cron:{job_id}", len(prefix), prefix,
            len(prefix) + 1, _RUN_ID_GLOBS[0], len(prefix) + 1, _RUN_ID_GLOBS[1],
        ],
    )


def _sessions_of_jobs(
    column: str, job_ids: list[str], *, runs_by_id: bool = False,
) -> tuple[str, list]:
    """SQL, with its parameters, that is true when *column* holds the id of a
    session of one of *job_ids*. *column* names its table, since the SQL
    refers to it from a subquery.

    A session of a job is a cron session of it, or the session of a workflow
    run that the job started (``created_by`` is ``cron:<job>``), that one of
    its cron sessions started (``session:<session id>``), or that is a leg of
    a review loop which one of its cron sessions started
    (``review-loop:<loop id>``, the loop's ``session_id``). A workflow run
    can start neither, so there is nothing further down.

    The run of a session is the one whose ``session_id`` is that session.
    The column is emptied when the session is deleted, so a record that
    keeps a session id for longer than the session lives passes
    ``runs_by_id``: the run is then the one named in the id itself,
    ``workflow:<run id>``.
    """
    run_of_session = (
        f"w.id = substr({column}, 10) AND {column} GLOB 'workflow:?*'"
        if runs_by_id else f"w.session_id = {column}"
    )
    direct, started, params, started_params = [], [], [], []
    for job_id in job_ids:
        sql, sql_params = _cron_session_of(column, job_id)
        direct.append(sql)
        params += sql_params
        by_session, by_session_params = _cron_session_of("substr(w.created_by, 9)", job_id)
        by_loop, by_loop_params = _cron_session_of("l.session_id", job_id)
        started.append(
            "w.created_by = ? "
            f"OR (substr(w.created_by, 1, 8) = 'session:' AND {by_session}) "
            "OR (substr(w.created_by, 1, 12) = 'review-loop:' AND EXISTS ("
            "SELECT 1 FROM review_loops l "
            f"WHERE l.id = substr(w.created_by, 13) AND {by_loop}))"
        )
        started_params += [f"cron:{job_id}", *by_session_params, *by_loop_params]
    return (
        f"{' OR '.join(direct)} OR EXISTS ("
        f"SELECT 1 FROM workflow_runs w WHERE {run_of_session} "
        f"AND ({' OR '.join(started)}))",
        params + started_params,
    )


# How many of a job's newest per-run sessions the "latest session" lookup reads.
# Runs of one job overlap rarely, and never by this many.
_LATEST_RUNS = 20


def _ranked(where: str = "") -> str:
    """The rows of ``cron_logs`` (with ``where``), each with ``row_rank``: 1 for
    the latest row of its job, by start and then id, as the history lists them."""
    return (
        "SELECT *, ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY started_at DESC, id DESC) "
        f"AS row_rank FROM cron_logs {where}"
    )


def _existing_session(run: str) -> str:
    """SQL for the session id of the run ``run`` (a table name) when that
    session exists, else NULL: a session can be deleted, and a link to it
    would open nothing."""
    return f"(SELECT s.id FROM sessions AS s WHERE s.id = {run}.session_id)"


def _logs_filter(
    job_id: str | None, empty: bool | None, session_id: str | None = None,
) -> tuple[str, tuple]:
    """The WHERE clause and its parameters for a list of runs.

    ``empty``: None for all runs, False without the runs that found nothing
    new, True for only those runs. ``session_id``: only the runs in that
    session.
    """
    clauses: list[str] = []
    params: tuple = ()
    if job_id:
        clauses.append("job_id = ?")
        params = (job_id,)
    if session_id:
        clauses.append("session_id = ?")
        params = (*params, session_id)
    if empty is not None:
        clauses.append(EMPTY_RUN if empty else f"NOT {EMPTY_RUN}")
    return ("WHERE " + " AND ".join(clauses) if clauses else ""), params


class CronStore:
    """Mixin providing cron job logging operations.

    Each run row records who started the run (``actor_id``) and on whose
    behalf it happens (``caused_by_actor_id``): the system actor for a
    scheduled run, the person for a run that they started through the API.
    """

    async def log_cron_start(
        self, job_id: str, *, attribution: Attribution = UNATTRIBUTED,
        as_of: datetime | None = None,
    ) -> int:
        """Open a run. ``as_of``: for a catch-up, the time that its gates
        were asked about (timezone-aware), where the ``agent_activity``
        window of the next run starts (see :meth:`has_activity_since_cron_run`)."""
        result = await self._write(
            "INSERT INTO cron_logs (job_id, actor_id, caused_by_actor_id, as_of) "
            "VALUES (?, ?, ?, ?)",
            (
                job_id, attribution.actor_id, attribution.caused_by_actor_id,
                _utc_text(as_of, "log_cron_start") if as_of is not None else None,
            ),
        )
        return result.lastrowid

    async def set_cron_log_session(self, log_id: int, session_id: str) -> None:
        """Link a run log to its session while the run is still in flight.

        Written at run start so the UI can open the chat of a running cron;
        log_cron_finish keeps it as a fallback for older code paths.
        """
        await self._write(
            "UPDATE cron_logs SET session_id = ? WHERE id = ?",
            (session_id, log_id),
        )

    async def log_cron_finish(
        self,
        log_id: int,
        status: str,
        output: str | None = None,
        error: str | None = None,
        session_id: str | None = None,
        records: int | None = None,
        summary: str | None = None,
    ) -> None:
        """Close a run. ``records``: the records that a source run fetched
        (stored, plus dropped by the inbox guardrail). ``summary``: the
        result of an agent run in one line (:mod:`nerve.cron.summary`)."""
        now = utc_now_iso()
        await self._write(
            "UPDATE cron_logs SET finished_at = ?, status = ?, output = ?, error = ?, "
            "session_id = COALESCE(?, session_id), records = ?, summary = ? WHERE id = ?",
            (now, status, output, error, session_id, records, summary, log_id),
        )

    async def log_cron_missed(
        self, job_id: str, scheduled_run_time: str, error: str | None = None,
        *, attribution: Attribution = UNATTRIBUTED,
    ) -> int:
        """Record a run the scheduler dropped for starting too late.

        Written already closed out: the run never started, so nothing will call
        log_cron_finish for it. ``started_at`` is when the run was *due*, which
        is what lines the row up with the runs around it. The ``missed`` status
        keeps it out of get_last_successful_cron_run, so interval alignment and
        startup catch-up are unaffected.
        """
        now = utc_now_iso()
        result = await self._write(
            "INSERT INTO cron_logs (job_id, started_at, finished_at, status, error, "
            "actor_id, caused_by_actor_id) VALUES (?, ?, ?, 'missed', ?, ?, ?)",
            (
                job_id, scheduled_run_time, now, error,
                attribution.actor_id, attribution.caused_by_actor_id,
            ),
        )
        return result.lastrowid

    async def get_cron_logs(
        self, job_id: str | None = None, limit: int = 50, offset: int = 0,
        *, hide_empty: bool = False, session_id: str | None = None,
    ) -> list[dict]:
        """Runs newest first. ``hide_empty`` leaves out the source runs that
        found nothing new (see :data:`EMPTY_RUN`). ``session_id``: only the
        runs in that session.

        Each run has ``session_cost_usd``: what its session has cost so far,
        or None when the run has no session that still exists. For a job
        with a session per run that is the cost of the run; a persistent
        job's runs share a session and so its cost.
        """
        where, params = _logs_filter(job_id, False if hide_empty else None, session_id)
        # Secondary sort on id keeps pagination stable when several runs
        # share the same started_at second. The cost is read for the rows of
        # the page only.
        async with self._read(
            "SELECT l.*, (SELECT s.total_cost_usd FROM sessions AS s WHERE s.id = l.session_id) "
            f"AS session_cost_usd FROM (SELECT * FROM cron_logs {where} "
            "ORDER BY started_at DESC, id DESC LIMIT ? OFFSET ?) AS l "
            "ORDER BY l.started_at DESC, l.id DESC",
            (*params, limit, offset),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_cron_chats(self, job_id: str, limit: int = 5) -> list[dict]:
        """The chats of a job, newest first: one row for each session that
        runs of the job ran in and that still exists.

        A row is the latest run in the session (``id``, ``status``,
        ``started_at``, ``finished_at``, ``summary``, ``error``) with
        ``session_id``, ``runs`` (the runs in the session), ``first_started_at``
        (the start of the earliest of them) and ``cost_usd`` (what the
        session has cost). A job with a session per run has one run in each
        chat; a persistent job has all the runs of one generation. A
        ``missed`` row is not a run and has no session.
        """
        async with self._read(
            "SELECT l.id, l.job_id, l.session_id, l.status, l.started_at, l.finished_at, "
            "l.summary, l.error, g.runs, g.first_started_at, s.total_cost_usd AS cost_usd "
            "FROM (SELECT session_id, COUNT(*) AS runs, MIN(started_at) AS first_started_at, "
            "MAX(id) AS last_id FROM cron_logs WHERE job_id = ? AND session_id IS NOT NULL "
            "AND status IS NOT 'missed' GROUP BY session_id) AS g "
            "JOIN cron_logs AS l ON l.id = g.last_id "
            "JOIN sessions AS s ON s.id = g.session_id "
            "ORDER BY l.started_at DESC, l.id DESC LIMIT ?",
            (job_id, limit),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def count_cron_logs(
        self, job_id: str | None = None, *, hide_empty: bool = False,
        session_id: str | None = None,
    ) -> int:
        return await self._count_cron_logs(job_id, False if hide_empty else None, session_id)

    async def count_empty_cron_logs(
        self, job_id: str | None = None, *, session_id: str | None = None,
    ) -> int:
        """The number of source runs that found nothing new."""
        return await self._count_cron_logs(job_id, True, session_id)

    async def _count_cron_logs(
        self, job_id: str | None, empty: bool | None, session_id: str | None = None,
    ) -> int:
        where, params = _logs_filter(job_id, empty, session_id)
        async with self._read(
            f"SELECT COUNT(*) FROM cron_logs {where}", params,
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

    async def get_cron_job_stats(self, days: int = 7) -> dict[str, dict[str, int]]:
        """Per job, the runs that started in the last ``days`` days, by status.

        ``{job_id: {"runs", "success", "error", "missed"}}``. ``runs`` counts
        every run, also one that is still going or was stopped.
        """
        stats: dict[str, dict[str, int]] = {}
        async with self._read(
            "SELECT job_id, COUNT(*) AS runs, "
            "SUM(status = 'success') AS success, SUM(status = 'error') AS error, "
            "SUM(status = 'missed') AS missed "
            "FROM cron_logs WHERE started_at >= datetime('now', ? || ' days') "
            "GROUP BY job_id",
            (f"-{days}",),
        ) as cursor:
            async for row in cursor:
                stats[row["job_id"]] = {
                    key: int(row[key] or 0) for key in ("runs", "success", "error", "missed")
                }
        return stats

    async def get_last_cron_runs(self) -> dict[str, dict]:
        """Per job, its latest run:
        ``{job_id: {"status", "started_at", "finished_at", "session_id"}}``.

        ``status`` is None while the run is going. ``session_id`` is None
        for a run without a session, and when its session no longer exists.
        """
        async with self._read(
            "SELECT r.job_id, r.status, r.started_at, r.finished_at, "
            f"{_existing_session('r')} AS session_id FROM ({_ranked()}) AS r "
            "WHERE r.row_rank = 1",
        ) as cursor:
            return {
                row["job_id"]: {
                    "status": row["status"],
                    "started_at": row["started_at"],
                    "finished_at": row["finished_at"],
                    "session_id": row["session_id"],
                }
                async for row in cursor
            }

    async def get_last_finished_cron_runs(self) -> dict[str, dict]:
        """Per job, its latest run that has a result (``success`` or ``error``):
        ``{job_id: {"status", "started_at", "finished_at", "summary", "error", "session_id"}}``.

        While a run of the job is going, this is the run before it. A
        ``missed`` or ``stopped`` row is not a run with a result. A job that has no such
        run has no entry. ``session_id`` is None when the session of the run
        no longer exists.
        """
        keys = ("status", "started_at", "finished_at", "summary", "error")
        async with self._read(
            f"SELECT r.job_id, {', '.join(f'r.{key}' for key in keys)}, "
            f"{_existing_session('r')} AS session_id "
            f"FROM ({_ranked(f'WHERE {_COMPLETED}')}) AS r WHERE r.row_rank = 1",
        ) as cursor:
            return {
                row["job_id"]: {key: row[key] for key in (*keys, "session_id")}
                async for row in cursor
            }

    async def get_running_cron_runs(self, log_ids: Collection[int]) -> dict[str, dict]:
        """Per job with a run that goes on:
        ``{job_id: {"runs", "started_at", "session_id"}}``.

        ``log_ids`` are the rows of the runs that are in progress, as the
        cron service knows them. A row without a result does not tell by
        itself: a process that stopped during a run left its row behind.

        ``runs`` is how many of the job's runs go on: a run that somebody
        starts by hand can overlap a scheduled one. ``started_at`` and
        ``session_id`` are of the one that started last. A job with no such
        run has no entry.
        """
        if not log_ids:
            return {}
        marks = ", ".join("?" * len(log_ids))
        async with self._read(
            "SELECT r.job_id, r.runs, r.started_at, r.session_id "
            "FROM (SELECT *, COUNT(*) OVER (PARTITION BY job_id) AS runs, "
            "ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY started_at DESC, id DESC) "
            f"AS row_rank FROM cron_logs WHERE id IN ({marks}) AND status IS NULL) AS r "
            "WHERE r.row_rank = 1",
            tuple(log_ids),
        ) as cursor:
            return {
                row["job_id"]: {
                    "runs": row["runs"],
                    "started_at": row["started_at"],
                    "session_id": row["session_id"],
                }
                async for row in cursor
            }

    async def get_last_cron_start(self, job_id: str) -> str | None:
        """When the latest run of a job started, whether or not it has ended.

        A ``missed`` row is not a run: it never started. None when the job
        has no run on record.
        """
        async with self.db.execute(
            "SELECT started_at FROM cron_logs WHERE job_id = ? AND status IS NOT 'missed' "
            "ORDER BY started_at DESC, id DESC LIMIT 1",
            (job_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return row["started_at"] if row else None

    async def get_previous_cron_status(self, log_id: int) -> str | None:
        """The status of the run before run ``log_id``: the latest run of the
        same job that started before it and has a result.

        Only ``success`` and ``error`` count (``_COMPLETED``). A run that
        started earlier and is still going is skipped, so two runs that
        overlap can both see the run before them, but neither misses it.
        None when there is no such run.
        """
        async with self.db.execute(
            "SELECT p.status FROM cron_logs AS p JOIN cron_logs AS c ON c.id = ? "
            "AND p.job_id = c.job_id "
            f"WHERE p.{_COMPLETED} AND (p.started_at < c.started_at "
            "OR (p.started_at = c.started_at AND p.id < c.id)) "
            "ORDER BY p.started_at DESC, p.id DESC LIMIT 1",
            (log_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return row["status"] if row else None

    async def get_failing_cron_streaks(self) -> dict[str, dict]:
        """Per job whose latest finished run failed, its streak of failures:
        ``{job_id: {"failures", "since", "last_run"}}``.

        A streak is the ``error`` runs after the job's latest ``success``, in
        the order that :meth:`get_previous_cron_status` uses (start, then id).
        ``missed`` and ``stopped`` rows and runs that are still going are not
        runs with a result, so they neither count nor end a streak. ``since`` and
        ``last_run`` are the ``started_at`` of the first and of the latest
        run of the streak, as stored. A job whose latest finished run
        succeeded has no entry. The retention of the logs can delete the
        older runs of a long streak, which then counts from its oldest row
        that is kept.
        """
        async with self._read(
            "SELECT e.job_id, COUNT(*) AS failures, MIN(e.started_at) AS since, "
            "MAX(e.started_at) AS last_run FROM cron_logs AS e "
            "WHERE e.status = 'error' AND NOT EXISTS ("
            "SELECT 1 FROM cron_logs AS s WHERE s.job_id = e.job_id AND s.status = 'success' "
            "AND (s.started_at > e.started_at OR (s.started_at = e.started_at AND s.id > e.id))"
            ") GROUP BY e.job_id",
        ) as cursor:
            return {
                row["job_id"]: {
                    "failures": row["failures"],
                    "since": row["since"],
                    "last_run": row["last_run"],
                }
                async for row in cursor
            }

    async def get_finished_cron_runs(
        self, job_ids: Collection[str], limit: int,
    ) -> dict[str, list[dict]]:
        """Per job of ``job_ids``, its last ``limit`` finished runs, oldest first:
        ``{job_id: [{"status", "started_at", "finished_at", "cost_usd"}]}``.

        ``status`` is ``success``, ``error`` or ``stopped``. Missed runs, runs
        without a result and source runs that found nothing new
        (:data:`EMPTY_RUN`) are left out. A job without such a run has no
        entry. ``cost_usd`` is what the session of the run has cost. It is
        None when the session no longer exists or other runs share it: only
        the cost of the whole session is known.
        """
        async with self._read(
            "WITH latest AS ("
            "SELECT l.id, l.job_id, l.status, l.started_at, l.finished_at, l.session_id "
            "FROM json_each(?) AS j JOIN cron_logs AS l ON l.id IN ("
            "SELECT r.id FROM cron_logs AS r WHERE r.job_id = j.value "
            "AND r.status IN ('success', 'error', 'stopped') "
            f"AND r.finished_at IS NOT NULL AND NOT {EMPTY_RUN} "
            "ORDER BY r.started_at DESC, r.id DESC LIMIT ?)), "
            "used AS (SELECT session_id, COUNT(*) AS runs FROM cron_logs "
            "WHERE session_id IN (SELECT session_id FROM latest) GROUP BY session_id) "
            "SELECT latest.*, CASE WHEN used.runs = 1 THEN s.total_cost_usd END AS cost_usd "
            "FROM latest LEFT JOIN used ON used.session_id = latest.session_id "
            "LEFT JOIN sessions AS s ON s.id = latest.session_id "
            "ORDER BY latest.started_at, latest.id",
            (json.dumps(list(job_ids)), limit),
        ) as cursor:
            runs: dict[str, list[dict]] = {}
            async for row in cursor:
                runs.setdefault(row["job_id"], []).append({
                    key: row[key] for key in ("status", "started_at", "finished_at", "cost_usd")
                })
            return runs

    async def get_last_successful_cron_run(self, job_id: str) -> dict | None:
        """Get the most recent successful cron_logs entry for a job."""
        async with self.db.execute(
            "SELECT * FROM cron_logs WHERE job_id = ? AND status = 'success' ORDER BY finished_at DESC LIMIT 1",
            (job_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def has_activity_since_cron_run(
        self,
        job_id: str,
        *,
        ignore_jobs: Iterable[str] = (),
        overlap_seconds: int = 0,
        until: datetime | None = None,
    ) -> bool:
        """Whether the agent has worked since the job's last successful run
        started, not counting the work of the job itself or of a job of
        ``ignore_jobs``. For a catch-up, the window starts at the moment that
        it stood in for (``cron_logs.as_of``, see :meth:`log_cron_start`):
        what was recorded after that moment, the message that woke the
        machine above all, did not start it and counts for the next run.

        Two records count as work, each in a session that belongs to none of
        those jobs:

        * a row of ``session_usage``: a turn ended and reported its usage,
          whatever started it (a chat, a channel message, a wakeup, a hook,
          another cron job, a workflow run);
        * a session whose ``updated_at`` moved: a message was stored in it.
          A turn that somebody asked for stores what it was asked when it
          starts, so such a turn counts from then on, and also when it is
          stopped or fails before it reports any usage; so does a
          conversation taken in from an external agent. A turn that the
          agent starts for itself (a wakeup, a continuation after background
          work) stores its messages without moving ``updated_at``: it counts
          by its usage row, when it ends with one.

        ``overlap_seconds`` moves the start of the window back by that much,
        so what happened in that time before the last run counts again. A job
        with no successful run in ``cron_logs`` has no window start: any work
        counts. The cleanup keeps the latest finished run of each job, so the
        start outlives the 14 days unless a later run failed.

        ``until`` ends the window: only work recorded before it counts. A
        catch-up asks about the time the run it stands in for came due. It
        must be timezone-aware: a naive time raises ``ValueError``. A session
        has one ``updated_at``, the time of its latest message, so a message
        stored after ``until`` hides the session's earlier ones from this
        record; a turn that reported its usage before ``until`` still counts.

        The sessions of a job are its cron sessions, ``cron:<job>`` and
        ``cron:<job>:<run id>``, and the sessions of the workflow runs that
        the job or one of those sessions started, a review loop's legs
        included (:func:`_sessions_of_jobs`).
        """
        async with self.db.execute(
            "SELECT datetime(COALESCE(as_of, started_at), ?) FROM cron_logs "
            "WHERE job_id = ? AND status = 'success' "
            "ORDER BY datetime(started_at) DESC, id DESC LIMIT 1",
            (f"-{max(0, int(overlap_seconds))} seconds", job_id),
        ) as cursor:
            row = await cursor.fetchone()
        since = row[0] if row else None
        before = _utc_text(until, "has_activity_since_cron_run") if until else None

        jobs = list(dict.fromkeys((job_id, *ignore_jobs)))
        # Both columns hold UTC. session_usage.created_at is SQLite's
        # CURRENT_TIMESTAMP text, the form datetime() returns, so it compares
        # as text. sessions.updated_at is ISO 8601 where a message moved it
        # and CURRENT_TIMESTAMP text where none has: the day picks the rows
        # through the index, and datetime() compares what either form says.
        checks = (
            ("session_usage.session_id", "created_at >= ?", [since], "created_at < ?", ""),
            (
                "sessions.id",
                "updated_at >= ? AND datetime(updated_at) >= ?",
                [since[:10], since] if since else [],
                "datetime(updated_at) < ?",
                "COALESCE(message_count, 0) > 0",
            ),
        )
        for column, window, window_params, end, extra in checks:
            clauses, params = [], []
            if since is not None:
                clauses.append(window)
                params += window_params
            if before is not None:
                clauses.append(end)
                params.append(before)
            if extra:
                clauses.append(extra)
            mine, mine_params = _sessions_of_jobs(column, jobs)
            clauses.append(f"NOT ({mine})")
            params += mine_params
            table = column.partition(".")[0]
            async with self.db.execute(
                f"SELECT 1 FROM {table} WHERE {' AND '.join(clauses)} LIMIT 1",
                tuple(params),
            ) as cursor:
                if await cursor.fetchone() is not None:
                    return True
        return False

    async def count_cron_job_plans_in_review(self, job_id: str) -> int:
        """How many of the job's proposals wait for review.

        A proposal is a task with a plan in review (``pending``: proposed,
        and neither approved nor declined). A plan is in review until
        somebody decides it, however old it is, or until its task is
        closed: ``task_done`` closes the plan that waits for review with
        the task. A plan can still be in review for a task that is done,
        when it was proposed after the close or the task was closed by a
        release from before that rule, and it counts like any other. So the
        count is what the Plans page shows a person to decide. A plan whose
        task has no row is left out: no decision could be made on it.

        The proposal is the job's when one of the job's sessions
        (:func:`_sessions_of_jobs`) proposed the plan in review, or a plan
        that it replaces: a ``superseded`` plan of the task with no decided
        plan after it. So a revision counts whichever session wrote it: a
        person's chat, or the planner session that takes the revision of a
        plan whose own session was deleted. A plan of the job that was
        decided does not make a later plan for the same task the job's.

        A plan keeps the id of the session that proposed it after that
        session is deleted, so a workflow run is found by the run id in the
        session id. A leg of a review loop is still known by the loop's link
        to the session that started it, which goes with that session.
        """
        mine, params = _sessions_of_jobs("q.session_id", [job_id], runs_by_id=True)
        async with self.db.execute(
            "SELECT COUNT(DISTINCT p.task_id) FROM plans p "
            "JOIN tasks t ON t.id = p.task_id "
            "WHERE p.status = 'pending' AND EXISTS ("
            "SELECT 1 FROM plans q WHERE q.task_id = p.task_id "
            f"AND q.status IN ('pending', 'superseded') AND ({mine}) "
            "AND NOT EXISTS (SELECT 1 FROM plans d WHERE d.task_id = q.task_id "
            "AND d.version > q.version "
            "AND d.status NOT IN ('pending', 'superseded')))",
            tuple(params),
        ) as cursor:
            row = await cursor.fetchone()
        return int(row[0]) if row else 0

    async def get_latest_cron_session_id(self, job_id: str) -> str | None:
        """Return the most recently active session id for a cron job.

        Looks at the persistent form (``cron:<job>``) and at the job's newest
        per-run sessions (``cron:<job>:<run id>``), :data:`_LATEST_RUNS` of
        them. A run id starts with the UTC time the run began, so the newest
        ids are the newest runs. A job that runs every few minutes has tens
        of thousands of run sessions, and reading them all to find the latest
        took seconds for each job of the list.

        A run id starts with a digit, so the per-run sessions are among the
        ids from ``cron:<job>:0`` up to, not including, ``cron:<job>::`` (the
        character after ``9``). Written as that range the primary key finds
        them. ``LIKE 'cron:<job>:%'`` reads every session instead: LIKE
        ignores case and the key is ordered by bytes, so SQLite cannot use
        the key for it. What follows the job id must then be a run id, as in
        :func:`_cron_session_of`: ``cron:a:2b:<run id>`` is a session of the
        job ``a:2b``, not a run of ``a``.
        """
        runs = f"cron:{job_id}:"
        columns = "id, last_activity_at, updated_at, created_at"
        rest = len(runs) + 1
        async with self._read(
            f"""SELECT id FROM (
                    SELECT {columns} FROM sessions WHERE id = ?
                    UNION ALL
                    SELECT * FROM (
                        SELECT {columns} FROM sessions
                        WHERE id >= ? AND id < ?
                        AND (substr(id, ?) GLOB ? OR substr(id, ?) GLOB ?)
                        ORDER BY id DESC LIMIT ?
                    )
                )
                ORDER BY COALESCE(last_activity_at, updated_at, created_at) DESC
                LIMIT 1""",
            (
                f"cron:{job_id}", runs + "0", runs + ":",
                rest, _RUN_ID_GLOBS[0], rest, _RUN_ID_GLOBS[1], _LATEST_RUNS,
            ),
        ) as cursor:
            row = await cursor.fetchone()
            return row["id"] if row else None

    async def get_recent_cron_runs(self, hours: int = 6) -> list[dict]:
        """Get all successful cron runs within the last N hours."""
        async with self._read(
            """SELECT job_id, finished_at FROM cron_logs
               WHERE status = 'success'
               AND finished_at > datetime('now', ? || ' hours')
               ORDER BY finished_at DESC""",
            (f"-{hours}",),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def cleanup_old_cron_logs(self, days: int = 14) -> int:
        """Delete cron_logs entries older than ``days``. Returns rows deleted.

        Cron logs grow unbounded — a single source running every 5 minutes
        produces ~100 rows/day. Without retention the table reaches tens of
        thousands of rows and the unfiltered "latest N" query (used by the
        diagnostics endpoint) degrades to a full-table scan + memory sort.

        The latest finished run of each job (``_COMPLETED``) stays, however
        old: the failure notice of the next run compares with it, so a job
        that runs less often than every ``days`` days and keeps failing does
        not send the notice again.
        """
        result = await self._write(
            "DELETE FROM cron_logs WHERE started_at < datetime('now', ? || ' days') "
            f"AND id NOT IN (SELECT id FROM ({_ranked('WHERE ' + _COMPLETED)}) "
            "WHERE row_rank = 1)",
            (f"-{days}",),
        )
        return result.rowcount or 0

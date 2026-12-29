"""Token usage tracking data access methods."""

from __future__ import annotations


# ---------------------------------------------------------------------------
# Model pricing (per 1M tokens, USD)
# ---------------------------------------------------------------------------
# Mirrors Claude Code's modelCost.ts pricing tiers.
# Cache writes are billed at different rates depending on TTL:
#   5m TTL = 1.25x base input   (default)
#   1h TTL = 2.00x base input   (claude.ai subscriber default; opt-in via
#                                ENABLE_PROMPT_CACHING_1H for API key users)
# Key: canonical model short-name substring → (input, output, cache_read,
# cache_write_5m, cache_write_1h, web_search_per_req)
MODEL_PRICING: dict[str, tuple[float, float, float, float, float, float]] = {
    # Fable: 5.2 is the current one ($8/$40, cache reads at 0.025x = $0.20);
    # 5.1 kept the $10/$50 tier but already read the cache at 0.025x ($0.25);
    # Fable 5 reads at the usual 0.1x ($1). Most-specific key first — the bare
    # "fable-5" row must not catch 5.1 or 5.2. Verified 2026-11-09.
    "fable-5-2":  (8,   40, 0.20, 10.00, 16.00, 0.01),  # Fable 5.2 (2x Opus 5.5)
    "fable-5-1":  (10,  50, 0.25, 12.50, 20.00, 0.01),  # Fable 5.1
    "fable-5":    (10,  50, 1.00, 12.50, 20.00, 0.01),  # Fable 5 (Mythos-class, ~2x Opus)
    # Opus 5.6 and Sonnet 5.6 keep the 5.5 prices, cache reads at 0.05x
    # included. They need their own rows all the same: without them the bare
    # "opus-5" and "sonnet-5" rows match, a generation back ($5/$25 for Opus,
    # $0.20 cache reads for Sonnet).
    "opus-5-6":   (4,   20, 0.20,  5.00,  8.00, 0.01),  # Opus 5.6 standard (verified 2026-12-21)
    "opus-5-5":   (4,   20, 0.20,  5.00,  8.00, 0.01),  # Opus 5.5 standard (verified 2026-09-22)
    "opus-5":     (5,   25, 0.50,  6.25, 10.00, 0.01),  # Opus 5 standard (verified 2026-07-28)
    "sonnet-5-6": (2,   10, 0.10,  2.50,  4.00, 0.01),  # Sonnet 5.6 standard (verified 2026-12-21)
    "sonnet-5-5": (2,   10, 0.10,  2.50,  4.00, 0.01),  # Sonnet 5.5 standard (verified 2026-10-13)
    "sonnet-5":   (2,   10, 0.20,  2.50,  4.00, 0.01),  # Sonnet 5 standard (verified 2026-09-28)
    "opus-4-8":   (5,   25, 0.50,  6.25, 10.00, 0.01),  # Opus 4.8 standard
    "opus-4-7":   (5,   25, 0.50,  6.25, 10.00, 0.01),  # Opus 4.7 standard
    "opus-4-6":   (5,   25, 0.50,  6.25, 10.00, 0.01),  # Opus 4.6 standard
    "opus-4-5":   (5,   25, 0.50,  6.25, 10.00, 0.01),  # Opus 4.5
    "opus-4-1":   (15,  75, 1.50, 18.75, 30.00, 0.01),  # Opus 4.1
    "opus-4":     (15,  75, 1.50, 18.75, 30.00, 0.01),  # Opus 4
    "sonnet-4":   (3,   15, 0.30,  3.75,  6.00, 0.01),  # Sonnet 4.x
    # Haiku 5.5 prompts over 100k tokens cost 5x these rates. Usage is summed
    # per turn, not per request, so the estimate uses the lower rates.
    "haiku-5-5":  (0.1, 0.5, 0.01, 0.125, 0.20, 0.01),  # Haiku 5.5, prompts up to 100k (verified 2026-10-13)
    "haiku-4-5":  (1,    5, 0.10,  1.25,  2.00, 0.01),  # Haiku 4.5
    "haiku-3-5":  (0.8,  4, 0.08,  1.00,  1.60, 0.01),  # Haiku 3.5
}

# Default fallback when model is unknown or None
DEFAULT_PRICING = (5, 25, 0.50, 6.25, 10.00, 0.01)  # Opus 4.6 standard

# Cron session ids (see ``SessionManager.create_cron_session``,
# ``CronService._start_new_generation`` and ``new_cron_run_id``):
#   cron:<job>                            legacy stable persistent session
#   cron:<job>:<YYYYmmdd-HHMMSS>-<8 hex>  isolated run / persistent generation
#   cron:<job>:<YYYYmmdd-HHMMSS>          the same, from older versions
# The run globs match the last two forms, so the job id can be cut out of
# them even when the job id itself contains ``:``.
_CRON_RUN_STAMP_GLOB = "[0-9]" * 8 + "-" + "[0-9]" * 6
_CRON_RUN_SESSION_GLOB = "cron:?*:" + _CRON_RUN_STAMP_GLOB + "-" + "[0-9a-f]" * 8
# len("cron:") + len(":YYYYmmdd-HHMMSS-xxxxxxxx")
_CRON_RUN_SESSION_OVERHEAD = 5 + 25
_CRON_OLD_RUN_SESSION_GLOB = "cron:?*:" + _CRON_RUN_STAMP_GLOB
# len("cron:") + len(":YYYYmmdd-HHMMSS")
_CRON_OLD_RUN_SESSION_OVERHEAD = 5 + 16


def _get_pricing(
    model: str | None,
) -> tuple[float, float, float, float, float, float]:
    """Resolve model string to pricing tier.

    Returns ``(input, output, cache_read, cache_write_5m, cache_write_1h,
    web_search_per_req)`` per 1M tokens (web_search per request).
    """
    if not model:
        return DEFAULT_PRICING
    m = model.lower()
    # Check from most specific to least specific
    for key, pricing in MODEL_PRICING.items():
        if key in m:
            return pricing
    return DEFAULT_PRICING


class UsageStore:
    """Mixin providing per-turn token usage persistence and aggregate queries."""

    async def record_turn_usage(
        self,
        session_id: str,
        input_tokens: int,
        output_tokens: int,
        cache_creation: int,
        cache_read: int,
        max_context: int,
        *,
        cache_creation_5m: int = 0,
        cache_creation_1h: int = 0,
        model: str | None = None,
        cost_usd: float | None = None,
        cost_basis: str = "unknown",
        estimated_cost_usd: float | None = None,
        duration_ms: int | None = None,
        duration_api_ms: int | None = None,
        num_turns: int = 1,
        web_search_requests: int = 0,
        web_fetch_requests: int = 0,
    ) -> None:
        """Record token usage for a single agent turn.

        ``cache_creation_5m`` and ``cache_creation_1h`` are the ephemeral
        TTL split reported by the Anthropic API under
        ``usage.cache_creation``. They sum to ``cache_creation`` when the
        API returns the split; otherwise both default to 0 and only the
        aggregate is preserved.
        """
        await self._write(
            "INSERT INTO session_usage "
            "(session_id, input_tokens, output_tokens, "
            "cache_creation_input_tokens, cache_read_input_tokens, "
            "cache_creation_5m_input_tokens, cache_creation_1h_input_tokens, "
            "max_context_tokens, model, cost_usd, cost_basis, estimated_cost_usd, duration_ms, "
            "duration_api_ms, num_turns, web_search_requests, web_fetch_requests) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                session_id, input_tokens, output_tokens,
                cache_creation, cache_read,
                cache_creation_5m, cache_creation_1h,
                max_context,
                model, cost_usd, cost_basis, estimated_cost_usd, duration_ms,
                duration_api_ms, num_turns,
                web_search_requests, web_fetch_requests,
            ),
        )

    async def add_session_cost(self, session_id: str, cost_usd: float) -> None:
        """Add to the session's total cost. In one statement: a side question
        and a turn of the session can end at the same time."""
        await self._write(
            "UPDATE sessions SET total_cost_usd = COALESCE(total_cost_usd, 0) + ? WHERE id = ?",
            (cost_usd, session_id),
        )

    async def get_session_usage_totals(self, session_id: str) -> dict:
        """Aggregate token usage for a session."""
        async with self.db.execute(
            """
            SELECT
                COUNT(*) as turns,
                COALESCE(SUM(input_tokens), 0) as total_input,
                COALESCE(SUM(output_tokens), 0) as total_output,
                COALESCE(SUM(cache_creation_input_tokens), 0) as total_cache_creation,
                COALESCE(SUM(cache_creation_5m_input_tokens), 0) as total_cache_creation_5m,
                COALESCE(SUM(cache_creation_1h_input_tokens), 0) as total_cache_creation_1h,
                COALESCE(SUM(cache_read_input_tokens), 0) as total_cache_read,
                MAX(max_context_tokens) as max_context,
                COALESCE(SUM(cost_usd), 0) as total_cost_usd,
                COALESCE(SUM(estimated_cost_usd), 0) as total_estimated_cost_usd,
                COALESCE(SUM(web_search_requests), 0) as total_web_searches,
                COALESCE(SUM(web_fetch_requests), 0) as total_web_fetches
            FROM session_usage WHERE session_id = ?
            """,
            (session_id,),
        ) as cursor:
            row = await cursor.fetchone()
            if not row or row[0] == 0:
                return {"turns": 0, "total_input": 0, "total_output": 0,
                        "total_cache_creation": 0,
                        "total_cache_creation_5m": 0,
                        "total_cache_creation_1h": 0,
                        "total_cache_read": 0,
                        "max_context": 0, "total_cost_usd": 0,
                        "total_estimated_cost_usd": 0,
                        "total_web_searches": 0, "total_web_fetches": 0}
            return dict(row)

    async def spawned_cost_last_day(self) -> float:
        """The effective cost (see :meth:`get_session_effective_cost`) of the
        turns that the spawned sessions (source ``agent``) recorded in the
        last 24 hours."""
        async with self.db.execute(
            """
            SELECT COALESCE(SUM(
                CASE WHEN u.cost_usd IS NOT NULL AND u.cost_usd > 0
                     THEN u.cost_usd
                     ELSE COALESCE(u.estimated_cost_usd, 0)
                END), 0)
            FROM session_usage u JOIN sessions s ON s.id = u.session_id
            WHERE s.source = 'agent' AND u.created_at >= datetime('now', '-1 day')
            """,
        ) as cursor:
            row = await cursor.fetchone()
            return float(row[0] or 0.0)

    async def get_session_effective_cost(self, session_id: str) -> float:
        """Best-available dollar spend for a session.

        Per turn: billed ``cost_usd`` when present and positive, else the
        API-equivalent ``estimated_cost_usd`` (Codex ChatGPT-auth turns
        report ``cost_usd`` NULL/0 with ``cost_basis`` of
        ``chatgpt_credit``/``api_equivalent_estimate`` — the real spend
        lives in the estimate column). This is the budget-enforcement
        meter for workflow runs: a plain ``SUM(cost_usd)`` reads $0 for
        subscription-auth Codex runs.
        """
        async with self.db.execute(
            """
            SELECT COALESCE(SUM(
                CASE WHEN cost_usd IS NOT NULL AND cost_usd > 0
                     THEN cost_usd
                     ELSE COALESCE(estimated_cost_usd, 0)
                END), 0)
            FROM session_usage WHERE session_id = ?
            """,
            (session_id,),
        ) as cursor:
            row = await cursor.fetchone()
            return float(row[0] or 0.0)

    async def get_usage_by_period(self, days: int = 7) -> list[dict]:
        """Daily aggregated usage for the past N days."""
        async with self._read(
            """
            SELECT
                DATE(created_at) as date,
                COUNT(*) as turns,
                SUM(input_tokens) as input_tokens,
                SUM(output_tokens) as output_tokens,
                SUM(cache_creation_input_tokens) as cache_creation,
                SUM(cache_creation_5m_input_tokens) as cache_creation_5m,
                SUM(cache_creation_1h_input_tokens) as cache_creation_1h,
                SUM(cache_read_input_tokens) as cache_read,
                COALESCE(SUM(cost_usd), 0) as cost_usd,
                COALESCE(SUM(estimated_cost_usd), 0) as estimated_cost_usd,
                COALESCE(SUM(web_search_requests), 0) as web_searches
            FROM session_usage
            WHERE created_at >= DATE('now', ?)
            GROUP BY DATE(created_at)
            ORDER BY date DESC
            """,
            (f"-{days} days",),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_usage_by_source(self, days: int = 7) -> list[dict]:
        """Usage aggregated by session source (web, cron, telegram, etc.)."""
        async with self._read(
            """
            SELECT
                s.source,
                COUNT(DISTINCT u.session_id) as sessions,
                COUNT(*) as turns,
                SUM(u.input_tokens) as input_tokens,
                SUM(u.output_tokens) as output_tokens,
                SUM(u.cache_creation_input_tokens) as cache_creation,
                SUM(u.cache_creation_5m_input_tokens) as cache_creation_5m,
                SUM(u.cache_creation_1h_input_tokens) as cache_creation_1h,
                SUM(u.cache_read_input_tokens) as cache_read,
                COALESCE(SUM(u.cost_usd), 0) as cost_usd,
                COALESCE(SUM(u.estimated_cost_usd), 0) as estimated_cost_usd,
                COALESCE(SUM(u.web_search_requests), 0) as web_searches
            FROM session_usage u
            JOIN sessions s ON s.id = u.session_id
            WHERE u.created_at >= DATE('now', ?)
            GROUP BY s.source
            ORDER BY COALESCE(SUM(u.cost_usd), 0) DESC
            """,
            (f"-{days} days",),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_usage_by_model(self, days: int = 7) -> list[dict]:
        """Usage aggregated by model for the past N days."""
        async with self._read(
            """
            SELECT
                COALESCE(model, 'unknown') as model,
                COUNT(*) as turns,
                SUM(input_tokens) as input_tokens,
                SUM(output_tokens) as output_tokens,
                SUM(cache_creation_input_tokens) as cache_creation,
                SUM(cache_creation_5m_input_tokens) as cache_creation_5m,
                SUM(cache_creation_1h_input_tokens) as cache_creation_1h,
                SUM(cache_read_input_tokens) as cache_read,
                COALESCE(SUM(cost_usd), 0) as cost_usd,
                COALESCE(SUM(estimated_cost_usd), 0) as estimated_cost_usd,
                COALESCE(SUM(web_search_requests), 0) as web_searches
            FROM session_usage
            WHERE created_at >= DATE('now', ?)
            GROUP BY COALESCE(model, 'unknown')
            ORDER BY COALESCE(SUM(cost_usd), 0) DESC
            """,
            (f"-{days} days",),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_usage_by_cron_job(self, days: int = 7) -> list[dict]:
        """Usage aggregated by the cron job that caused it, past N days.

        A turn belongs to a job when its session is one of:

        * a session of the job — ``cron:<job>`` or
          ``cron:<job>:<YYYYmmdd-HHMMSS>``; the job id is read from the
          session id. (A legacy stable ``cron:<job>`` session of a job whose
          id itself ends in ``:<YYYYmmdd-HHMMSS>`` cannot be told apart from
          a run session of the shorter id and is attributed to the latter.)
        * the ``workflow:<run>`` session of a workflow run that the job
          started, either as a workflow-run job (``created_by`` is
          ``cron:<job>``, which holds the exact job id) or through a tool
          call in one of its sessions (``created_by`` is
          ``session:<cron session id>``). Only this one hop is followed:
          review-loop legs and runs started from another workflow run are
          not attributed.

        These links are permanent, so attribution does not depend on
        ``cron_logs`` retention. Every turn in a job's session counts,
        including wakeups and messages a user sends in the cron chat.
        Workflow-run turns have source ``workflow``, so the per-job totals
        can exceed the ``cron`` row of :meth:`get_usage_by_source`.

        ``runs`` counts the job's ``cron_logs`` rows in the same window
        that did agent work: rows linked to a cron session, and rows linked
        to a workflow run that began execution (``started_at`` is set at
        dispatch, so a run still queued or cancelled in the queue does not
        count). Rows for runs that did no work (missed, lock-skipped,
        workflow runs disabled or refused by ``start_run``, failed before a
        session was chosen, source runners) have no session link, and
        gate-skipped runs are not logged, so ``cost_usd / runs`` is the
        average spend per run. Jobs without usage are omitted.
        """
        window = f"-{days} days"
        async with self._read(
            """
            WITH workflow_origins AS (
                -- The cron job or cron session that started each workflow
                -- run. workflow_runs.session_id is not UNIQUE, so collapse
                -- to one row per session to rule out join fan-out.
                SELECT session_id, MIN(created_by) AS created_by
                FROM workflow_runs
                WHERE session_id IS NOT NULL
                  AND (created_by GLOB 'cron:?*'
                       OR created_by GLOB 'session:cron:?*')
                GROUP BY session_id
            ),
            usage_origin AS (
                -- origin_job: an exact job id. origin_session: a cron
                -- session id, which still carries any run suffix.
                SELECT
                    CASE WHEN u.session_id NOT GLOB 'cron:?*'
                              AND w.created_by GLOB 'cron:?*'
                         THEN substr(w.created_by, 6) END AS origin_job,
                    CASE WHEN u.session_id GLOB 'cron:?*' THEN u.session_id
                         WHEN w.created_by GLOB 'session:cron:?*'
                         THEN substr(w.created_by, 9) END AS origin_session,
                    u.*
                FROM session_usage u
                LEFT JOIN workflow_origins w ON w.session_id = u.session_id
                WHERE u.created_at >= DATE('now', ?)
            ),
            attributed AS (
                SELECT
                    CASE WHEN origin_job IS NOT NULL THEN origin_job
                         WHEN origin_session GLOB ? THEN substr(
                             origin_session, 6, length(origin_session) - ?)
                         WHEN origin_session GLOB ? THEN substr(
                             origin_session, 6, length(origin_session) - ?)
                         ELSE substr(origin_session, 6) END AS job_id,
                    *
                FROM usage_origin
                WHERE origin_job IS NOT NULL
                   OR origin_session GLOB 'cron:?*'
            ),
            runs AS (
                -- Cron links a workflow-run job's log row to
                -- 'workflow:<run-id>' right after start_run, while the run
                -- can still be queued; count it only once it was dispatched.
                SELECT c.job_id, COUNT(*) AS runs
                FROM cron_logs c
                LEFT JOIN workflow_runs wr
                       ON c.session_id GLOB 'workflow:?*'
                      AND wr.id = substr(c.session_id, 10)
                WHERE c.started_at >= DATE('now', ?)
                  AND c.session_id IS NOT NULL
                  AND (c.session_id NOT GLOB 'workflow:?*'
                       OR wr.started_at IS NOT NULL)
                GROUP BY c.job_id
            )
            SELECT
                a.job_id,
                COALESCE(MAX(r.runs), 0) as runs,
                COUNT(DISTINCT a.session_id) as sessions,
                COUNT(*) as turns,
                SUM(a.input_tokens) as input_tokens,
                SUM(a.output_tokens) as output_tokens,
                SUM(a.cache_creation_input_tokens) as cache_creation,
                SUM(a.cache_creation_5m_input_tokens) as cache_creation_5m,
                SUM(a.cache_creation_1h_input_tokens) as cache_creation_1h,
                SUM(a.cache_read_input_tokens) as cache_read,
                COALESCE(SUM(a.cost_usd), 0) as cost_usd,
                COALESCE(SUM(a.estimated_cost_usd), 0) as estimated_cost_usd,
                COALESCE(SUM(a.web_search_requests), 0) as web_searches
            FROM attributed a
            LEFT JOIN runs r ON r.job_id = a.job_id
            GROUP BY a.job_id
            ORDER BY COALESCE(SUM(a.cost_usd), 0) DESC, a.job_id
            """,
            (
                window,
                _CRON_RUN_SESSION_GLOB, _CRON_RUN_SESSION_OVERHEAD,
                _CRON_OLD_RUN_SESSION_GLOB, _CRON_OLD_RUN_SESSION_OVERHEAD,
                window,
            ),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def get_cache_hit_rate(
        self, session_id: str | None = None, days: int = 7,
    ) -> dict:
        """Calculate cache hit rate: cache_read / total_input."""
        if session_id:
            query = """
                SELECT
                    COALESCE(SUM(cache_read_input_tokens), 0) as total_read,
                    COALESCE(SUM(cache_creation_input_tokens), 0) as total_creation,
                    COALESCE(SUM(input_tokens), 0) as total_input
                FROM session_usage WHERE session_id = ?
            """
            params: tuple = (session_id,)
        else:
            query = """
                SELECT
                    COALESCE(SUM(cache_read_input_tokens), 0) as total_read,
                    COALESCE(SUM(cache_creation_input_tokens), 0) as total_creation,
                    COALESCE(SUM(input_tokens), 0) as total_input
                FROM session_usage WHERE created_at >= DATE('now', ?)
            """
            params = (f"-{days} days",)

        async with self._read(query, params) as cursor:
            row = await cursor.fetchone()
            total_read = row[0] or 0
            total_creation = row[1] or 0
            fresh_input = row[2] or 0
            # SDK's input_tokens is only non-cached input; real total includes all three
            total_all_input = fresh_input + total_read + total_creation
            rate = total_read / total_all_input if total_all_input > 0 else 0.0
            return {
                "rate": round(rate, 4),
                "total_read": total_read,
                "total_creation": total_creation,
                "total_input": total_all_input,
            }

    async def get_usage_summary(self, days: int = 7) -> dict:
        """High-level usage summary for the past N days.

        Billed cost and explicitly labeled estimates stay separate. A token
        estimate is used only when every row predates cost-basis tracking;
        ChatGPT-credit turns must never be presented as API spend.
        """
        async with self._read(
            """
            SELECT
                COUNT(*) as turns,
                COUNT(DISTINCT session_id) as sessions,
                COALESCE(SUM(input_tokens), 0) as total_input,
                COALESCE(SUM(output_tokens), 0) as total_output,
                COALESCE(SUM(cache_read_input_tokens), 0) as total_cache_read,
                COALESCE(SUM(cache_creation_input_tokens), 0) as total_cache_creation,
                COALESCE(SUM(cache_creation_5m_input_tokens), 0) as total_cache_creation_5m,
                COALESCE(SUM(cache_creation_1h_input_tokens), 0) as total_cache_creation_1h,
                COALESCE(SUM(cost_usd), 0) as total_cost_usd,
                COALESCE(SUM(estimated_cost_usd), 0) as total_estimated_cost_usd,
                COALESCE(SUM(CASE WHEN cost_basis != 'unknown' THEN 1 ELSE 0 END), 0)
                    as classified_turns,
                COALESCE(SUM(web_search_requests), 0) as total_web_searches
            FROM session_usage
            WHERE created_at >= DATE('now', ?)
            """,
            (f"-{days} days",),
        ) as cursor:
            row = await cursor.fetchone()
            if not row or row[0] == 0:
                return {"turns": 0, "sessions": 0, "total_input": 0,
                        "total_output": 0, "total_cache_read": 0,
                        "total_cache_creation": 0,
                        "total_cache_creation_5m": 0,
                        "total_cache_creation_1h": 0,
                        "total_cost_usd": 0,
                        "total_estimated_cost_usd": 0,
                        "total_web_searches": 0}
            d = dict(row)
            # Legacy-only databases predate cost_basis and need the historical
            # estimate fallback. Classified ChatGPT rows deliberately remain
            # billed at $0 with their estimate in the separate field.
            if not d["total_cost_usd"] and not d.pop("classified_turns", 0):
                d["total_cost_usd"] = round(estimate_cost_from_totals(d), 4)
            else:
                d["total_cost_usd"] = round(d["total_cost_usd"], 4)
            d["total_estimated_cost_usd"] = round(
                d["total_estimated_cost_usd"], 4,
            )
            return d

    async def get_cache_ttl_turn_rows(self, days: int = 7) -> list[tuple]:
        """Per-turn rows for the cache-TTL savings estimate.

        Returns ``(session_id, source, ts_epoch, model, input_tokens,
        cache_read, write_5m, write_1h)`` ordered by session and time.
        Legacy rows that predate the TTL split report their aggregate
        ``cache_creation_input_tokens`` as 5m writes (the historical
        default).
        """
        async with self.db.execute(
            """
            SELECT u.session_id, COALESCE(s.source, 'unknown'),
                   CAST(strftime('%s', u.created_at) AS REAL),
                   u.model, u.input_tokens, u.cache_read_input_tokens,
                   CASE
                       WHEN u.cache_creation_5m_input_tokens
                            + u.cache_creation_1h_input_tokens > 0
                       THEN u.cache_creation_5m_input_tokens
                       ELSE u.cache_creation_input_tokens
                   END,
                   u.cache_creation_1h_input_tokens
            FROM session_usage u
            LEFT JOIN sessions s ON s.id = u.session_id
            WHERE u.created_at >= DATETIME('now', ?)
            ORDER BY u.session_id, u.created_at, u.id
            """,
            (f"-{days} days",),
        ) as cursor:
            return [tuple(row) async for row in cursor]

    async def delete_session_usage(self, session_id: str) -> None:
        """Delete all usage records for a session (cascade on delete)."""
        await self._write(
            "DELETE FROM session_usage WHERE session_id = ?", (session_id,),
        )


def extract_cache_ttl_split(usage: dict) -> tuple[int, int]:
    """Pull the 5m/1h ephemeral split from the Anthropic ``usage`` dict.

    The API returns this under ``usage.cache_creation`` since the 1-hour
    cache TTL was promoted out of beta. Older responses (or when the
    field is omitted entirely) lack the split; in that case both counts
    return 0 and the caller should rely on the aggregate
    ``cache_creation_input_tokens`` alone.
    """
    cc = usage.get("cache_creation")
    if not isinstance(cc, dict):
        return 0, 0
    return (
        int(cc.get("ephemeral_5m_input_tokens", 0) or 0),
        int(cc.get("ephemeral_1h_input_tokens", 0) or 0),
    )


def estimate_turn_cost(usage: dict, model: str | None = None) -> float:
    """Estimate USD cost from a single turn's token counts.

    Uses model-specific pricing when model is provided, otherwise defaults
    to Opus 4.6 standard pricing.

    Cache writes are split by TTL when ``usage.cache_creation`` carries
    the ephemeral breakdown. When the split is missing (legacy rows /
    older API responses), the aggregate ``cache_creation_input_tokens``
    is billed at the 5-minute rate — the conservative default.

    NOTE: The SDK's ``input_tokens`` is already the *non-cached* portion.
    Total input = input_tokens + cache_read + cache_creation.
    """
    pricing = _get_pricing(model)
    p_input, p_output, p_cache_read, p_cache_5m, p_cache_1h, p_web_search = pricing

    fresh_input = usage.get("input_tokens", 0)
    output_t = usage.get("output_tokens", 0)
    cache_read = usage.get("cache_read_input_tokens", 0)
    cache_create_total = usage.get("cache_creation_input_tokens", 0)
    server_tool = usage.get("server_tool_use") or {}
    web_searches = server_tool.get("web_search_requests", 0)

    # Prefer the explicit 5m/1h split when present (post-v027 rows or
    # raw API usage dicts). Otherwise fall back to the aggregate at the
    # 5-minute rate.
    write_5m, write_1h = extract_cache_ttl_split(usage)
    if write_5m == 0 and write_1h == 0:
        write_5m = cache_create_total

    cost = (
        fresh_input * p_input / 1_000_000
        + cache_read * p_cache_read / 1_000_000
        + write_5m * p_cache_5m / 1_000_000
        + write_1h * p_cache_1h / 1_000_000
        + output_t * p_output / 1_000_000
        + web_searches * p_web_search
    )
    return round(cost, 6)


def compute_turn_cost(
    sdk_cost: float | None,
    prev_cumulative: float,
    usage: dict | None,
    model: str | None = None,
) -> tuple[float, str]:
    """Derive this turn's cost from the SDK's cumulative cost counter.

    The Claude Agent SDK reports ``ResultMessage.total_cost_usd`` as a
    *cumulative* total. A CLI process that starts a new conversation
    counts from zero. A process that resumes a conversation, or forks
    from it, counts from the total that the conversation's last process
    saved when it ended normally. The caller persists the last seen
    cumulative value (``_sdk_cumulative_cost`` in session metadata),
    adjusts it to the start of the new counter when it creates a client
    (``AgentEngine._set_cost_baseline``), and passes it as
    ``prev_cumulative``; the normal per-turn cost is the delta between
    the two.

    Two counter failure modes are handled explicitly (this logic has
    produced three accounting incidents: v024 fixed over-counting when
    the cumulative was treated as per-turn; the handling below fixed
    under-counting; a baseline of zero for every new client over-counted
    once a process that resumed a conversation counted from its saved
    total):

    * **Counter below the baseline** — the new process did not count
      from the value the caller expected (the saved total could not be
      read, or the runtime did not use it). A naive ``max(delta, 0)``
      clamp records $0 for the first turn on the new client — typically
      the most expensive turn, since it replays the resumed context.
      Attribute the new cumulative to this turn instead.

    * **Zero with traffic** — the counter reports no spend while the
      turn moved real tokens (stuck counter, provider that doesn't
      price usage). Fall back to the token-based estimate so the row
      never records a silent zero.

    Returns ``(turn_cost, source)`` where ``source`` is one of:

    - ``"sdk_delta"`` — normal cumulative delta (also covers genuinely
      free/tiny turns, which legitimately stay at ~0);
    - ``"sdk_reset"`` — counter below the baseline, new cumulative used;
    - ``"estimate"`` — SDK reported no cost at all;
    - ``"estimate_backstop"`` — SDK cost was zero-ish despite real
      token traffic, token-based estimate used.
    """
    usage = usage or {}
    if sdk_cost is None:
        return estimate_turn_cost(usage, model=model), "estimate"

    if sdk_cost >= prev_cumulative:
        turn_cost, source = sdk_cost - prev_cumulative, "sdk_delta"
    else:
        turn_cost, source = sdk_cost, "sdk_reset"

    # Backstop: zero-ish cost with real token traffic → the counter lied
    # some other way; trust the token-based estimate instead.
    if turn_cost <= 0:
        est = estimate_turn_cost(usage, model=model)
        if est > 0.0005:
            return est, "estimate_backstop"
    return turn_cost, source


def estimate_cost_from_totals(totals: dict, model: str | None = None) -> float:
    """Estimate USD cost from aggregated totals.

    Honors the 5m/1h split when the totals dict carries
    ``total_cache_creation_5m`` / ``total_cache_creation_1h`` (post-v027
    aggregates). When absent, falls back to the legacy aggregate at the
    5-minute rate.
    """
    split_5m = totals.get("total_cache_creation_5m") or 0
    split_1h = totals.get("total_cache_creation_1h") or 0
    # Reconstruct a usage-shaped dict so estimate_turn_cost sees the
    # ephemeral breakdown.
    cache_creation_field: dict | None = None
    if split_5m or split_1h:
        cache_creation_field = {
            "ephemeral_5m_input_tokens": split_5m,
            "ephemeral_1h_input_tokens": split_1h,
        }
    usage: dict = {
        "input_tokens": totals.get("total_input", 0),
        "output_tokens": totals.get("total_output", 0),
        "cache_read_input_tokens": totals.get("total_cache_read", 0),
        "cache_creation_input_tokens": totals.get("total_cache_creation", 0),
    }
    if cache_creation_field is not None:
        usage["cache_creation"] = cache_creation_field
    return estimate_turn_cost(usage, model=model)

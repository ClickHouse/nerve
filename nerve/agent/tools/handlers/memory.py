"""Memory tool handlers — memory_recall, conversation_history,
memory_records_by_date, memorize, memory_update, memory_delete,
category_update.

All handlers read collaborators (``memory_bridge``, ``config``) from
:class:`ToolContext`; nothing is stored at module level.
"""

from __future__ import annotations

import asyncio
import logging
import re
import sqlite3
import time
from pathlib import Path

from nerve import paths
from nerve.agent.tools.handlers.skills import skill_summaries
from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.agent.tools.schemas import (
    CATEGORY_UPDATE_SCHEMA,
    CONVERSATION_HISTORY_SCHEMA,
    MEMORIZE_SCHEMA,
    MEMORY_DELETE_SCHEMA,
    MEMORY_EXPAND_CATEGORY_SCHEMA,
    MEMORY_RECALL_SCHEMA,
    MEMORY_RECORDS_BY_DATE_SCHEMA,
    MEMORY_UPDATE_SCHEMA,
    SESSION_CONTEXT_SCHEMA,
)
from nerve.memory.backend import MemoryBackendUnavailable, MemoryRecallFailed

# Transcript and file chunks (memory.extraction: none) are not facts: the date
# and maintenance listings leave them out. Kept in step with memu_bridge's
# CHUNK_MEMORY_TYPES without importing it (that pulls in memU's numpy stack).
_CHUNK_TYPES_SQL = "'conversation', 'document'"
_SESSION_FILE_RE = re.compile(r"session-(?P<sid>.+)-(?P<ts>\d{9,})\.json$")


def _session_of_url(url: str | None) -> str:
    match = _SESSION_FILE_RE.search(url or "")
    return match["sid"] if match else ""

logger = logging.getLogger(__name__)


def _resolve_memu_db_path(ctx: ToolContext) -> str:
    """Resolve the memU SQLite DB path from ctx.config (falls back to global config)."""
    if ctx.config is not None:
        return ctx.config.memory.sqlite_dsn.replace("sqlite:///", "")
    from nerve.config import get_config
    return get_config().memory.sqlite_dsn.replace("sqlite:///", "")


# Hard backstop on recall tool-output size. The breadcrumb fix keeps recall
# small, but this guarantees the result can never exceed the harness's
# inline-output limit (which would silently persist it to a file).
_MAX_RECALL_BYTES = 10_000

# Sub-budget for xmemory's read result. Structured read modes (raw-tables /
# xresponse) and multi-sub-query answers routinely exceed the old 4KB budget,
# so give xmemory its own 16KB. Combined with the memU budget above the worst
# case stays ~26KB — comfortably under the harness's ~55KB inline-output limit.
_MAX_XMEM_ANSWER_BYTES = 16_000


def _clip_to_budget(text: str, max_bytes: int = _MAX_RECALL_BYTES) -> str:
    """Truncate text to a UTF-8 byte budget, appending a notice if clipped."""
    data = text.encode("utf-8")
    if len(data) <= max_bytes:
        return text
    clipped = data[:max_bytes].decode("utf-8", "ignore").rstrip()
    return f"{clipped}\n… (truncated to fit recall size budget)"


async def memory_recall_handler(ctx: ToolContext, args: dict) -> ToolResult:
    query = args["query"]
    limit = int(args.get("limit", 10))
    category_limit = int(args.get("category_limit", 5))

    if not ctx.memory_bridge:
        return ToolResult.text("Memory service not configured.")

    # Fire the optional xmemory read concurrently with the memU recall so the
    # dual lookup costs one round-trip, not two. Inert (no task) when xmemory
    # is disabled; ``recall_answer`` swallows its own errors and returns None.
    xmem_task: asyncio.Task | None = None
    if ctx.xmemory_bridge is not None and ctx.xmemory_bridge.available:
        xmem_task = asyncio.ensure_future(ctx.xmemory_bridge.recall_answer(query))

    memu_block: str | None = None  # None => memU returned no hits
    try:
        results = await ctx.memory_bridge.recall(
            query, limit=limit, category_limit=category_limit,
        )
        items = [m for m in results if m.get("type") != "category"]
        cats = [m for m in results if m.get("type") == "category"]

        if items or cats:
            sections: list[str] = []
            if items:
                sections.append(
                    "\n".join(
                        f"- [{m['type']}] (id:{m['id']}) {m['summary']}" for m in items
                    )
                )
            if cats:
                cat_lines = [
                    f"- [{m.get('name') or 'topic'}] (id:{m['id']}) {m['summary']}"
                    for m in cats
                ]
                sections.append(
                    "Related topics — drill in with memory_expand_category "
                    "(pass the cat:<id>):\n" + "\n".join(cat_lines)
                )
            body = _clip_to_budget("\n\n".join(sections))
            header = f"Recalled {len(items)} memories"
            if cats:
                header += f" + {len(cats)} related topics"
            memu_block = f"{header}:\n\n{body}"
    except MemoryRecallFailed as e:
        logger.error("Memory recall failed: %s", e)
        memu_block = (
            f"⚠️ MEMORY RECALL FAILED ({e}) — recall is BROKEN, NOT empty, and retrying will not "
            "fix it. Do NOT conclude 'no relevant memories'. Reconstruct context from other "
            "sources (git history, your own notes) and tell the operator recall is failing."
        )
    except MemoryBackendUnavailable as e:
        logger.warning("Memory recall: backend unavailable: %s", e)
        memu_block = (
            "⚠️ MEMORY BACKEND DOWN (transient proxy/auth error) — recall is UNAVAILABLE right now, "
            "NOT empty. Do NOT conclude 'no relevant memories'. Reconstruct context from other "
            "sources (git history, your own notes) and alert the operator that memory is down."
        )
    except Exception as e:
        logger.error("Memory recall failed: %s", e)
        memu_block = f"Memory recall error: {e}"

    # Collect xmemory's read output (None when disabled/empty/error).
    xmem_answer: str | None = None
    if xmem_task is not None:
        try:
            xmem_answer = await xmem_task
        except Exception as e:  # pragma: no cover - recall_answer is guarded
            logger.warning("xmemory recall task failed: %s", e)

    # xmemory contributed nothing → preserve the exact original output shape.
    if not xmem_answer:
        if memu_block is None:
            return ToolResult.text("No relevant memories found.")
        return ToolResult.text(memu_block)

    # Both stores in play → label each source so the two are distinguishable.
    # The label stays mode-agnostic: under raw-tables/xresponse the payload is
    # structured rows, not a synthesized answer.
    memu_part = memu_block if memu_block is not None else "No relevant memories found."
    xmem_part = _clip_to_budget(xmem_answer, _MAX_XMEM_ANSWER_BYTES)
    return ToolResult.text(
        f"[memU] {memu_part}\n\n---\n\n[xmemory]\n\n{xmem_part}"
    )


async def memory_expand_category_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Expand a category breadcrumb (from recall) into its memory items."""
    category_id = (args.get("category_id") or "").strip()
    if not category_id:
        return ToolResult.text("category_id is required.", is_error=True)
    query = (args.get("query") or "").strip()
    limit = int(args.get("limit", 20))

    if not ctx.memory_bridge or not ctx.memory_bridge.available:
        return ToolResult.text("Memory service not available.")

    try:
        result = await ctx.memory_bridge.expand_category(
            category_id, query=query, limit=limit,
        )
        if result.get("name") is None:
            return ToolResult.text(
                f"No category found with id '{category_id}'. "
                "Use the cat:<id> value from a recall breadcrumb."
            )
        name = result["name"]
        total = result.get("total", 0)
        rows = result.get("items", [])
        if not rows:
            note = f" matching '{query}'" if query else ""
            return ToolResult.text(f"Category '{name}' has no items{note}.")

        lines = [f"- [{r['type']}] (id:{r['id']}) {r['summary']}" for r in rows]
        scope = f"matching '{query}'" if query else "most recent"
        header = f"Category '{name}' — showing {len(rows)} of {total} items ({scope}):"
        body = _clip_to_budget(header + "\n\n" + "\n".join(lines))
        return ToolResult.text(body)
    except Exception as e:
        logger.error("memory_expand_category failed: %s", e)
        return ToolResult.text(f"Error: {e}")


async def session_context_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Return the dynamic startup context as a single combined message.

    Nerve-owned sessions get this context for free — the system prompt
    builder injects recalled memories, active skills, and session
    metadata. External MCP clients (Codex, Claude Code) need to fetch
    it explicitly because they have no system-prompt hook. AGENTS.md
    instructs them to call this tool as their first action.

    The recall query is biased by ``topic`` so the priors returned are
    actually relevant to the task the agent is about to attempt.
    """
    from datetime import datetime
    from zoneinfo import ZoneInfo

    topic = (args.get("topic") or "").strip()
    if not topic:
        return ToolResult.text(
            "session_context() requires a non-empty `topic` argument. "
            "Pass a short description of what you're about to work on.",
            is_error=True,
        )

    include_skills = bool(args.get("include_skills", True))
    memory_limit = int(args.get("memory_limit", 15))

    parts: list[str] = []

    # Session metadata (id, source, current time, workspace)
    session_record: dict | None = None
    if ctx.db is not None and ctx.session_id:
        try:
            session_record = await ctx.db.get_session(ctx.session_id)
        except Exception as e:  # pragma: no cover - defensive
            logger.debug("session_context: get_session failed: %s", e)

    tz_name = "UTC"
    if ctx.config is not None:
        tz_name = ctx.config.timezone or "UTC"
    try:
        now = datetime.now(ZoneInfo(tz_name)).strftime("%Y-%m-%d %H:%M %Z")
    except Exception:
        now = datetime.now().strftime("%Y-%m-%d %H:%M")

    source = (session_record or {}).get("source", "external") if session_record else "external"
    workspace = str(ctx.workspace) if ctx.workspace else "(unknown)"

    parts.append(
        "# Session Context\n\n"
        f"- **Session ID:** {ctx.session_id or '(none)'}\n"
        f"- **Source:** {source}\n"
        f"- **Current time:** {now}\n"
        f"- **Workspace:** {workspace}\n"
        f"- **Topic:** {topic}"
    )

    # Recalled memories (biased by topic)
    if ctx.memory_bridge and ctx.memory_bridge.available:
        try:
            results = await ctx.memory_bridge.recall(
                f"context for {source} session: {topic}",
                limit=memory_limit,
            )
            if results:
                lines = [
                    f"- [{m['type']}] (id:{m['id']}) {m['summary']}"
                    for m in results
                ]
                parts.append(
                    f"# Recalled Memories ({len(results)} biased by topic)\n\n"
                    + "\n".join(lines)
                )
            else:
                parts.append("# Recalled Memories\n\n(none — fresh topic or empty memU)")
        except Exception as e:
            logger.warning("session_context recall failed: %s", e)
            parts.append(f"# Recalled Memories\n\n_recall error: {e}_")
    else:
        parts.append("# Recalled Memories\n\n_memory bridge not available_")

    # Active skills summary: the session's skills when it has a skill set
    if include_skills and ctx.skill_manager is not None:
        try:
            summaries = await skill_summaries(ctx)
            if summaries:
                lines = [
                    f"- **{s['name']}** (`{s['id']}`): {s['description']}"
                    for s in summaries
                ]
                parts.append(
                    f"# Active Skills ({len(summaries)})\n\n" + "\n".join(lines)
                )
            else:
                parts.append("# Active Skills\n\n(none enabled)")
        except Exception as e:
            logger.warning("session_context skill list failed: %s", e)

    return ToolResult.text("\n\n---\n\n".join(parts))


def _fetch_history_rows(
    db_path: str, date: str, end_date: str, limit: int,
) -> list[dict]:
    """Query items by happened_at range.  Sync — call via asyncio.to_thread.

    ``date()`` on the column defeats any index, so this is a full scan of
    memu_memory_items; with 20K+ rows it takes long enough to matter on
    the event loop.
    """
    db = sqlite3.connect(db_path, timeout=10)
    db.row_factory = sqlite3.Row
    try:
        # Facts dated in the range; transcript and file chunks are not facts.
        rows = [dict(r) for r in db.execute(
            "SELECT id, memory_type, summary, happened_at FROM memu_memory_items "
            "WHERE happened_at IS NOT NULL "
            "AND date(happened_at) >= date(?) AND date(happened_at) <= date(?) "
            f"AND memory_type NOT IN ({_CHUNK_TYPES_SQL}) "
            "ORDER BY happened_at DESC "
            "LIMIT ?",
            (date, end_date, limit),
        ).fetchall()]
        # One line per session with transcript chunks in the range: when it
        # started that day and what was asked first (the resource caption).
        # SQLite returns the other columns from the row holding MIN().
        sessions = db.execute(
            "SELECT r.url AS url, r.caption AS caption, MIN(i.happened_at) AS happened_at "
            "FROM memu_memory_items i JOIN memu_resources r ON r.id = i.resource_id "
            "WHERE i.memory_type = 'conversation' AND i.happened_at IS NOT NULL "
            "AND date(i.happened_at) >= date(?) AND date(i.happened_at) <= date(?) "
            "GROUP BY r.id",
            (date, end_date),
        ).fetchall()
        firsts: dict[tuple[str, str], dict] = {}
        for s in sessions:
            sid = _session_of_url(s["url"]) or "?"
            key = (sid, str(s["happened_at"])[:10])
            if key not in firsts or str(s["happened_at"]) < str(firsts[key]["happened_at"]):
                firsts[key] = dict(s)
        for (sid, _day), s in firsts.items():
            caption = (s["caption"] or "").strip()
            rows.append({
                "id": f"session:{sid}",
                "memory_type": "conversation",
                "summary": f"{str(s['happened_at'])[:16]} session {sid}" + (f": {caption}" if caption else ""),
                "happened_at": s["happened_at"],
            })
        rows.sort(key=lambda r: str(r["happened_at"]), reverse=True)
        return rows[:limit]
    except sqlite3.OperationalError as e:
        if "memu_resources" not in str(e):
            raise
        return rows[:limit]
    finally:
        db.close()


def _fetch_records_rows(
    db_path: str, date: str, end_date: str, limit: int, include_updated: bool,
) -> list[dict]:
    """Query items by created/updated range.  Sync — call via asyncio.to_thread."""
    db = sqlite3.connect(db_path, timeout=10)
    db.row_factory = sqlite3.Row
    try:
        if include_updated:
            query = (
                "SELECT id, memory_type, summary, created_at, updated_at FROM memu_memory_items "
                "WHERE ((date(created_at) >= date(?) AND date(created_at) <= date(?)) "
                "   OR (date(updated_at) >= date(?) AND date(updated_at) <= date(?) AND date(updated_at) != date(created_at))) "
                f"  AND memory_type NOT IN ({_CHUNK_TYPES_SQL}) "
                "ORDER BY created_at DESC "
                "LIMIT ?"
            )
            rows = db.execute(query, (date, end_date, date, end_date, limit)).fetchall()
        else:
            query = (
                "SELECT id, memory_type, summary, created_at, updated_at FROM memu_memory_items "
                "WHERE date(created_at) >= date(?) AND date(created_at) <= date(?) "
                f"AND memory_type NOT IN ({_CHUNK_TYPES_SQL}) "
                "ORDER BY created_at DESC "
                "LIMIT ?"
            )
            rows = db.execute(query, (date, end_date, limit)).fetchall()
        return [dict(r) for r in rows]
    finally:
        db.close()


async def conversation_history_handler(ctx: ToolContext, args: dict) -> ToolResult:
    date = args["date"]
    end_date = args.get("end_date", "") or date
    limit = int(args.get("limit", 30))

    if not ctx.memory_bridge or not ctx.memory_bridge.available:
        return ToolResult.text("Memory service not available.")

    try:
        db_path = _resolve_memu_db_path(ctx)
        rows = await asyncio.to_thread(
            _fetch_history_rows, db_path, date, end_date, limit,
        )

        if not rows:
            label = f"{date}" + (f" to {end_date}" if end_date != date else "")
            return ToolResult.text(f"No memories found for {label}.")

        lines = [f"- [{row['memory_type']}] (id:{row['id']}) {row['summary']}" for row in rows]
        header_range = f"{date}" + (f" to {end_date}" if end_date != date else "")
        return ToolResult.text(
            f"Memories from {header_range} ({len(rows)} items):\n\n" + "\n".join(lines)
        )
    except Exception as e:
        logger.error("Conversation history failed: %s", e)
        return ToolResult.text(f"Error: {e}")


async def memory_records_by_date_handler(ctx: ToolContext, args: dict) -> ToolResult:
    date = args["date"]
    end_date = args.get("end_date", "") or date
    limit = int(args.get("limit", 100))
    include_updated = args.get("updated", False)

    if not ctx.memory_bridge or not ctx.memory_bridge.available:
        return ToolResult.text("Memory service not available.")

    try:
        db_path = _resolve_memu_db_path(ctx)
        rows = await asyncio.to_thread(
            _fetch_records_rows, db_path, date, end_date, limit,
            bool(include_updated),
        )

        if not rows:
            label = f"{date}" + (f" to {end_date}" if end_date != date else "")
            return ToolResult.text(f"No records created on {label}.")

        lines = []
        for row in rows:
            updated_marker = ""
            if row["updated_at"] and row["created_at"] and row["updated_at"] != row["created_at"]:
                updated_marker = " (updated)" if include_updated else ""
            lines.append(f"- [{row['memory_type']}] (id:{row['id']}) {row['summary']}{updated_marker}")

        label = f"{date}" + (f" to {end_date}" if end_date != date else "")
        header = f"Records from {label} ({len(rows)} items):"
        return ToolResult.text(f"{header}\n\n" + "\n".join(lines))
    except Exception as e:
        logger.error("Memory records by date failed: %s", e)
        return ToolResult.text(f"Error: {e}")


async def memorize_handler(ctx: ToolContext, args: dict) -> ToolResult:
    content = args["content"]
    memory_type = args.get("memory_type", "knowledge")

    if not ctx.memory_bridge or not ctx.memory_bridge.available:
        return ToolResult.text("Memory service not available.")

    # Primary write: memU (file + extraction pipeline).
    memu_ok = False
    memu_err: str | None = None
    memu_down = False  # transient backend outage (distinct from a genuine failure)
    try:
        mem_dir = paths.nerve_path("memu-manual")
        mem_path = mem_dir / f"memorize-{int(time.time())}.txt"

        def _write_memorize_file() -> None:
            mem_dir.mkdir(parents=True, exist_ok=True)
            mem_path.write_text(f"{memory_type}: {content}", encoding="utf-8")

        await asyncio.to_thread(_write_memorize_file)

        if getattr(ctx.memory_bridge, "verbatim_facts", False) is True:
            # memory.extraction: none — stored as written, no model.
            date = (args.get("date") or "").strip() or None
            if date:
                try:
                    time.strptime(date, "%Y-%m-%d")
                except ValueError:
                    return ToolResult.text(f"Error: date must be YYYY-MM-DD, got {date!r}")
            memu_ok = await ctx.memory_bridge.memorize_fact(
                content, memory_type, date=date, source_path=str(mem_path),
            )
        else:
            memu_ok = await ctx.memory_bridge.memorize_file(str(mem_path), modality="document")
    except MemoryBackendUnavailable as e:
        logger.warning("Memorize (memU): backend unavailable: %s", e)
        memu_err = str(e)
        memu_down = True
    except Exception as e:
        logger.error("Memorize (memU) failed: %s", e)
        memu_err = str(e)

    # Optional dual-write to xmemory (async, fire-and-forget). Independent of
    # the memU outcome and never fails the tool; inert when xmemory is
    # disabled. The memorization *sweep* does not go through this handler —
    # its transcripts reach xmemory only via the separate opt-in path
    # (``xmemory.index_conversations`` → XmemoryBridge.memorize_conversation).
    xmem_written = False
    if ctx.xmemory_bridge is not None and ctx.xmemory_bridge.available:
        xmem_written = await ctx.xmemory_bridge.memorize(f"{memory_type}: {content}")

    if memu_ok:
        suffix = " (+ xmemory)" if xmem_written else ""
        return ToolResult.text(f"Memorized: {content}{suffix}")
    if memu_down:
        return ToolResult.text(
            "⚠️ NOT saved — MEMORY BACKEND UNAVAILABLE (transient infrastructure "
            "error — NOT a judgment on the content). The fact was NOT stored; "
            f"retry shortly. ({memu_err})"
        )
    if memu_err is not None:
        return ToolResult.text(f"Error: {memu_err}")
    # memorize_file returned False without raising — pull the underlying
    # cause from bridge metrics so the agent sees an infrastructure error,
    # not an unexplained "refusal".
    cause = ""
    try:
        stats = getattr(ctx.memory_bridge, "_metrics", None)
        op_stats = stats.ops.get("memorize_file") if stats else None
        if op_stats and op_stats.last_error:
            cause = f" (last error: {op_stats.last_error})"
    except Exception:  # pragma: no cover - defensive
        pass
    return ToolResult.text(
        f"Failed to memorize{cause}. This is an infrastructure failure, "
        "not a content refusal — retry later or keep the fact elsewhere."
    )


async def memory_update_handler(ctx: ToolContext, args: dict) -> ToolResult:
    memory_id = args["memory_id"]
    content = args.get("content", "") or None
    memory_type = args.get("memory_type", "") or None
    raw_cats = args.get("categories", "") or ""
    categories = [c.strip() for c in raw_cats.split(",") if c.strip()] or None

    if not content and not memory_type and not categories:
        return ToolResult.text(
            "Nothing to update — provide content, memory_type, or categories."
        )

    if not ctx.memory_bridge or not ctx.memory_bridge.available:
        return ToolResult.text("Memory service not available.")

    try:
        success = await ctx.memory_bridge.update_item(
            memory_id=memory_id,
            content=content,
            memory_type=memory_type,
            categories=categories,
            source="agent_tool",
        )
        if success:
            return ToolResult.text(f"Memory {memory_id} updated.")
        return ToolResult.text(f"Failed to update memory {memory_id}.")
    except Exception as e:
        logger.error("memory_update failed: %s", e)
        return ToolResult.text(f"Error: {e}")


async def memory_delete_handler(ctx: ToolContext, args: dict) -> ToolResult:
    memory_id = args["memory_id"]

    if not ctx.memory_bridge or not ctx.memory_bridge.available:
        return ToolResult.text("Memory service not available.")

    try:
        success = await ctx.memory_bridge.delete_item(memory_id=memory_id, source="agent_tool")
        if success:
            return ToolResult.text(f"Memory {memory_id} deleted.")
        return ToolResult.text(f"Failed to delete memory {memory_id}.")
    except Exception as e:
        logger.error("memory_delete failed: %s", e)
        return ToolResult.text(f"Error: {e}")


async def category_update_handler(ctx: ToolContext, args: dict) -> ToolResult:
    category_id = args["category_id"]
    summary = args.get("summary", "") or None
    description = args.get("description", "") or None

    if not summary and not description:
        return ToolResult.text("Nothing to update — provide summary or description.")

    if not ctx.memory_bridge or not ctx.memory_bridge.available:
        return ToolResult.text("Memory service not available.")

    try:
        success = await ctx.memory_bridge.update_category(
            category_id=category_id,
            summary=summary,
            description=description,
            source="agent_tool",
        )
        if success:
            return ToolResult.text(f"Category {category_id} updated and re-embedded.")
        return ToolResult.text(f"Failed to update category {category_id} (not found?).")
    except Exception as e:
        logger.error("category_update failed: %s", e)
        return ToolResult.text(f"Error: {e}")


MEMORY_RECALL_SPEC = ToolSpec(
    name="memory_recall",
    description="Recall relevant memories via semantic search (memU). Returns matching memory items plus related-topic breadcrumbs (cat:<id>) you can drill into with memory_expand_category.",
    input_schema=MEMORY_RECALL_SCHEMA,
    handler=memory_recall_handler,
)

MEMORY_EXPAND_CATEGORY_SPEC = ToolSpec(
    name="memory_expand_category",
    description="Expand a category breadcrumb from memory_recall into its constituent memory items. Pass the cat:<id> shown in a recall 'related topics' line. Optionally keyword-filter with `query`. Results are most-recent-first and bounded.",
    input_schema=MEMORY_EXPAND_CATEGORY_SCHEMA,
    handler=memory_expand_category_handler,
)

SESSION_CONTEXT_SPEC = ToolSpec(
    name="session_context",
    description=(
        "Return the dynamic startup context: recalled memU priors biased "
        "by the supplied topic, a summary of currently active skills, and "
        "session metadata (id, source, current time, workspace). External "
        "MCP clients (Codex, Claude Code) should call this as their first "
        "action in a fresh thread — it gives them parity with Nerve-owned "
        "sessions, which receive the same context via system-prompt "
        "injection."
    ),
    input_schema=SESSION_CONTEXT_SCHEMA,
    handler=session_context_handler,
)

CONVERSATION_HISTORY_SPEC = ToolSpec(
    name="conversation_history",
    description=(
        "Get memory items from a specific date or date range. Use for temporal queries like "
        "'what did I do yesterday'. Only items with a date of their own (events) come back, "
        "by the date they happened, not the date they were saved."
    ),
    input_schema=CONVERSATION_HISTORY_SCHEMA,
    handler=conversation_history_handler,
)

MEMORY_RECORDS_BY_DATE_SPEC = ToolSpec(
    name="memory_records_by_date",
    description=(
        "List ALL memory records created or updated on a given date (or date range). "
        "Returns every memory type (profile, event, knowledge, behavior) — unlike conversation_history which only returns events.\n\n"
        "Use this for memory maintenance and auditing: 'what records were saved today', 'review everything created yesterday'.\n"
        "Do NOT use this for 'what happened on date X' — use conversation_history for that (it filters by event date, not creation date)."
    ),
    input_schema=MEMORY_RECORDS_BY_DATE_SCHEMA,
    handler=memory_records_by_date_handler,
)

MEMORIZE_SPEC = ToolSpec(
    name="memorize",
    description=(
        "Save an important fact, preference, or instruction to long-term semantic memory (memU).\n\n"
        "Memory types:\n"
        "- profile: Stable personal facts — identity, preferences, relationships, work, living situation. Things that persist over time.\n"
        "- event: Specific occurrences with a date — purchases, meetings, milestones, emails received, tasks completed. Things that happened.\n"
        "- knowledge: Objective factual information — technical concepts, definitions, how things work. Not personal to the user.\n"
        "- behavior: Recurring patterns and routines — how the user solves problems, daily habits, preferred workflows. Must be repeated, not one-time.\n\n"
        "Use when someone says 'remember this' or when you learn something worth keeping. "
        "A result that says 'NOT saved' means the fact was not stored: retry."
    ),
    input_schema=MEMORIZE_SCHEMA,
    handler=memorize_handler,
)

MEMORY_UPDATE_SPEC = ToolSpec(
    name="memory_update",
    description="Update an existing memory item in memU. Use when a fact is outdated, needs correction, or should be recategorized.",
    input_schema=MEMORY_UPDATE_SCHEMA,
    handler=memory_update_handler,
)

MEMORY_DELETE_SPEC = ToolSpec(
    name="memory_delete",
    description="Delete a memory item from memU. Use when a memory is wrong, duplicate, or no longer relevant.",
    input_schema=MEMORY_DELETE_SCHEMA,
    handler=memory_delete_handler,
)

CATEGORY_UPDATE_SPEC = ToolSpec(
    name="category_update",
    description="Update a memU category's summary and/or description, then re-embed it. Use after manually editing category summaries to keep embeddings in sync. Get category IDs from memory_recall results (cat:ID format).",
    input_schema=CATEGORY_UPDATE_SCHEMA,
    handler=category_update_handler,
)


MEMORY_SPECS = [
    MEMORY_RECALL_SPEC,
    MEMORY_EXPAND_CATEGORY_SPEC,
    SESSION_CONTEXT_SPEC,
    CONVERSATION_HISTORY_SPEC,
    MEMORY_RECORDS_BY_DATE_SPEC,
    MEMORIZE_SPEC,
    MEMORY_UPDATE_SPEC,
    MEMORY_DELETE_SPEC,
    CATEGORY_UPDATE_SPEC,
]

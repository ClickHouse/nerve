"""Session and chat routes."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from nerve.agent.backends.base import BackendError
from nerve.agent.backends.codex import daybreak
from nerve.agent.context_window import (
    METADATA_KEY as CONTEXT_WINDOW_METADATA_KEY,
    parse_context_window,
    session_context_window,
    takes_context_window,
)
from nerve.agent.effort import PERSISTENT, normalize_effort, session_effort
from nerve.agent.interactive import get_awaiting_ids
from nerve.agent.session_options import (
    SessionOptionsError,
    check_persistent,
    resolve_session_options,
)
from nerve.channels.session_events import SESSION_DELETED
from nerve.config import get_config
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.gateway.routes.files import session_upload_dir
from nerve.transcription import transcript_cache_path
from nerve.identity import Actor, attribution_for
from nerve.observability import langfuse as lf_observability
from nerve.platform.activity import LEASE_MEMORIZE, keep_awake
from nerve.session_origin import (
    DETAIL_RUN_LATER,
    TRIGGER_API,
    TRIGGER_CHAT,
    TRIGGER_CRON,
    Origin,
    origin_fields,
)

logger = logging.getLogger(__name__)

router = APIRouter()


async def _cleanup_uploaded_files(db: object, session_id: str) -> None:
    """Delete uploaded files from DB and disk for a deleted session."""
    try:
        disk_paths = await db.delete_uploaded_files(session_id)  # type: ignore[attr-defined]
        for p in disk_paths:
            try:
                Path(p).unlink(missing_ok=True)
                # A voice message's transcript, kept beside it.
                transcript_cache_path(Path(p)).unlink(missing_ok=True)
            except Exception:
                pass
        # Try to remove session upload dir if empty
        session_dir = session_upload_dir(session_id)
        if session_dir is not None and session_dir.exists():
            try:
                session_dir.rmdir()
            except OSError:
                pass  # Not empty — that's fine
    except Exception as e:
        logger.warning("Failed to cleanup uploaded files for session %s: %s", session_id, e)


# --- Request/Response models ---

class MessageRequest(BaseModel):
    message: str
    session_id: str | None = None
    # The sender's id for this message: a retry with the same id within 10
    # minutes runs nothing (returns an empty response). Capped like the
    # WebSocket path's: it is kept for dedupe and echoed to every socket.
    client_msg_id: str | None = Field(None, max_length=128)


class MessageResponse(BaseModel):
    response: str
    session_id: str


class ReviewLoopLegRequest(BaseModel):
    engine: str | None = None   # "claude-workflow" | "codex-ultracode" | "antigravity-agent"
    model: str | None = None
    effort: str | None = None


class ReviewLoopRequest(BaseModel):
    """Per-session review-loop config (see docs/review-loops.md)."""

    goal: str
    verifier: str
    budget_usd: float | None = None
    max_iterations: int | None = None
    criteria_adoption: str | None = None  # no | ask | auto
    implementer: ReviewLoopLegRequest | None = None
    verifier_leg: ReviewLoopLegRequest | None = None


class SessionCreateRequest(BaseModel):
    title: str | None = None
    source: str = "web"
    # Agent backend for this session ("claude" | "codex" | "antigravity"). Persisted
    # immediately; metadata keeps the override only for old readers.
    backend: str | None = None
    # Model for this session's turns (the composer's picker choice).
    # Empty/None → the backend's default. Persisted at creation so the
    # header's model badge is right from the first render — per-message
    # overrides on the WS path can still change it later.
    model: str | None = None
    # Reasoning effort for this session ("low" | "medium" | "high" | "xhigh" |
    # "max"); empty/None = Default (agent.effort, or agent.cron_effort for
    # cron/hook turns). Kept in metadata["effort"]; sub-agents the runtime
    # starts inherit it unless a call asks for its own level.
    effort: str | None = None
    cwd: str | None = None
    # The Daybreak switch of a new Codex chat (the composer's toggle). Off
    # when omitted; refused for another backend, and for a model without a
    # Daybreak program for the signed-in Codex account.
    codex_daybreak: bool | None = None
    # The context window of a new Claude session (the composer's choice), as
    # in PATCH: a number of tokens or a size such as "600k"; empty/None =
    # Default. Kept in metadata["context_window"], so the session's first
    # turn already runs with it. Refused for a backend without the setting.
    context_window: Any = None
    # Optional review loop attached at creation: this session becomes the
    # loop's observer (milestones land here; cwd is the shared workspace).
    review_loop: ReviewLoopRequest | None = None


class TelegramTopicOpenRequest(BaseModel):
    # The topic's name; the session's title when empty
    title: str | None = Field(None, max_length=128)
    # The chat to open it in; the notification chat, else the first
    # allowed user's DM, when empty
    chat_id: int | None = None


class TelegramTopicCloseRequest(BaseModel):
    # A last message posted in the topic before it closes
    note: str | None = Field(None, max_length=32768)


class ForkRequest(BaseModel):
    source_session_id: str
    at_message_id: str | None = None
    title: str | None = None


class RunLaterRequest(BaseModel):
    """Defer a composed prompt into an already-created session.

    The session is materialized by the caller first (the same
    ``ensureRealSession`` path a normal first send uses), so this only
    persists the pending message + acknowledgment and, for timed options,
    schedules the one-shot wakeup.
    """

    session_id: str
    message: str = ""
    # One of the four composer options: "30m" | "1h" | "24h" | "none".
    delay: str = "none"
    # Attachments already uploaded against the session (mirrors the shape
    # the composer sends on a normal message).
    file_ids: list[str] | None = None
    image_blocks: list[dict] | None = None


# --- Session endpoints ---

def _loop_summary(lp: dict) -> dict:
    return {
        "id": lp["id"],
        "status": lp["status"],
        "iteration": lp.get("iteration"),
        "max_iterations": lp.get("max_iterations"),
        "failure_reason": lp.get("failure_reason"),
        "budget_usd": lp.get("budget_usd"),
        "spent_usd": lp.get("spent_usd"),
        "updated_at": lp.get("updated_at"),
    }


async def _newest_review_loops(deps) -> dict[str, dict]:
    """``session_id -> newest loop`` of each observer session. The sidebar
    icon, status dot, and header chip rehydrate from this (the
    review_loop_update WS event only covers the live tab)."""
    try:
        from nerve.workflows import get_review_loop_service

        if get_review_loop_service() is None:
            return {}
        recent = await deps.db.list_review_loops(limit=100)
        # An open loop older than the recent ones can still wait for the
        # user, so it counts too (oldest first, so reversed below).
        open_loops = await deps.db.get_open_review_loops()
    except Exception:  # noqa: BLE001 — enrichment must never break listing
        return {}
    newest: dict[str, dict] = {}
    for lp in [*recent, *reversed(open_loops)]:  # newest first
        sid = lp.get("session_id")
        if sid and sid not in newest:
            newest[sid] = lp
    return newest


def _plan_attention_since() -> str | None:
    """Oldest proposal time of a plan that still counts as attention.

    ``None`` when ``sessions.plan_attention_days`` is 0: every pending plan
    counts. A plan waits on the Plans page for as long as it is pending,
    but a session only stays in "Needs you" for this window, so plans that
    nobody will review (an old cron proposal, a plan that the user approved
    in a chat) do not hold sessions there for good.
    """
    days = get_config().sessions.plan_attention_days
    if days <= 0:
        return None
    return (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()


async def _attention_map(deps, loops: dict[str, dict]) -> dict[str, dict]:
    """``session_id -> attention`` for each session that waits for the user.

    ``questions`` and ``approvals`` count pending ``ask_user`` and
    ``propose_action`` notifications, ``plans`` counts the pending plans
    that the session proposed in the last ``sessions.plan_attention_days``
    days (all of them when the setting is 0), ``awaiting_input`` is a
    question inside a running turn, and ``review`` is a newest review loop
    that waits for a decision. A failed count leaves its fields at zero:
    enrichment must never fail the listing.
    """
    try:
        asks = await deps.db.count_pending_by_session()
        plans = await deps.db.count_pending_plans_by_session(_plan_attention_since())
    except Exception:  # noqa: BLE001 - enrichment must never break listing
        logger.warning("attention counts failed", exc_info=True)
        asks, plans = {}, {}
    awaiting = get_awaiting_ids()
    review = {sid for sid, lp in loops.items() if lp.get("status") == "awaiting_user"}
    return {
        sid: {
            "questions": asks.get(sid, {}).get("question", 0),
            "approvals": asks.get(sid, {}).get("approval", 0),
            "plans": plans.get(sid, 0),
            "awaiting_input": sid in awaiting,
            "review": sid in review,
        }
        for sid in asks.keys() | plans.keys() | awaiting | review
    }


# The ``attention`` of a session that waits for nothing.
_NO_ATTENTION = {
    "questions": 0, "approvals": 0, "plans": 0, "awaiting_input": False, "review": False,
}


async def _attach_origins(deps, sessions: list[dict]) -> None:
    """Stamp each row with ``trigger``, ``origin_label`` and ``origin_detail``.

    A row from before the trigger column gets a derived origin, which also
    reads the row's channel mapping.
    """
    legacy = [s["id"] for s in sessions if not s.get("trigger")]
    try:
        channel_keys = await deps.db.channel_keys_for_sessions(legacy)
    except Exception:  # noqa: BLE001 - enrichment must never break listing
        channel_keys = {}
    for s in sessions:
        s.update(origin_fields(s, channel_keys.get(s["id"])))


def _is_codex(session: dict) -> bool:
    """Whether a session row is a Codex chat. The backend is on the row, and
    stays what it is for the life of the session."""
    return session.get("backend") == "codex"


def _stamp_daybreak(session: dict) -> dict:
    """Add ``codex_daybreak``, the chat's Daybreak switch, to the payload of
    a Codex session. The payload of another backend's session stays as it
    is: such a session has no switch."""
    if _is_codex(session):
        session["codex_daybreak"] = daybreak.enabled(session)
    return session


def _langfuse_trace(session: dict) -> bool:
    """Whether a session row has its Langfuse tracing switch on."""
    metadata = session.get("metadata")
    if isinstance(metadata, str):
        if lf_observability.TRACE_METADATA_KEY not in metadata:
            return False  # the usual case, without a parse
        try:
            metadata = json.loads(metadata)
        except ValueError:
            return False
    return isinstance(metadata, dict) and metadata.get(lf_observability.TRACE_METADATA_KEY) is True


def _stamp_langfuse(session: dict) -> dict:
    """Add ``langfuse_trace``, the session's Langfuse tracing switch, to the
    payload of a session that is not a Codex chat. Langfuse traces the Claude
    backend only, so a Codex chat has no switch."""
    if not _is_codex(session):
        session["langfuse_trace"] = _langfuse_trace(session)
    return session


async def _daybreak_programs(deps) -> dict[str, str] | None:
    """Model id → Daybreak program of the signed-in Codex account, from the
    Codex backend's (cached) preflight of the live catalog. ``None`` when the
    catalog cannot be read now."""
    backend = deps.engine._backends.get("codex")
    preflight = await backend.preflight() if backend is not None else {}
    if not preflight.get("available"):
        return None
    return dict(preflight.get("daybreak_programs") or {})


async def _validate_daybreak(deps, codex: bool, model: str, enabled: bool) -> None:
    """Refuse a Daybreak switch that cannot work: any value for a session of
    another backend (400), and on for a model that has no program for the
    signed-in Codex account (400), or while nothing can tell (503)."""
    if not codex:
        raise HTTPException(
            status_code=400,
            detail="Daybreak is only available for Codex sessions",
        )
    if not enabled:
        return
    programs = await _daybreak_programs(deps)
    if programs is None:
        raise HTTPException(
            status_code=503,
            detail="Daybreak cannot be turned on: Codex is unavailable",
        )
    if model not in programs:
        raise HTTPException(
            status_code=400,
            detail=f"Daybreak cannot be turned on: {daybreak.no_program(model)}",
        )


async def _daybreak_change(
    deps, session: dict, req: dict, new_model: str | None,
) -> tuple[bool | None, str | None]:
    """What an update does to a chat's Daybreak switch: ``(value, notice)``.

    ``value`` is the switch after the update, or ``None`` when it stays as it
    is. A request for the switch is validated against the model that the
    session has after the update. A model change alone keeps the switch,
    unless the catalog shows no program for the new model: then the switch
    goes off, and ``notice`` says so.
    """
    if "codex_daybreak" in req:
        wanted = req["codex_daybreak"]
        if not isinstance(wanted, bool):
            raise HTTPException(
                status_code=400, detail="codex_daybreak must be true or false",
            )
        codex = _is_codex(session)
        model = new_model or session.get("model")
        if not model and codex and "codex" in deps.engine._backends:
            # No model on the row yet: the engine takes the backend's default.
            model = deps.engine._backends["codex"].default_model(
                session.get("source") or "web",
            )
        await _validate_daybreak(deps, codex, model or "", wanted)
        return (wanted if wanted != daybreak.enabled(session) else None), None
    if new_model and _is_codex(session) and daybreak.enabled(session):
        programs = await _daybreak_programs(deps)
        if programs is not None and new_model not in programs:
            return False, f"Daybreak was turned off: {daybreak.no_program(new_model)}."
    return None, None


async def _validate_persistent(deps, session: dict, new_model: str | None) -> None:
    """Refuse Persistent mode for a session that cannot run it (see
    :func:`nerve.agent.session_options.check_persistent`), with the model
    that the session has after the update."""
    backend = session.get("backend") or deps.engine.config.agent.backend
    source = session.get("source") or "web"
    model = new_model or session.get("model")
    if not model and backend in deps.engine._backends:
        # No model on the row yet: the engine takes the backend's default.
        model = deps.engine._backends[backend].default_model(source)
    try:
        await check_persistent(
            deps.engine, backend=backend, model=model or "", source=source,
        )
    except SessionOptionsError as e:
        raise HTTPException(status_code=e.status, detail=str(e)) from e


def _page_size() -> int | None:
    """Sidebar page size from config; ``None`` when configured unlimited."""
    size = get_config().sessions.sidebar_page_size
    return size if size and size > 0 else None


async def _pending_wakeup_map(deps) -> dict[str, dict]:
    """``session_id -> wakeup row`` for every pending wakeup, in one query.

    ``ScheduleWakeup`` keeps at most one pending row per session, so a plain
    map is enough. Enrichment: a failure dims the indicator, it must never
    fail the listing.
    """
    try:
        rows = await deps.db.list_pending_wakeups()
    except Exception:  # noqa: BLE001 — enrichment must never break listing
        return {}
    return {r["session_id"]: r for r in rows if r.get("session_id")}


def _with_picks(session: dict) -> dict:
    """Expose the session's own picks as top-level fields, so clients never
    parse the metadata JSON: ``effort`` (``None`` = Default) and
    ``context_window``, in tokens (``None`` = the default)."""
    session["effort"] = session_effort(session)
    session["context_window"] = session_context_window(session)
    return session


async def _decorate(deps, sessions: list[dict], *, add_needs_you: bool = False) -> list[dict]:
    """Attach the live per-row bits every sidebar list needs.

    With ``add_needs_you``, first append to ``sessions`` each non-archived
    session of any source that waits for the user and is not in the list,
    so that the sidebar's "Needs you" group is complete.
    """
    loops = await _newest_review_loops(deps)
    attention = await _attention_map(deps, loops)
    if add_needs_you:
        listed = {s["id"] for s in sessions}
        sessions += await deps.db.list_unarchived_sessions(
            [sid for sid in attention if sid not in listed],
        )
    running_ids = deps.engine.sessions.get_running_ids()
    # Pending work: no turn is in flight, yet the session isn't idle either —
    # a wakeup is scheduled, or a background task is still running inside its
    # CLI. The sidebar keeps those parked sessions in the "Running" group
    # (with their own dot colour) instead of dropping them to idle.
    wakeups = await _pending_wakeup_map(deps)
    for s in sessions:
        s["attention"] = dict(attention.get(s["id"], _NO_ATTENTION))
        _with_picks(s)
        s["is_running"] = s["id"] in running_ids
        s["awaiting_input"] = s["attention"]["awaiting_input"]
        wakeup = wakeups.get(s["id"]) or {}
        s["pending_wakeup_at"] = wakeup.get("fire_at")
        # Who scheduled the wakeup (a person, or the system actor for the
        # agent) and on whose behalf it runs.
        s["pending_wakeup_created_by_actor_id"] = wakeup.get("created_by_actor_id")
        s["pending_wakeup_caused_by_actor_id"] = wakeup.get("caused_by_actor_id")
        s["has_background_tasks"] = deps.engine.has_live_background_tasks(s["id"])
        # How many agents still run (the sidebar's count).
        s["background_count"] = _background_count(deps, s["id"], s["has_background_tasks"])
        if s["id"] in loops:
            s["review_loop"] = _loop_summary(loops[s["id"]])
        _stamp_daybreak(s)
        _stamp_langfuse(s)
    await _attach_origins(deps, sessions)
    return sessions


def _background_count(deps, session_id: str, has_background: bool | None = None) -> int:
    """Live agents of a session; an engine without the count reports 0 or 1."""
    count = getattr(deps.engine, "background_agent_count", None)
    if count is not None:
        try:
            return int(count(session_id))
        except Exception:  # noqa: BLE001 — enrichment must never break listing
            logger.debug("background count failed for %s", session_id, exc_info=True)
    if has_background is None:
        has_background = bool(deps.engine.has_live_background_tasks(session_id))
    return int(bool(has_background))


def _page_meta(page: list[dict], offset: int, total: int, limit: int | None) -> dict:
    """``has_more``/``next_offset`` for the client's '...' control."""
    seen = offset + len(page)
    return {"has_more": limit is not None and seen < total, "next_offset": seen}


@router.get("/api/sessions")
async def list_sessions(offset: int = 0, actor: Actor = Depends(require_auth)):
    """Sidebar feed: one page of conversations. On offset=0 every starred session and every session that needs the user (any source) ride along in full."""
    deps = get_deps()
    limit = _page_size()
    page = await deps.engine.sessions.list_conversation_sessions(limit=limit, offset=offset)
    total = await deps.engine.sessions.count_conversation_sessions()
    sessions = page if offset else await deps.engine.sessions.list_starred_sessions() + page
    await _decorate(deps, sessions, add_needs_you=not offset)
    return {
        "sessions": sessions,
        "archived_count": await deps.engine.sessions.count_archived_sessions(),
        "system_count": await deps.engine.sessions.count_system_sessions(),
        **_page_meta(page, offset, total, limit),
    }


@router.get("/api/sessions/search")
async def search_sessions(q: str, actor: Actor = Depends(require_auth)):
    """Search sessions by title across all non-archived sessions."""
    if not q or not q.strip():
        raise HTTPException(status_code=400, detail="Query parameter 'q' is required")
    deps = get_deps()
    sessions = await deps.db.search_sessions(q.strip())
    await _decorate(deps, sessions)
    return {"sessions": sessions}


@router.get("/api/sessions/archived")
async def list_archived_sessions(offset: int = 0, actor: Actor = Depends(require_auth)):
    """One page of archived sessions — fetched only when the group is expanded."""
    deps = get_deps()
    limit = _page_size()
    page = await deps.engine.sessions.list_archived_sessions(limit=limit, offset=offset)
    total = await deps.engine.sessions.count_archived_sessions()
    await _decorate(deps, page)
    return {"sessions": page, **_page_meta(page, offset, total, limit)}


@router.get("/api/sessions/system")
async def list_system_sessions(offset: int = 0, actor: Actor = Depends(require_auth)):
    """One page of system (cron/hook) sessions — fetched only when expanded."""
    deps = get_deps()
    limit = _page_size()
    page = await deps.engine.sessions.list_system_sessions(limit=limit, offset=offset)
    total = await deps.engine.sessions.count_system_sessions()
    await _decorate(deps, page)
    return {"sessions": page, **_page_meta(page, offset, total, limit)}


@router.post("/api/sessions")
async def create_session(req: SessionCreateRequest, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    # The context window is checked before the options are resolved:
    # resolving them can create the working folder, and a refused request
    # must leave nothing behind.
    try:
        window = parse_context_window(req.context_window)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    if window is not None:
        # The backend as resolve_session_options picks it. A name that it
        # does not know is left to it: it refuses it before the folder too.
        named = (req.backend or "").strip().lower() or deps.engine.config.agent.backend
        chosen = deps.engine._backends.get(named)
        if chosen is not None and not takes_context_window(chosen):
            raise HTTPException(
                status_code=400,
                detail="This session's backend has no context window setting",
            )
    try:
        options = await resolve_session_options(
            deps.engine, backend=req.backend, model=req.model, effort=req.effort,
            cwd=req.cwd, source=req.source, make_cwd=True,
        )
    except SessionOptionsError as e:
        raise HTTPException(status_code=e.status, detail=str(e)) from e
    backend, model, cwd, metadata = options.backend, options.model, options.cwd, options.metadata
    if window is not None:
        metadata = {**(metadata or {}), CONTEXT_WINDOW_METADATA_KEY: window}
    if req.codex_daybreak is not None:
        await _validate_daybreak(deps, backend == "codex", model, req.codex_daybreak)
        if req.codex_daybreak:
            metadata = {**(metadata or {}), daybreak.METADATA_KEY: True}
    session_id = str(uuid.uuid4())[:8]
    session = await deps.engine.sessions.get_or_create(
        session_id, title=req.title, source=req.source, metadata=metadata,
        backend=backend, model=model, cwd=cwd,
        actor=actor,
        # The web UI sends no source. Another value is a REST caller.
        origin=Origin(TRIGGER_CHAT if req.source == "web" else TRIGGER_API),
    )
    if req.review_loop is not None:
        session = await _attach_review_loop(deps, session, session_id, cwd, req, actor)
    await _attach_origins(deps, [session])
    return _stamp_langfuse(_with_picks(_stamp_daybreak(dict(session))))


async def _attach_review_loop(
    deps, session: dict, session_id: str, cwd: str, req: SessionCreateRequest,
    actor: Actor,
) -> dict:
    """Create the review loop for a freshly created observer session. A
    rejected loop config rolls the session back, so no empty session stays.
    The rollback is a delete by the person who asked for the session. The
    person who creates the session creates the loop and is its cause."""
    from nerve.workflows import get_review_loop_service
    from nerve.workflows.review_loop import ReviewLoopError

    service = get_review_loop_service()
    if service is None:
        await deps.db.delete_session(session_id, attribution=attribution_for(actor))
        raise HTTPException(
            status_code=503,
            detail="review loops are disabled (workflows.review_loop.enabled)",
        )
    rl = req.review_loop
    try:
        loop = await service.create_loop(
            goal=rl.goal,
            verifier=rl.verifier,
            session_id=session_id,
            cwd=cwd,
            title=req.title or "",
            budget_usd=rl.budget_usd,
            max_iterations=rl.max_iterations,
            criteria_adoption=rl.criteria_adoption,
            implementer=(
                rl.implementer.model_dump(exclude_none=True)
                if rl.implementer else None
            ),
            verifier_leg=(
                rl.verifier_leg.model_dump(exclude_none=True)
                if rl.verifier_leg else None
            ),
            created_by=f"session:{session_id}",
            attribution=attribution_for(actor),
        )
    except ReviewLoopError as e:
        await deps.db.delete_session(session_id, attribution=attribution_for(actor))
        raise HTTPException(status_code=400, detail=str(e))
    try:
        meta = json.loads(session.get("metadata") or "{}")
        if not isinstance(meta, dict):
            meta = {}
        meta["review_loop_id"] = loop["id"]
        await deps.db.update_session_metadata(session_id, meta)
    except Exception:  # noqa: BLE001 — pointer metadata is best-effort
        logger.warning("review_loop_id metadata stamp failed for %s", session_id)
    session = dict(session)
    session["review_loop_id"] = loop["id"]
    return session


@router.get("/api/sessions/{session_id}")
async def get_session(session_id: str, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    session = await deps.db.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
    await _attach_origins(deps, [session])
    return _stamp_langfuse(_with_picks(_stamp_daybreak(dict(session))))


# The todo and task panels of the web panel read the tool calls of this
# number of last messages of a chat.
HISTORY_CALLS_SCOPE = 100


@router.get("/api/sessions/{session_id}/messages")
async def get_messages(
    session_id: str,
    limit: int = 500,
    before: int | None = None,
    max_blocks: int | None = Query(default=None, ge=1),
    max_bytes: int | None = Query(default=None, ge=1),
    actor: Actor = Depends(require_auth),
):
    """The last ``limit`` messages of a session, oldest first.

    The response leaves out the ``thinking`` column. The client renders
    thinking from the ``thinking`` blocks in ``blocks`` and does not read the
    column, which adds megabytes to the response of a long chat.

    With ``before``, ``max_blocks`` or ``max_bytes``, the response is a page
    (see ``Database.get_message_page``): ``limit`` is then the maximum number
    of messages, ``before`` is the id of the message after the page, and
    ``has_more`` tells if older messages exist. A page without ``before``
    also has ``history_calls``: the TodoWrite and task tool calls of the
    older messages among the last ``HISTORY_CALLS_SCOPE`` messages. Without
    these parameters, the response has only ``messages`` and ``last_usage``.
    """
    deps = get_deps()
    paged = before is not None or max_blocks is not None or max_bytes is not None
    if paged:
        messages, has_more = await deps.db.get_message_page(
            session_id, limit=limit, before=before,
            max_blocks=max_blocks, max_bytes=max_bytes,
        )
    else:
        messages = await deps.db.get_messages(session_id, limit=limit)
    for message in messages:
        message.pop("thinking", None)
    session = await deps.db.get_session(session_id)

    # Return last_usage if stored (for context bar on session switch)
    last_usage = None
    if session:
        meta = json.loads(session.get("metadata") or "{}")
        last_usage = meta.get("last_usage")

    if not paged:
        return {"messages": messages, "last_usage": last_usage}
    page = {"messages": messages, "last_usage": last_usage, "has_more": has_more}
    if before is None:
        page["history_calls"] = (
            await deps.db.get_history_calls(
                session_id,
                (messages[0]["created_at"], messages[0]["id"]),
                scope=HISTORY_CALLS_SCOPE,
            )
            if has_more else []
        )
    return page


async def _would_create_cycle(db, child_id: str, new_parent_id: str) -> bool:
    """True if making ``child_id`` a child of ``new_parent_id`` forms a loop.

    Walks up the ancestor chain from the proposed parent; reaching ``child_id``
    means the drop would nest a session under its own descendant. The seen-set
    also breaks any pre-existing cycle so the walk always terminates.
    """
    seen: set[str] = set()
    cursor: str | None = new_parent_id
    while cursor:
        if cursor == child_id:
            return True
        if cursor in seen:
            break
        seen.add(cursor)
        row = await db.get_session(cursor)
        cursor = row.get("parent_session_id") if row else None
    return False


@router.patch("/api/sessions/{session_id}")
async def update_session(session_id: str, req: dict, actor: Actor = Depends(require_auth)):
    """Update session fields (title, starred, model, effort, context_window,
    parent_session_id, codex_daybreak, langfuse_trace).

    ``langfuse_trace`` turns Langfuse tracing of this session on or off (with
    ``langfuse.sessions: opt_in``). On applies from the session's next turn;
    off at once, also during a running turn (spans that end after it are
    dropped). 400 for a Codex chat, which Langfuse does not trace, and for a
    value that is not a boolean. Every web client gets a
    ``session_langfuse`` event.

    ``parent_session_id`` is the sidebar drag-to-nest relationship (null clears
    it → top-level). It is display-only: guarded against self/cycle links and
    against the ``created`` fork window so a drag never alters execution.

    ``model`` re-points THIS session only — the composer's picker is
    per-chat, not a global preference. The engine re-reads the session
    row each turn (per-message override -> ``sessions.model`` -> backend
    default), so the switch takes effect on the session's next message.

    ``codex_daybreak`` sets the Daybreak switch of a Codex chat for its next
    message (400 for another backend, and for turning it on with a model that
    has no Daybreak program for the signed-in Codex account). A ``model``
    change to a model without a program turns the switch off; the response
    then carries ``codex_daybreak_notice``.

    ``effort`` works the same way: a level sets this session's reasoning
    effort, ``null`` or ``""`` goes back to Default. ``persistent`` asks for
    Persistent mode, in which one turn stays open for hours: only a chat
    with a person takes it, on a backend and a model that offer it (400
    otherwise; 503 while Codex cannot say which models do). A later model
    change keeps the pick: on a model without the mode the chat runs at its
    default effort. The next turn rebuilds
    the runtime with it (the CLI takes ``--effort`` at start), and the
    sub-agents it starts inherit it. Like a model switch it is refused with
    409 ``live_background_agents`` while agents run, and a change records an
    ``effort_changed`` session event.

    ``context_window`` sets how full this session's context gets before the
    runtime compacts the conversation: a number of tokens of at least
    100000, also written ``400k`` or ``1M``; ``null``, ``""`` or ``auto``
    goes back to the default (the configured size, else the runtime's
    own choice). Only a session of a backend that takes a size gets one (400
    otherwise). The next turn rebuilds the runtime with it, so it is refused
    with 409 ``live_background_agents`` while agents run, and a change
    records a ``context_window_changed`` session event. A size that the
    session's cron job names comes first.

    When ``sessions.star_project_hook`` is enabled (default off), a ``starred``
    0<->1 transition fires a one-shot internal turn in that same session so the
    agent can promote it to a project (create its Task card) or archive it.

    Each field that changes records a session event (``title_changed``,
    ``starred`` / ``unstarred``, ``model_changed``, ``parent_changed``) with
    the person as actor and cause.
    """
    deps = get_deps()
    session = await deps.db.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
    fields: dict = {}
    if "title" in req:
        fields["title"] = req["title"]
        fields["title_source"] = "manual"
    if "starred" in req:
        fields["starred"] = 1 if req["starred"] else 0
    if "model" in req:
        requested_model = str(req["model"] or "").strip()
        if not requested_model:
            raise HTTPException(status_code=400, detail="model cannot be empty")
        # A model switch recreates the session's runtime, and every
        # background agent still running in it would die with it.
        agents = getattr(deps.engine, "agents", None)
        if (
            agents is not None
            and requested_model != (session.get("model") or "")
            and agents.has_live(session_id)
        ):
            live = agents.live_count(session_id)
            raise HTTPException(status_code=409, detail={
                "code": "live_background_agents",
                "message": (
                    f"{live} background agent(s) are still running in this "
                    "session; switching the model restarts its runtime and "
                    "would stop them. Stop them or wait for them to finish."
                ),
                "live": live,
            })
        # Backend is sticky on the session row — validate the pick against
        # it (same optional seam as session creation: codex can cheaply
        # reject; claude accepts any ID since Ollama models ride it).
        backend_id = session.get("backend") or deps.engine.config.agent.backend
        selected_backend = deps.engine._backends.get(backend_id)
        validate_model = getattr(selected_backend, "validate_model", None)
        if validate_model is not None:
            try:
                await validate_model(requested_model)
            except BackendError as e:
                raise HTTPException(status_code=400, detail=str(e)) from e
        fields["model"] = requested_model
    new_effort: str | None = None
    effort_change = False
    if "effort" in req:
        try:
            new_effort = normalize_effort(req["effort"])
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        if new_effort != session_effort(session):
            if new_effort == PERSISTENT:
                await _validate_persistent(deps, session, fields.get("model"))
            # An effort switch recreates the runtime like a model switch,
            # so the same guard applies.
            agents = getattr(deps.engine, "agents", None)
            if agents is not None and agents.has_live(session_id):
                live = agents.live_count(session_id)
                raise HTTPException(status_code=409, detail={
                    "code": "live_background_agents",
                    "message": (
                        f"{live} background agent(s) are still running in this "
                        "session; changing the effort restarts its runtime and "
                        "would stop them. Stop them or wait for them to finish."
                    ),
                    "live": live,
                })
            effort_change = True
    new_window: int | None = None
    window_change = False
    if "context_window" in req:
        try:
            new_window = parse_context_window(req["context_window"])
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        if new_window != session_context_window(session):
            backend_id = session.get("backend") or deps.engine.config.agent.backend
            if new_window is not None and not takes_context_window(
                deps.engine._backends.get(backend_id),
            ):
                raise HTTPException(
                    status_code=400,
                    detail="This session's backend has no context window setting",
                )
            # A change recreates the runtime like a model switch, so the same
            # guard applies.
            agents = getattr(deps.engine, "agents", None)
            if agents is not None and agents.has_live(session_id):
                live = agents.live_count(session_id)
                raise HTTPException(status_code=409, detail={
                    "code": "live_background_agents",
                    "message": (
                        f"{live} background agent(s) are still running in this "
                        "session; changing the context window restarts its "
                        "runtime and would stop them. Stop them or wait for "
                        "them to finish."
                    ),
                    "live": live,
                })
            window_change = True
    if "parent_session_id" in req:
        raw = req["parent_session_id"]
        new_parent = str(raw).strip() if raw not in (None, "") else None
        if new_parent is not None:
            if new_parent == session_id:
                raise HTTPException(status_code=400, detail="A session cannot be its own parent")
            if not await deps.db.get_session(new_parent):
                raise HTTPException(status_code=404, detail="Parent session not found")
            if await _would_create_cycle(deps.db, session_id, new_parent):
                raise HTTPException(status_code=400, detail="That drop would create a cycle")
        # Display only: a fork branches from the source that fork_session
        # stored on its row, not from its parent.
        fields["parent_session_id"] = new_parent
    langfuse_trace: bool | None = None
    if "langfuse_trace" in req:
        if not isinstance(req["langfuse_trace"], bool):
            raise HTTPException(
                status_code=400, detail="langfuse_trace must be true or false",
            )
        if _is_codex(session):
            raise HTTPException(
                status_code=400,
                detail="Langfuse traces Claude sessions only; this is a Codex chat",
            )
        langfuse_trace = req["langfuse_trace"]
    switch, notice = await _daybreak_change(deps, session, req, fields.get("model"))
    if (not fields and "codex_daybreak" not in req and "effort" not in req
            and "context_window" not in req and langfuse_trace is None):
        raise HTTPException(status_code=400, detail="No valid fields to update")
    old_starred = int(session.get("starred") or 0)
    attribution = attribution_for(actor)
    # Starring an archived session restores it via the shared unarchive path (logs "unarchived", bumps updated_at) before the star write, so the star->project hook fires on a live session.
    if fields.get("starred") == 1 and session.get("status") == "archived":
        if deps.engine:
            await deps.engine.sessions.unarchive_session(
                session_id, attribution=attribution,
            )
        else:
            fields["status"] = "idle"
            fields["archived_at"] = None
    if fields:
        await deps.db.change_session_fields(session_id, fields, attribution=attribution)
    if switch is not None:
        await deps.engine.set_session_daybreak(session_id, switch)
    if effort_change:
        await deps.db.set_session_effort(
            session_id, new_effort, attribution=attribution,
        )
    if window_change:
        await deps.db.set_session_context_window(
            session_id, new_window, attribution=attribution,
        )
    if langfuse_trace is not None:
        await deps.engine.set_langfuse_trace(session_id, langfuse_trace)
    updated = await deps.db.get_session(session_id)
    # Star = opt-in project registration (sessions.star_project_hook, default
    # off). On a starred transition fire a one-shot internal turn. An
    # archived session runs no turn (unstarring keeps it archived).
    if (get_config().sessions.star_project_hook and "starred" in fields
            and deps.engine and fields["starred"] != old_starred
            and (updated or {}).get("status") != "archived"):
        promoted = fields["starred"] == 1
        trigger = (
            "[system:star-promote] This session was just STARRED, which registers it as a "
            "PROJECT. Per the multi-session protocol: create or refresh this project's Task card "
            "(the umbrella for this session and its children), register it in the task-heartbeat "
            "registry, then stop. Keep that card updated at the end of every future turn."
            if promoted else
            "[system:star-unpromote] This session was just UNSTARRED, so it is no longer a "
            "project. Archive its project Task (keep the ## Updates audit trail) and deregister it "
            "from the task-heartbeat registry, then stop."
        )
        try:
            # Nerve generates this trigger, so it uses the system actor. The
            # person's star action is separate, and ``internal`` persists no
            # user message.
            asyncio.create_task(
                deps.engine.run(
                    session_id=session_id, user_message=trigger,
                    source="web", internal=True, actor=deps.db.system_actor,
                )
            )
        except Exception as e:  # a hook failure must never break the PATCH
            logger.warning("star-project hook failed for %s: %s", session_id, e)
    if updated:
        _with_picks(_stamp_daybreak(updated))
        _stamp_langfuse(updated)
        if notice:
            updated["codex_daybreak_notice"] = notice
    return updated


@router.post("/api/sessions/{session_id}/regenerate-title")
async def regenerate_session_title(session_id: str, actor: Actor = Depends(require_auth)):
    """Retitle the session from its first request and its last reply, with
    ``agent.title_model``, replacing whatever title it has."""
    deps = get_deps()
    if not await deps.db.get_session(session_id):
        raise HTTPException(status_code=404, detail="Session not found")
    title = await deps.engine.regenerate_session_title(
        session_id, attribution=attribution_for(actor),
    )
    if not title:
        raise HTTPException(status_code=502, detail="No title could be made")
    return {"title": title}


@router.delete("/api/sessions/{session_id}")
async def delete_session(session_id: str, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    engine = deps.engine
    db = deps.db

    if engine:
        # A turn that runs or waits would write into the deleted rows, or
        # create the session again. The person stops it first.
        if engine.sessions.has_turn_work(session_id):
            raise HTTPException(status_code=409, detail=_DELETE_BUSY_DETAIL)
        with engine.sessions.closing(session_id, "deleted"):
            await _delete_with_engine(engine, db, session_id, actor)
    else:
        await db.delete_session(session_id, attribution=attribution_for(actor))
        await _cleanup_uploaded_files(db, session_id)
    return {"deleted": True}


_DELETE_BUSY_DETAIL = (
    "The session is running or has queued messages. Stop it, then delete it."
)


async def _delete_with_engine(engine, db, session_id: str, actor: Actor) -> None:
    """Delete a session that has no turn work: its client, agent records,
    rows and uploads; memorize it from a snapshot; expire its questions."""
    # Channels let go of the session first: its topic bindings go with
    # the rows. Bounded and never raising (AgentEngine.session_ending).
    await engine.session_ending(session_id, SESSION_DELETED)
    # Disconnect client
    client = engine.sessions.remove_client(session_id, reason="deleted")
    if client:
        try:
            await client.disconnect()
        except Exception:
            pass
    # Drop the session's agent records, queued writes and pending emits
    # before the rows go (a write already in flight fails the foreign key
    # and is dropped).
    agents = getattr(engine, "agents", None)
    if agents is not None:
        await agents.forget_session(session_id)
    # Snapshot messages for background memorization before deleting
    session = await db.get_session(session_id)
    connected_at = session.get("connected_at") if session else None
    messages = await db.get_messages(session_id, limit=10000) if connected_at else []
    # Delete from DB immediately (fast). The delete is recorded with
    # the person, because the session's own events go with it.
    await db.delete_session(session_id, attribution=attribution_for(actor))
    # Cleanup uploaded files for this session
    await _cleanup_uploaded_files(db, session_id)
    # Memorize in background from snapshot
    if messages and connected_at and engine._memory_bridge and engine._memory_bridge.available:
        async def _bg_memorize():
            try:
                context_msgs = []
                for msg in messages:
                    created = msg.get("created_at", "")
                    if created:
                        norm = created if "T" in created else created.replace(" ", "T") + "Z"
                        if norm >= connected_at:
                            context_msgs.append(msg)
                if context_msgs:
                    with keep_awake(LEASE_MEMORIZE):
                        await engine._memory_bridge.memorize_conversation(
                            session_id, context_msgs,
                        )
                    # Same window to xmemory (opt-in, fire-and-forget).
                    engine.schedule_xmemory_transcript(session_id, context_msgs)
            except Exception as e:
                logger.warning("Background memorize for deleted session %s failed: %s", session_id, e)
        asyncio.create_task(_bg_memorize())
    # No question stays answerable for a deleted session. The rows stay
    # as history.
    try:
        await engine.expire_session_questions(session_id)
    except Exception as e:
        logger.warning(
            "Expire questions of deleted session %s failed: %s", session_id, e,
        )


@router.get("/api/sessions/{session_id}/status")
async def session_status(session_id: str, actor: Actor = Depends(require_auth)):
    """Enhanced session status with lifecycle info."""
    deps = get_deps()
    session = await deps.db.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
    is_running = deps.engine.is_session_running(session_id)
    return {
        "session_id": session_id,
        "status": session.get("status", "unknown"),
        "is_running": is_running,
        "background_count": _background_count(deps, session_id),
        "awaiting_input": session_id in get_awaiting_ids(),
        "sdk_session_id": session.get("sdk_session_id"),
        "connected_at": session.get("connected_at"),
        "parent_session_id": session.get("parent_session_id"),
        "message_count": session.get("message_count", 0),
        "total_cost_usd": session.get("total_cost_usd", 0),
    }


@router.post("/api/sessions/fork")
async def fork_session(req: ForkRequest, actor: Actor = Depends(require_auth)):
    """Fork a session, optionally from a specific message.

    The fork branches the source's native conversation on its first turn
    and starts pre-populated with the source's messages up to the fork
    point. 404 = unknown source; 409 = source not forkable (no native
    conversation yet, its backend no longer has it, or the anchor message
    has no native turn mapping).
    """
    deps = get_deps()
    try:
        fork = await deps.engine.fork_session(
            req.source_session_id, req.at_message_id, req.title,
            actor=actor,
        )
        await _attach_origins(deps, [fork])
        return _stamp_langfuse(_with_picks(_stamp_daybreak(dict(fork))))
    except ValueError as e:
        status = 404 if "not found" in str(e).lower() else 409
        raise HTTPException(status_code=status, detail=str(e))


# "Run later" — defer a prompt without spending tokens now. The three timed
# options map to a delay in seconds + the synthetic acknowledgment text; the
# manual option schedules nothing.
_RUN_LATER_TIMED = {
    "30m": (30 * 60, "Acknowledged — scheduled to run in 30 minutes."),
    "1h": (60 * 60, "Acknowledged — scheduled to run in 1 hour."),
    "24h": (24 * 60 * 60, "Acknowledged — scheduled to run in 24 hours."),
}
_RUN_LATER_MANUAL_ACK = "Acknowledged — saved to run manually later."


@router.post("/api/sessions/run-later")
async def run_later(req: RunLaterRequest, actor: Actor = Depends(require_auth)):
    """Defer a composed prompt: persist it as the session's pending user
    message plus a synthetic assistant acknowledgment (written directly, with
    no LLM call and zero token spend), and — for the three timed options —
    schedule a one-shot wakeup that fires ``engine.run`` on the stored prompt
    after the delay. The wakeup reuses the ScheduleWakeup substrate swept by
    ``CronService._sweep_wakeups``; the manual option ("Just accept it")
    schedules nothing and is run by the user later.
    """
    deps = get_deps()
    session = await deps.db.get_session(req.session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    message = (req.message or "").strip()
    if not message and not req.file_ids:
        raise HTTPException(status_code=400, detail="Nothing to defer")
    if deps.engine:
        # The person's own message into an archived session opens it again,
        # so that the deferred turn can run.
        await deps.engine.reopen_archived(
            req.session_id, attribution=attribution_for(actor),
        )

    delay = (req.delay or "none").strip().lower()
    if delay != "none" and delay not in _RUN_LATER_TIMED:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown delay {delay!r} (want one of: 30m, 1h, 24h, none)",
        )
    # The panel creates an empty session for each deferred prompt. With a
    # timed option its first turn comes from the schedule, so a session
    # without messages gets the cron trigger. With "none" the person runs the
    # turn from the chat, so it gets the trigger of a web chat.
    await deps.db.set_session_origin(
        req.session_id,
        Origin(TRIGGER_CRON, {DETAIL_RUN_LATER: delay}) if delay in _RUN_LATER_TIMED
        else Origin(TRIGGER_CHAT),
    )

    # Pending user message — mirror the block shape a normal send persists:
    # a text block plus one block per uploaded attachment. Resolve file_ids
    # to records so BOTH images and ordinary files are carried into the
    # deferred session (mirrors server._load_uploaded_files' image_refs:
    # image type -> "image" block, everything else -> "file" block). Fall
    # back to the caller-supplied image_blocks when no file_ids are given.
    blocks: list[dict] = []
    if message:
        blocks.append({"type": "text", "content": message})
    if req.file_ids:
        records = await deps.db.get_uploaded_files_by_ids(req.file_ids)
        by_id = {rec["id"]: rec for rec in records}
        for fid in req.file_ids:
            rec = by_id.get(fid)
            if not rec:
                continue
            url = f"/api/files/uploads/{fid}"
            if rec["file_type"] == "image":
                blocks.append({
                    "type": "image",
                    "url": url,
                    "filename": rec["filename"],
                    "media_type": rec["media_type"],
                })
            else:
                blocks.append({
                    "type": "file",
                    "url": url,
                    "filename": rec["filename"],
                    "media_type": rec["media_type"],
                })
    else:
        for img in req.image_blocks or []:
            blocks.append({
                "type": "image",
                "url": img.get("url"),
                "filename": img.get("filename"),
                "media_type": img.get("media_type"),
            })
    await deps.db.add_message(
        req.session_id, role="user", content=message,
        blocks=blocks or None, channel="web",
        # The person composed this message; deferring when it runs does not
        # change who wrote it.
        actor=actor,
    )

    scheduled = delay != "none"
    fire_at: str | None = None
    if scheduled:
        seconds, ack = _RUN_LATER_TIMED[delay]
        # Compute fire_at directly (not via engine._wakeup_fire_at, which
        # clamps to <=3600s) so the 24h option works. The wakeup store keeps
        # a single pending wakeup per session, which suits a fresh session.
        fire_at = (
            datetime.now(timezone.utc) + timedelta(seconds=seconds)
        ).isoformat()
        # The person schedules the deferred turn, and it runs on their
        # behalf when it fires.
        await deps.db.add_wakeup(
            req.session_id, prompt=message, fire_at=fire_at, reason="run-later",
            attribution=attribution_for(actor),
        )
    else:
        ack = _RUN_LATER_MANUAL_ACK

    # Synthetic acknowledgment — persisted as a plain assistant row, never
    # generated by the model (zero tokens to create the deferred session).
    # Unattributed like every other assistant row: it is written in the
    # assistant's voice, and the person is on the user row above.
    await deps.db.add_message(
        req.session_id, role="assistant", content=ack, channel="web",
        actor=None,
    )

    return {
        "session_id": req.session_id,
        "scheduled": scheduled,
        "ack": ack,
        "fire_at": fire_at,
    }


@router.post("/api/sessions/{session_id}/resume")
async def resume_session(session_id: str, actor: Actor = Depends(require_auth)):
    """Resume a stopped or idle session."""
    deps = get_deps()
    try:
        session = await deps.engine.resume_session(
            session_id, attribution=attribution_for(actor),
        )
        return _stamp_langfuse(_with_picks(_stamp_daybreak(session))) if session else session
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/api/sessions/{session_id}/archive")
async def archive_session(
    session_id: str, force: bool = False, actor: Actor = Depends(require_auth),
):
    """Archive a session and its entire descendant subtree (soft delete).

    Cascade is the default: children, grandchildren and deeper are archived
    bottom-up. Returns a structured report of which session ids were archived
    vs skipped (with reasons) so a still-running descendant never silently
    leaves an archived-parent-with-active-child orphan.

    A session whose background agents still run is skipped with the reason
    ``"background agents running"``; ``?force=true`` archives it anyway and
    its agents end as interrupted (``archived``).
    """
    deps = get_deps()
    result = await deps.engine.sessions.archive_session_cascade(
        session_id, attribution=attribution_for(actor), force=force,
    )
    return {
        # False when every session was skipped (e.g. its agents still run).
        "archived": bool(result["archived"]),
        "archived_ids": result["archived"],
        "skipped": result["skipped"],
    }


@router.post("/api/sessions/{session_id}/unarchive")
async def unarchive_session(session_id: str, actor: Actor = Depends(require_auth)):
    """Restore an archived session (Archived group → Unarchive / Star)."""
    deps = get_deps()
    try:
        await deps.engine.sessions.unarchive_session(
            session_id, attribution=attribution_for(actor),
        )
        return {"unarchived": True}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


def _telegram_channel(deps) -> Any | None:
    """The Telegram channel when it is running, else ``None``."""
    engine = deps.engine
    channel = engine.channel("telegram") if engine is not None and hasattr(engine, "channel") else None
    if channel is None or getattr(channel, "_app", None) is None:
        return None
    return channel


@router.post("/api/sessions/{session_id}/telegram-topic")
async def open_telegram_topic(
    session_id: str,
    req: TelegramTopicOpenRequest | None = None,
    actor: Actor = Depends(require_auth),
):
    """Show a session in a Telegram topic of its own, opening one if needed.

    Idempotent: a session with a topic in the chat already gets its card
    posted there, and ``opened`` is false. See
    :meth:`nerve.channels.telegram.TelegramChannel.open_session_topic`.
    """
    deps = get_deps()
    if not await deps.db.get_session(session_id):
        raise HTTPException(status_code=404, detail="Session not found")
    channel = _telegram_channel(deps)
    if channel is None:
        raise HTTPException(status_code=503, detail="Telegram is not running")
    req = req or TelegramTopicOpenRequest()
    result = await channel.open_session_topic(
        session_id, title=req.title or None, chat_id=req.chat_id,
    )
    if result.retry_after is not None:
        raise HTTPException(
            status_code=429, detail=result.error,
            headers={"Retry-After": str(math.ceil(result.retry_after))},
        )
    if result.channel_key is None:
        raise HTTPException(status_code=400, detail=result.error)
    body: dict[str, Any] = {"channel_key": result.channel_key, "opened": result.opened}
    if result.card_error:
        body["card_error"] = result.card_error
    return body


@router.delete("/api/sessions/{session_id}/telegram-topic")
async def close_telegram_topic(
    session_id: str,
    req: TelegramTopicCloseRequest | None = None,
    actor: Actor = Depends(require_auth),
):
    """Post an optional note in the session's topics, close them and unbind them.

    The session is not stopped or archived. ``topics`` lists each topic let
    go of with its outcome: ``closed``, ``left_open`` (a private chat, where
    Telegram cannot close topics) or ``gone`` (deleted already). A session
    with no topic gives an empty list. See
    :meth:`nerve.channels.telegram.TelegramChannel.close_session_topic`.
    """
    deps = get_deps()
    if not await deps.db.get_session(session_id):
        raise HTTPException(status_code=404, detail="Session not found")
    channel = _telegram_channel(deps)
    if channel is None:
        raise HTTPException(status_code=503, detail="Telegram is not running")
    topics, error = await channel.close_session_topic(
        session_id, note=req.note if req else None,
    )
    body = {
        "closed": not error,
        "topics": [{"channel_key": t.channel_key, "outcome": t.outcome} for t in topics],
    }
    if error:
        return JSONResponse(status_code=400, content={"detail": error, **body})
    return body


@router.get("/api/sessions/{session_id}/events")
async def get_session_events(
    session_id: str, limit: int = 50, actor: Actor = Depends(require_auth),
):
    """Get the lifecycle event log for a session.

    Each event carries ``actor_id`` and ``caused_by_actor_id``.
    """
    deps = get_deps()
    events = await deps.db.get_session_events(session_id, limit=limit)
    return {"events": events}


# --- Modified files ---

@router.get("/api/sessions/{session_id}/modified-files")
async def get_modified_files(session_id: str, actor: Actor = Depends(require_auth)):
    """List files modified during a session with +/- stats."""
    deps = get_deps()
    session = await deps.db.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    snapshots = await deps.db.get_session_snapshots(session_id)
    if not snapshots:
        return {"files": [], "summary": {"total_files": 0, "total_additions": 0, "total_deletions": 0}}

    from nerve.gateway.diff import compute_quick_stats, shorten_path

    config = get_config()
    workspace = str(config.workspace)
    files = []
    total_add = 0
    total_del = 0

    for snap in snapshots:
        file_path = snap["file_path"]
        # Read current content from disk
        try:
            current = await asyncio.to_thread(
                Path(file_path).read_text, encoding="utf-8", errors="replace",
            )
        except (FileNotFoundError, OSError):
            current = None

        # Get original from DB (need full row with content)
        full_snap = await deps.db.get_file_snapshot(session_id, file_path)
        original = full_snap["original_content"] if full_snap else None

        stats = await asyncio.to_thread(compute_quick_stats, original, current)
        total_add += stats["additions"]
        total_del += stats["deletions"]

        # Determine status
        if original is None:
            status = "created"
        elif current is None:
            status = "deleted"
        elif original == current:
            status = "unchanged"
        else:
            status = "modified"

        files.append({
            "path": file_path,
            "short_path": shorten_path(file_path, workspace),
            "status": status,
            "stats": stats,
            "created_at": snap.get("created_at"),
        })

    # Filter out unchanged (file was snapshotted but then reverted)
    files = [f for f in files if f["status"] != "unchanged"]

    return {
        "files": files,
        "summary": {
            "total_files": len(files),
            "total_additions": total_add,
            "total_deletions": total_del,
        },
    }


@router.get("/api/sessions/{session_id}/file-diff")
async def get_file_diff(
    session_id: str,
    path: str,
    context: int = 4,
    actor: Actor = Depends(require_auth),
):
    """Compute a unified diff for a single file against its session baseline snapshot."""
    deps = get_deps()
    session = await deps.db.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    snap = await deps.db.get_file_snapshot(session_id, path)
    if not snap:
        raise HTTPException(status_code=404, detail="No snapshot found for this file in this session")

    original = snap["original_content"]  # None = file was created during session

    # Read current file from disk
    try:
        current = await asyncio.to_thread(
            Path(path).read_text, encoding="utf-8", errors="replace",
        )
    except (FileNotFoundError, OSError):
        current = None

    from nerve.gateway.diff import compute_file_diff

    config = get_config()
    # Diffing large files is CPU-bound — off the event loop.
    diff = await asyncio.to_thread(
        compute_file_diff,
        original_content=original,
        current_content=current,
        file_path=path,
        context_lines=context,
        workspace=str(config.workspace),
    )
    return diff


# --- Chat ---

@router.post("/api/chat", response_model=MessageResponse)
async def chat(req: MessageRequest, actor: Actor = Depends(require_auth)):
    """Send a message and get a response (non-streaming). Use WebSocket for streaming."""
    deps = get_deps()
    session_id = req.session_id
    if session_id is None:
        session_id = await deps.engine.sessions.get_active_session(
            "api:default", source="api", actor=actor,
        )
    elif (
        deps.engine.accepting_turns
        and await deps.db.closed_session_reason(session_id) != "deleted"
    ):
        # A new session id from the caller: a session of the API. A draining
        # engine creates nothing: run() refuses the turn with a 503. The id of
        # a deleted session creates nothing either: run() refuses it with a
        # 409.
        await deps.engine.sessions.get_or_create(
            session_id, source="web", actor=actor, origin=Origin(TRIGGER_API),
        )
        # The caller's own message into an archived session opens it again.
        await deps.engine.reopen_archived(
            session_id, attribution=attribution_for(actor),
        )
    response = await deps.engine.run(
        session_id=session_id,
        user_message=req.message,
        source="web",
        channel="web",
        actor=actor,
        client_msg_id=req.client_msg_id or None,
        origin="api",
    )
    return MessageResponse(response=response, session_id=session_id)

"""Session tools: start sessions on any backend and model, and drive them.

The handlers delegate to the engine's
:class:`~nerve.agent.spawned_sessions.SpawnedSessions`, which owns the
policy (who may call, which sessions a call reaches, the limits) and the
state. See ``docs/agent-sessions.md``.
"""

from __future__ import annotations

import json

from nerve.agent.spawn_policy import (
    SESSION_CREATE,
    SESSION_LIST,
    SESSION_SEND,
    SESSION_STOP,
    SESSION_WAIT,
)
from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec

_IDEMPOTENCY_KEY = {
    "type": "string",
    "minLength": 1,
    "maxLength": 128,
    "pattern": "^[A-Za-z0-9_.:-]{1,128}$",
}


_UNAVAILABLE = {"error_code": "unavailable", "error": "The session tools are not available: no engine"}


def _service(ctx: ToolContext):
    return getattr(ctx.engine, "spawned_sessions", None) if ctx.engine is not None else None


def _unavailable() -> ToolResult:
    return ToolResult.text(json.dumps(_UNAVAILABLE), is_error=True, structured=dict(_UNAVAILABLE))


async def session_create_handler(ctx: ToolContext, args: dict) -> ToolResult:
    service = _service(ctx)
    if service is None:
        return _unavailable()
    return await service.create(ctx, args)


async def session_send_handler(ctx: ToolContext, args: dict) -> ToolResult:
    service = _service(ctx)
    if service is None:
        return _unavailable()
    return await service.send(ctx, args)


async def session_wait_handler(ctx: ToolContext, args: dict) -> ToolResult:
    service = _service(ctx)
    if service is None:
        return _unavailable()
    return await service.wait(ctx, args)


async def session_stop_handler(ctx: ToolContext, args: dict) -> ToolResult:
    service = _service(ctx)
    if service is None:
        return _unavailable()
    return await service.stop(ctx, args)


async def session_list_handler(ctx: ToolContext, args: dict) -> ToolResult:
    service = _service(ctx)
    if service is None:
        return _unavailable()
    return await service.list(ctx, args)


_WAKE_ON_DONE = {
    "type": "boolean",
    "description": (
        "When this turn of the session ends (with the background work that it "
        "started), Nerve starts a turn in this session that names it, after this "
        "session's own turn. Use it for work that takes long: end your turn and "
        "read the answer when you are woken. Ended turns that you read with "
        "session_wait first wake nothing. Default false."
    ),
}

SESSION_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "prompt": {
            "type": "string",
            "minLength": 1,
            "description": "The first message of the new session: the complete task.",
        },
        "backend": {
            "type": "string",
            "description": "claude, codex or antigravity. Default: the agent's backend.",
        },
        "model": {
            "type": "string",
            "description": "The model. Default: the backend's default model.",
        },
        "effort": {
            "type": "string",
            "description": "Reasoning effort: low, medium, high, xhigh or max. Default: the agent's default.",
        },
        "cwd": {
            "type": "string",
            "description": "Working folder; it must exist. Default: this session's folder.",
        },
        "title": {
            "type": "string",
            "description": "Title in the session list. Default: made from the prompt.",
        },
        "parent_session_id": {
            "type": "string",
            "description": (
                "The session that the new session nests under in the session list: "
                "this session (default), 'none' for no parent, the parent of this "
                "session, or a session that this session started. It gives nothing "
                "else: the new session does not see the parent's conversation."
            ),
        },
        "sandbox": {
            "type": "string",
            "enum": ["read-only", "workspace-write", "danger-full-access"],
            "description": "codex only: the sandbox; equal to or stricter than codex.sandbox.",
        },
        "budget_usd": {
            "type": "number",
            "exclusiveMinimum": 0,
            "description": (
                "Dollar budget of the session. Size it to the task: a long or wide task "
                "on a large model with high effort can cost many times a short lookup. "
                "Default: sessions.spawn.default_budget_usd ($10 unless configured), at "
                "most sessions.spawn.max_budget_usd. Checked before each turn: one turn "
                "can spend past it. When it is spent, session_send with a larger "
                "budget_usd goes on in the same conversation."
            ),
        },
        "turn_timeout_seconds": {
            "type": "integer",
            "minimum": 60,
            "description": "Wall-clock limit of each turn. Default: sessions.spawn.default_turn_timeout_seconds.",
        },
        "idempotency_key": {
            **_IDEMPOTENCY_KEY,
            "description": (
                "A key of your own for this session. A second call with the same key "
                "starts nothing and returns the session of the first call."
            ),
        },
        "wake_on_done": _WAKE_ON_DONE,
    },
    "required": ["prompt"],
    "additionalProperties": False,
}

SESSION_CREATE_SPEC = ToolSpec(
    name=SESSION_CREATE,
    description=(
        "Start a new session of this agent on a backend and model of your choice, "
        "with the prompt as its first message, and do not wait. The session shows "
        "in the session list, nested under this session. Give budget_usd for the "
        "size of the task (the default is $10 unless configured). Returns JSON at "
        "once with session_id, send_id and status running. For a short turn, wait "
        "for the answer with session_wait; for a long one, pass wake_on_done, end "
        "your turn, and read it with session_wait(wait_seconds=0) when you are "
        "woken. Send more messages into the same conversation with session_send."
    ),
    input_schema=SESSION_CREATE_SCHEMA,
    handler=session_create_handler,
)

_SESSION_ID = {
    "type": "string",
    "minLength": 1,
    "description": "A session that this session started (from session_create or session_list).",
}

SESSION_SEND_SCHEMA = {
    "type": "object",
    "properties": {
        "session_id": _SESSION_ID,
        "message": {
            "type": "string",
            "minLength": 1,
            "description": "The next message, in the same conversation as the earlier turns.",
        },
        "idempotency_key": {
            **_IDEMPOTENCY_KEY,
            "description": (
                "A key of your own for this message. A second call with the same key "
                "sends nothing and returns the send_id of the first call."
            ),
        },
        "budget_usd": {
            "type": "number",
            "exclusiveMinimum": 0,
            "description": (
                "A new budget for the session: the whole budget, not an addition. "
                "Use it when the budget is spent (error_code budget_exhausted) or the "
                "next step needs more. At most sessions.spawn.max_budget_usd."
            ),
        },
        "wake_on_done": _WAKE_ON_DONE,
    },
    "required": ["session_id", "message"],
    "additionalProperties": False,
}

SESSION_WAIT_SCHEMA = {
    "type": "object",
    "properties": {
        "session_ids": {
            "type": "array",
            "items": {"type": "string", "minLength": 1},
            "minItems": 1,
            "maxItems": 8,
            "description": "The sessions to wait for (1 to 8), started by this session.",
        },
        "wait_seconds": {
            "type": "number",
            "minimum": 0,
            "description": (
                "Wait at most this long. 0 reads the state now. One call waits at most "
                "sessions.spawn.max_wait_seconds (an hour by default, and a minute "
                "below the runtime's limit for one tool call); to wait for hours, call "
                "again while a status is running."
            ),
        },
        "until": {
            "type": "string",
            "enum": ["all", "any"],
            "description": "Return when all sessions (default) or any session stopped running.",
        },
        "send_id": {
            "type": "integer",
            "description": "One session only: the message whose turn to read. Default: the newest.",
        },
        "answer_offset": {
            "type": "integer",
            "minimum": 0,
            "description": "One session only: the first character of the answer to return, for the next page.",
        },
        "max_answer_chars": {
            "type": "integer",
            "minimum": 1,
            "maximum": 50000,
            "description": "The most characters of each answer (default 12000).",
        },
        "answer": {
            "type": "string",
            "enum": ["final", "full"],
            "description": (
                "final (default): the text after the turn's last tool call. full: all "
                "text of the turn, progress notes too."
            ),
        },
    },
    "required": ["session_ids", "wait_seconds"],
    "additionalProperties": False,
}

SESSION_STOP_SCHEMA = {
    "type": "object",
    "properties": {
        "session_id": _SESSION_ID,
        "send_id": {
            "type": "integer",
            "description": "Stop only when this message's turn is the one that runs.",
        },
        "reason": {"type": "string", "description": "Why, recorded with the stop."},
    },
    "required": ["session_id"],
    "additionalProperties": False,
}

SESSION_LIST_SCHEMA = {
    "type": "object",
    "properties": {
        "status": {
            "type": "string",
            "enum": ["all", "running", "waiting_for_answer", "done", "failed"],
            "description": "Only the sessions with this status. Default: all.",
        },
        "limit": {
            "type": "integer",
            "minimum": 1,
            "maximum": 100,
            "description": "The most sessions to return, the newest first (default 20).",
        },
    },
    "required": [],
    "additionalProperties": False,
}

_STATE = (
    "Each session has status (running, waiting_for_answer, done or failed), "
    "answer (when not running; answer_chars and next_answer_offset tell when "
    "it is cut), error and error_code (for failed), question, spent_usd and "
    "budget_usd."
)

SESSION_SEND_SPEC = ToolSpec(
    name=SESSION_SEND,
    description=(
        "Send the next message to a session that this session started, in the same "
        "conversation, and do not wait. Refused while the session has a turn that "
        "runs (error_code busy), when it is archived, out of budget "
        "(budget_exhausted: send again with a larger budget_usd), or when its "
        "conversation cannot be resumed (context_lost). Returns JSON with "
        "session_id, send_id and status running. Read the answer with session_wait."
    ),
    input_schema=SESSION_SEND_SCHEMA,
    handler=session_send_handler,
)

SESSION_WAIT_SPEC = ToolSpec(
    name=SESSION_WAIT,
    description=(
        "Read the sessions that this session started, and the answer of a turn. "
        "Waits at most wait_seconds (one call waits at most an hour by default) for "
        "all or any of them to stop running, then returns JSON: sessions, "
        "timed_out, and wait_skipped when it could not wait. " + _STATE +
        " Call again while a status is running. A long wait holds this turn: for "
        "long work, prefer wake_on_done and wait_seconds=0."
    ),
    input_schema=SESSION_WAIT_SCHEMA,
    handler=session_wait_handler,
)

SESSION_STOP_SPEC = ToolSpec(
    name=SESSION_STOP,
    description=(
        "Stop the running turn of a session that this session started, with its "
        "background work. The session and its conversation stay: send it another "
        "message later. Returns JSON with the session's state and stopped."
    ),
    input_schema=SESSION_STOP_SCHEMA,
    handler=session_stop_handler,
)

SESSION_LIST_SPEC = ToolSpec(
    name=SESSION_LIST,
    description=(
        "List the sessions that this session started, the newest first, with status, "
        "turns, spent_usd and budget_usd, and the total that they spent. Use it to "
        "find them again, for example after a restart."
    ),
    input_schema=SESSION_LIST_SCHEMA,
    handler=session_list_handler,
)

AGENT_SESSION_SPECS = [
    SESSION_CREATE_SPEC, SESSION_SEND_SPEC, SESSION_WAIT_SPEC,
    SESSION_STOP_SPEC, SESSION_LIST_SPEC,
]

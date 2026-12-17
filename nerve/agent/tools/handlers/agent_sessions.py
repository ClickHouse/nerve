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
    "description": "Your key for this call: a repeat with the same key does nothing and returns the first result.",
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
        "Wake this session with a turn when this turn ends, unless session_wait read "
        "it first. For long work: set it and end your turn."
    ),
}

_SESSION_ID = {"type": "string", "minLength": 1, "description": "A session that this session started."}

SESSION_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "prompt": {"type": "string", "minLength": 1, "description": "The complete task."},
        "backend": {"type": "string", "description": "claude, codex or antigravity. Default: this agent's."},
        "model": {"type": "string", "description": "Default: the backend's."},
        "effort": {"type": "string", "description": "low, medium, high, xhigh or max."},
        "cwd": {"type": "string", "description": "Working folder; it must exist. Default: this session's."},
        "title": {"type": "string"},
        "parent_session_id": {
            "type": "string",
            "description": (
                "Only where it nests in the session list: this session (default), 'none', "
                "this session's parent, or a session that this session started."
            ),
        },
        "sandbox": {
            "type": "string",
            "enum": ["read-only", "workspace-write", "danger-full-access"],
            "description": "codex only. Not looser than codex.sandbox.",
        },
        "budget_usd": {
            "type": "number",
            "exclusiveMinimum": 0,
            "description": (
                "Size it to the task: model, effort and length change the cost many times. "
                "Default $10 unless configured. Checked before each turn."
            ),
        },
        "turn_timeout_seconds": {"type": "integer", "minimum": 60, "description": "Time limit of each turn."},
        "idempotency_key": _IDEMPOTENCY_KEY,
        "wake_on_done": _WAKE_ON_DONE,
    },
    "required": ["prompt"],
    "additionalProperties": False,
}

SESSION_CREATE_SPEC = ToolSpec(
    name=SESSION_CREATE,
    description=(
        "Start a new session of this agent with the prompt as its first message, and do "
        "not wait. It shows under this session in the session list. Returns session_id "
        "and send_id. Read the answer with session_wait."
    ),
    input_schema=SESSION_CREATE_SCHEMA,
    handler=session_create_handler,
)

SESSION_SEND_SCHEMA = {
    "type": "object",
    "properties": {
        "session_id": _SESSION_ID,
        "message": {"type": "string", "minLength": 1},
        "idempotency_key": _IDEMPOTENCY_KEY,
        "budget_usd": {
            "type": "number",
            "exclusiveMinimum": 0,
            "description": "A new total budget, not an addition.",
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
            "description": "Sessions that this session started.",
        },
        "wait_seconds": {
            "type": "number",
            "minimum": 0,
            "description": "0 reads the state now. One call waits at most an hour: call again to wait longer.",
        },
        "until": {"type": "string", "enum": ["all", "any"], "description": "Default all."},
        "send_id": {"type": "integer", "description": "One session only: the turn to read. Default: the newest."},
        "answer_offset": {
            "type": "integer",
            "minimum": 0,
            "description": "One session only: next_answer_offset, for the next page.",
        },
        "max_answer_chars": {"type": "integer", "minimum": 1, "maximum": 50000, "description": "Default 12000."},
        "answer": {
            "type": "string",
            "enum": ["final", "full"],
            "description": "final (default): the text after the last tool call. full: all text of the turn.",
        },
    },
    "required": ["session_ids", "wait_seconds"],
    "additionalProperties": False,
}

SESSION_STOP_SCHEMA = {
    "type": "object",
    "properties": {
        "session_id": _SESSION_ID,
        "send_id": {"type": "integer", "description": "Stop only if this message's turn runs."},
        "reason": {"type": "string"},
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
            "description": "Default all.",
        },
        "limit": {"type": "integer", "minimum": 1, "maximum": 100, "description": "Default 20."},
    },
    "required": [],
    "additionalProperties": False,
}

SESSION_SEND_SPEC = ToolSpec(
    name=SESSION_SEND,
    description=(
        "Send the next message to a session that this session started, in the same "
        "conversation, and do not wait. Refused while its turn runs. Returns send_id. "
        "Read the answer with session_wait."
    ),
    input_schema=SESSION_SEND_SCHEMA,
    handler=session_send_handler,
)

SESSION_WAIT_SPEC = ToolSpec(
    name=SESSION_WAIT,
    description=(
        "Wait for all or any of the given sessions to stop running, then return the "
        "state and answer of each. A long wait holds this turn: for long work, prefer "
        "wake_on_done."
    ),
    input_schema=SESSION_WAIT_SCHEMA,
    handler=session_wait_handler,
)

SESSION_STOP_SPEC = ToolSpec(
    name=SESSION_STOP,
    description=(
        "Stop the running turn of a session that this session started, with its "
        "background work. The conversation stays: you can send more."
    ),
    input_schema=SESSION_STOP_SCHEMA,
    handler=session_stop_handler,
)

SESSION_LIST_SPEC = ToolSpec(
    name=SESSION_LIST,
    description="List the sessions that this session started, the newest first, with status and spend.",
    input_schema=SESSION_LIST_SCHEMA,
    handler=session_list_handler,
)

AGENT_SESSION_SPECS = [
    SESSION_CREATE_SPEC, SESSION_SEND_SPEC, SESSION_WAIT_SPEC,
    SESSION_STOP_SPEC, SESSION_LIST_SPEC,
]

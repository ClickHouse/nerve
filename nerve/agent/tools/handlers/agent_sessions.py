"""Session tools: start sessions on any backend and model, and drive them.

The handlers delegate to the engine's
:class:`~nerve.agent.spawned_sessions.SpawnedSessions`, which owns the
policy (who may call, which sessions a call reaches, the limits) and the
state. See ``docs/agent-sessions.md``.
"""

from __future__ import annotations

import json

from nerve.agent.spawn_policy import SESSION_CREATE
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
                "Dollar budget of the session. Default: sessions.spawn.default_budget_usd. "
                "Checked before each turn: one turn can spend past it."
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
    },
    "required": ["prompt"],
    "additionalProperties": False,
}

SESSION_CREATE_SPEC = ToolSpec(
    name=SESSION_CREATE,
    description=(
        "Start a new session of this agent on a backend and model of your choice, "
        "with the prompt as its first message, and do not wait. The session shows "
        "in the session list, nested under this session. Returns JSON at once with "
        "session_id, send_id and status running. Read the answer with session_wait; "
        "send more messages into the same conversation with session_send."
    ),
    input_schema=SESSION_CREATE_SCHEMA,
    handler=session_create_handler,
)

AGENT_SESSION_SPECS = [SESSION_CREATE_SPEC]

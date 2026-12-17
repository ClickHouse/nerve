"""Names and rules of the sessions that the agent starts with its session
tools (see :mod:`nerve.agent.spawned_sessions`), for the code that must not
import the tools: the engine's client build and the other tool handlers.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from nerve.db.sessions import SPAWNED_SOURCE

if TYPE_CHECKING:
    from nerve.config import NerveConfig


SESSION_CREATE = "session_create"
SESSION_SEND = "session_send"
SESSION_WAIT = "session_wait"
SESSION_STOP = "session_stop"
SESSION_LIST = "session_list"
SESSION_TOOLS = frozenset({
    SESSION_CREATE, SESSION_SEND, SESSION_WAIT, SESSION_STOP, SESSION_LIST,
})

# What a spawned session cannot do: each of these starts work that runs
# after the caller stopped waiting, or outside the limits of the caller, or
# (ask_user) waits for a person that the caller cannot be.
SPAWNED_REFUSED_TOOLS = frozenset({
    "schedule_wakeup", "workflow_run_start", "review_loop_start", "plan_approve",
    "plan_revise", "ask_user",
})
# Claude's own wakeup tool, for the same reason.
SPAWNED_DISALLOWED_BUILTINS = frozenset({"ScheduleWakeup"})

# The key of the session metadata with the limits of a spawned session.
SPAWN_META = "spawn"

async def is_spawned_session(db, session_id: str | None) -> bool:
    """Whether ``session_id`` is a session that another session started. A
    read that fails gives ``False``, as the other gates of the tool
    handlers read it."""
    if db is None or not session_id:
        return False
    try:
        row = await db.get_session(session_id)
    except Exception:  # noqa: BLE001
        return False
    return (row or {}).get("source") == SPAWNED_SOURCE


def metadata_of(row: dict | None) -> dict:
    raw = (row or {}).get("metadata")
    if isinstance(raw, dict):
        return raw
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def spawn_limits(meta: dict) -> dict:
    """The limits of a spawned session in its metadata (empty for another
    session)."""
    value = meta.get(SPAWN_META)
    return value if isinstance(value, dict) else {}


def spawn_limits_of(row: dict | None) -> dict:
    return spawn_limits(metadata_of(row))


def depth_of(row: dict | None) -> int:
    """How deep a session is: 0 for a session that no session started."""
    value = spawn_limits_of(row).get("depth")
    return value if isinstance(value, int) and value > 0 else 0


def budget_of(row: dict | None) -> float | None:
    value = spawn_limits_of(row).get("budget_usd")
    return float(value) if isinstance(value, (int, float)) and value > 0 else None


def spawned_excluded_tools(session_meta: dict, config: "NerveConfig") -> set[str]:
    """The registry tools that a spawned session (with ``session_meta``) is
    not offered: :data:`SPAWNED_REFUSED_TOOLS`, and the session tools when it
    is as deep as ``sessions.spawn.max_depth``. The handlers refuse them too:
    on Codex and Antigravity the tool list comes from the MCP endpoint, which
    leaves out tools for the whole configuration only."""
    excluded = set(SPAWNED_REFUSED_TOOLS)
    depth = spawn_limits(session_meta).get("depth")
    if not isinstance(depth, int) or depth >= config.sessions.spawn.max_depth:
        excluded |= SESSION_TOOLS
    return excluded


def usd(value: float) -> str:
    return f"${value:,.2f}"


def spawned_prompt_section(session_meta: dict) -> str:
    """The system prompt section of a spawned session. It names the time
    limit, which is fixed when the session is created, so the prompt stays
    the same over rebuilds. The budgets and the spend so far go with each
    turn (:meth:`SpawnedSessions.turn_note`)."""
    spawn = spawn_limits(session_meta)
    lines = [
        "",
        "",
        "# Started by another session",
        "",
        "Another session of this agent started this session with session_create. "
        "It sends you each message and reads your answer. Nobody reads this chat "
        "while you work.",
        "",
    ]
    # The amounts change (the caller can raise the budget, the spend grows):
    # the note of each message gives them, and the prompt stays the same.
    if isinstance(spawn.get("budget_usd"), (int, float)):
        lines.append(
            "- Budget: this session has a dollar budget, and all sessions that "
            "the same session starts share a total. Each message gives both and "
            "what is spent. When the budget is spent, the next message is refused "
            "unless the caller gives more."
        )
    timeout = spawn.get("turn_timeout_seconds")
    if isinstance(timeout, int):
        lines.append(
            f"- Time: each turn can run at most {duration(timeout)}. Then Nerve "
            "stops the turn."
        )
    lines += [
        "- Work fast: make few, targeted tool calls, and read only what the task needs.",
        "- End each turn with your complete answer as text after your last tool "
        "call. The caller gets only the text after the last tool call.",
        "- Nobody can answer a question: interactive questions are denied. When "
        "something is not clear, say what you assume and go on.",
        "- You cannot ask a person (ask_user), schedule wakeups, start workflow "
        "runs or review loops, approve or revise plans, or change Nerve through "
        "nerve_api.",
    ]
    return "\n".join(lines)


def duration(seconds: int) -> str:
    if seconds % 3600 == 0:
        hours = seconds // 3600
        return f"{hours} hour" + ("s" if hours != 1 else "")
    if seconds % 60 == 0:
        minutes = seconds // 60
        return f"{minutes} minute" + ("s" if minutes != 1 else "")
    return f"{seconds} seconds"

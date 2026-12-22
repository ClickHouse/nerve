"""``schedule_wakeup`` — a session asks to be run again after a delay.

The tool of every backend: it persists a wakeup row, and the
cron-service sweep fires the row's prompt in the same session via
``engine.run(..., source="wakeup")``.

The Claude CLI has a built-in ``ScheduleWakeup`` with a scheduler of its
own. Nerve turns that scheduler off (a wakeup that the CLI fires runs
inside its process, between Nerve's turns) and removes the built-in
(``ClaudeBackend``: ``disallowed_tools``), so a Claude session has this
tool only.

Satellite sessions (external Codex/Claude Code clients over the HTTP MCP
endpoint) are rejected in the handler: the wakeup sweep runs sessions
through the engine, which makes no sense for a session the engine has
never owned.
"""

from __future__ import annotations

import logging

from nerve.agent.spawn_policy import SPAWNED_SOURCE
from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec

logger = logging.getLogger(__name__)

SCHEDULE_WAKEUP_SCHEMA = {
    "type": "object",
    "properties": {
        "delaySeconds": {
            "type": "number",
            "description": (
                "Seconds from now to wake this session up. "
                "Clamped to [60, 3600]."
            ),
        },
        "prompt": {
            "type": "string",
            "description": (
                "The prompt to re-inject into this session when the wakeup "
                "fires. Describe what future-you should check or continue."
            ),
        },
        "reason": {
            "type": "string",
            "description": (
                "One short sentence explaining the chosen delay "
                "(shown to the user)."
            ),
            "default": "",
        },
    },
    "required": ["delaySeconds", "prompt"],
}


async def schedule_wakeup_handler(ctx: ToolContext, args: dict) -> ToolResult:
    if ctx.db is None or ctx.engine is None:
        return ToolResult.text(
            "schedule_wakeup is unavailable: engine not wired", is_error=True,
        )

    # Wakeups fire through engine.run() on this exact session — reject
    # sessions the engine doesn't own (external MCP satellites).
    try:
        session = await ctx.db.get_session(ctx.session_id)
    except Exception:
        session = None
    if session and session.get("source") == "external":
        return ToolResult.text(
            "schedule_wakeup is not available for external client sessions — "
            "it can only wake sessions owned by the Nerve engine.",
            is_error=True,
        )
    if session and session.get("source") == "workflow":
        # A workflow run is a single budgeted job. A cron-fired wakeup would
        # execute AFTER the run is terminal — outside its budget meter, able
        # to mutate the workspace and reschedule forever. Wait in-turn
        # (poll/sleep inside the session) instead.
        return ToolResult.text(
            "schedule_wakeup is not available inside workflow-run sessions — "
            "wakeups fire after the run ends and would spend outside its "
            "budget. Wait for conditions in-turn instead.",
            is_error=True,
        )
    if session and session.get("source") == SPAWNED_SOURCE:
        # A wakeup would run after the caller stopped waiting for the
        # session, outside the caller's limits.
        return ToolResult.text(
            "schedule_wakeup is not available in a session that another "
            "session started. Do the work in this turn.",
            is_error=True,
        )

    # An agent action in a session: the system actor, for the session's cause.
    wakeup_id = await ctx.engine._record_wakeup(
        ctx.db, ctx.session_id, args, attribution=ctx.attribution,
    )
    if wakeup_id is None:
        return ToolResult.text(
            "No wakeup scheduled: a non-empty `prompt` is required.",
            is_error=True,
        )
    # The delay that applies, which is not the one asked for when that is
    # outside the limits. The web chat's wakeup card reads this sentence.
    delay = ctx.engine._wakeup_delay(args.get("delaySeconds"))
    fire_at = ctx.engine._wakeup_fire_at(args.get("delaySeconds"))
    return ToolResult.text(
        f"Wakeup #{wakeup_id} scheduled in {delay}s (~{fire_at} UTC). This "
        "session will be re-invoked with your prompt then. Omit further "
        "scheduling to stop the loop."
    )


WAKEUP_SPECS = [
    ToolSpec(
        name="schedule_wakeup",
        description=(
            "Schedule this session to wake up again after a delay (60–3600s) "
            "with a prompt for your future self. Use for monitoring loops and "
            "deferred follow-ups. The wakeup re-invokes THIS session. A "
            "session has one pending wakeup: a new call replaces it. "
            "Instructions that name `ScheduleWakeup` mean this tool."
        ),
        input_schema=SCHEDULE_WAKEUP_SCHEMA,
        handler=schedule_wakeup_handler,
    ),
]

"""Sessions that the agent starts and drives with its session tools.

An agent session (on any backend) starts another session with
``session_create``, gives it more messages with ``session_send``, reads the
answer of each turn with ``session_wait``, stops a turn with
``session_stop`` and finds its sessions again with ``session_list``. See
``docs/agent-sessions.md``.

A spawned session is an ordinary session row with the source
:data:`SPAWNED_SOURCE`. It shows in the session list, nested under its parent,
and a person can open it and write in it. Its turns run without a person:
interactive questions are denied at once. The system actor creates it, for the
cause of the caller. Its origin has the caller's trigger and the detail
``spawned_by`` (:func:`nerve.session_origin.spawned_origin`), which Nerve
writes once: that detail is the record of the owner. The tools act only on
the sessions that the calling session started. ``parent_session_id`` only
places the session in the sidebar and gives nothing.

Each message (the prompt of ``session_create`` and each ``session_send``)
writes the delivery event :data:`~nerve.agent.turn_delivery.SESSION_SEND_DELIVERY`
first. Its event ID is the ``send_id`` of the message. The turn of the message
is the first run of a message after the delivery (see
:mod:`nerve.agent.turn_delivery`), and its answer is in the assistant messages
after the turn's user message and before the next user message.

One turn of a spawned session runs at a time: ``session_send`` refuses a
session with a turn that runs or waits. A follow-up turn must continue the
session's conversation: when the runtime cannot resume it, the turn fails
with ``context_lost`` and no new conversation starts.

The limits are in ``sessions.spawn`` (:class:`nerve.config.SessionSpawnConfig`),
read at each call. Budgets are checked when a turn is admitted, because the
engine records the cost of a turn when it ends. Nothing runs again by itself
after a restart.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from nerve.agent import interactive, turn_delivery
from nerve.agent.backends.base import CONTEXT_LOST
from nerve.agent.mcp_selection import METADATA_KEY as MCP_SELECTION_KEY
from nerve.agent.mcp_selection import selection_from_metadata
from nerve.agent.spawn_policy import (
    SESSION_CREATE,
    SPAWN_META,
    SPAWNED_SOURCE,
    budget_of,
    depth_of,
    duration,
    metadata_of,
    spawn_limits,
    spawn_limits_of,
    usd,
)
from nerve.agent.session_options import SessionOptionsError, resolve_session_options
from nerve.agent.streaming import broadcaster
from nerve.agent.tools.registry import ToolContext, ToolResult
from nerve.agent.turn_delivery import SESSION_SEND_DELIVERY, json_result
from nerve.agent.turn_records import RUNNING, TURN_EVENT, TurnRecord, is_run_of_a_message
from nerve.identity import attribution_for
from nerve.session_origin import (
    DETAIL_IDEMPOTENCY_KEY,
    DETAIL_SPAWNED_BY,
    session_origin,
    spawned_origin,
)

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine

logger = logging.getLogger(__name__)

# The session event that records why the session tools stopped a turn.
TURN_STOPPED_EVENT = "session_send_stopped"

# Sources of sessions that cannot call the tools: an MCP satellite (its agent
# runs outside Nerve) and a workflow-run leg (one budgeted job).
_REFUSED_CALLER_SOURCES = ("external", "workflow")

IDEMPOTENCY_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
TITLE_MAX_CHARS = 200
SESSION_IDS_MAX = 8
ANSWER_DEFAULT_CHARS = 12_000
ANSWER_MAX_CHARS = 50_000
ERROR_MAX_CHARS = 2_000
LIST_DEFAULT = 20
LIST_MAX = 100

# How often a wait checks again without an event, and how long a stop waits
# for the end of the turn.
_POLL_SECONDS = 2.0
_STOP_SETTLE_SECONDS = 10.0
# How often a turn checks whether it has started, while it waits for a slot,
# and whether its background work still runs, after the turn ended.
_QUEUE_POLL_SECONDS = 1.0
_BACKGROUND_POLL_SECONDS = 2.0
# A wake-up waits this long for more ended turns to put in the same message,
# and checks this often whether the caller's own turn has ended.
_WAKE_SETTLE_SECONDS = 1.0
_WAKE_POLL_SECONDS = 1.0
# The turn records after a delivery that are read to find the run of its
# message: a person's turns in the session can come first.
_RECORDS_AFTER_A_SEND = 500
# One wait ends this long before the runtime's limit for one tool call.
_TOOL_LIMIT_MARGIN_SECONDS = 60

# Stable error codes of the results.
NOT_ALLOWED = "not_allowed"
INVALID = "invalid"
NOT_FOUND = "not_found"
BUSY = "busy"
CLOSED = "closed"
LIMIT = "limit"
BUDGET = "budget_exhausted"
CONTEXT_LOST_CODE = "context_lost"
DRAINING = "draining"
DISABLED = "disabled"
UNAVAILABLE = "unavailable"
NOT_STARTED_CODE = "not_started"
TIMED_OUT = "timed_out"
QUEUE_TIMED_OUT = "queue_timed_out"
STOPPED = "stopped"
TURN_FAILED = "turn_failed"
INTERRUPTED = "interrupted"

ONLY_FOR_AGENT = (
    "The session tools are only for the agent's own sessions: not for a "
    "person's MCP client, an external client, a workflow run or an Ultracode worker"
)
NOT_STARTED = "the message started no turn: Nerve restarted, or it could not start the turn"


def refuse(code: str, message: str) -> ToolResult:
    """A refusal: JSON with ``error_code`` and ``error``."""
    return json_result({"error_code": code, "error": message}, is_error=True)


def final_answer(messages: list[dict]) -> str:
    """The text of the assistant ``messages`` of a turn after its last tool
    call: the text blocks after the last ``tool_call`` block, in order. A
    message without blocks counts as one text block of its content."""
    blocks: list[dict] = []
    for message in messages:
        stored = message.get("blocks")
        if isinstance(stored, list) and stored:
            blocks.extend(block for block in stored if isinstance(block, dict))
        elif (message.get("content") or "").strip():
            blocks.append({"type": "text", "content": message["content"]})
    last_tool = max(
        (i for i, block in enumerate(blocks) if block.get("type") == "tool_call"),
        default=-1,
    )
    texts = [
        str(block.get("content") or "")
        for block in blocks[last_tool + 1:]
        if block.get("type") == "text"
    ]
    return "\n\n".join(text for text in texts if text.strip())


def full_answer(messages: list[dict]) -> str:
    """All the text of the assistant ``messages`` of a turn."""
    return "\n\n".join(
        str(m.get("content") or "") for m in messages if (m.get("content") or "").strip()
    )


def _positive_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) and value > 0 else None


class SpawnedSessions:
    """The session tools of one engine. See the module docstring."""

    def __init__(self, engine: "AgentEngine") -> None:
        self.engine = engine
        # Limits are checked and rows created under this lock, so parallel
        # calls cannot pass a limit together.
        self._admission = asyncio.Lock()
        # The task of the turn that each spawned session runs now, and the
        # delivery (send_id) of its message.
        self._tasks: dict[str, asyncio.Task] = {}
        self._sends: dict[str, int] = {}
        # Sessions whose message is being admitted: the row or the delivery
        # exists, the task not yet.
        self._admitting: set[str] = set()
        # The spawned sessions that this process ran a turn of, for the
        # instance-wide count of running sessions.
        self._dispatched: set[str] = set()
        # The watches of the turns, kept until they end.
        self._watches: set[asyncio.Task] = set()
        # The newest message that each spawned session got from its caller in
        # this process: a watch of an older one stops nothing.
        self._last_send: dict[str, int] = {}
        # The messages with wake_on_done whose ended turn the caller has
        # neither read nor been woken for.
        self._wake_wanted: set[int] = set()
        # The ended turns with wake_on_done whose caller was not woken yet,
        # by caller: send_id -> session. The task that wakes each caller.
        self._wakes: dict[str, dict[int, str]] = {}
        self._wakers: dict[str, asyncio.Task] = {}

    @property
    def _spawn(self):
        return self.engine.config.sessions.spawn

    # ------------------------------------------------------------------ #
    #  Who may call, and on what                                          #
    # ------------------------------------------------------------------ #

    async def _caller(self, ctx: ToolContext) -> dict | ToolResult:
        """The row of the calling session, or the refusal. Callers are the
        agent's own sessions: never a person (the person's MCP client), an
        MCP satellite, a workflow-run leg or an Ultracode worker."""
        if ctx.engine is None or ctx.db is None:
            return refuse(UNAVAILABLE, "The session tools are not available: no engine")
        if not self._spawn.enabled:
            return refuse(DISABLED, "The session tools are off (sessions.spawn.enabled)")
        actor = ctx.actor
        runtime = ctx.runtime_metadata or {}
        if (
            actor is None or actor.is_human
            or runtime.get("worker_id") or runtime.get("mcp_session_id")
        ):
            return refuse(NOT_ALLOWED, ONLY_FOR_AGENT)
        row = await ctx.db.get_session(ctx.session_id)
        if row is None or row.get("source") in _REFUSED_CALLER_SOURCES:
            return refuse(NOT_ALLOWED, ONLY_FOR_AGENT)
        return row

    async def _child(self, caller_id: str, session_id: Any) -> dict | None:
        """The row of ``session_id`` when the caller started it, else ``None``
        (an unknown and a foreign session read the same)."""
        if not isinstance(session_id, str) or not session_id:
            return None
        row = await self.engine.db.get_session(session_id)
        if row is None or row.get("source") != SPAWNED_SOURCE:
            return None
        if session_origin(row).detail.get(DETAIL_SPAWNED_BY) != caller_id:
            return None
        return row

    def _turn_busy(self, session_id: str) -> bool:
        """A turn of the session runs, waits or is about to start, or its
        background work still runs (a later turn of the runtime can still
        change the answer)."""
        task = self._tasks.get(session_id)
        return (
            session_id in self._admitting
            or (task is not None and not task.done())
            or turn_delivery.running(self.engine, session_id)
            or self.engine.has_live_background_tasks(session_id)
        )

    async def _busy(self, session_id: str) -> bool:
        return self._turn_busy(session_id) or await turn_delivery.turn_ahead(
            self.engine, session_id,
        )

    # ------------------------------------------------------------------ #
    #  Limits                                                             #
    # ------------------------------------------------------------------ #

    async def _caller_spend(self, caller_id: str, *, exclude: str | None = None) -> tuple[float, float]:
        """What the sessions of the caller spent, and what their running
        turns may still spend (their budget minus their spend). ``exclude``:
        a session whose hold is left out."""
        spent = held = 0.0
        for row in await self.engine.db.sessions_spawned_by(caller_id):
            cost = await self.engine.db.get_session_effective_cost(row["id"])
            spent += cost
            budget = budget_of(row)
            if row["id"] != exclude and budget is not None and self._turn_busy(row["id"]):
                held += max(0.0, budget - cost)
        return spent, held

    async def _agent_spend(self, *, exclude: str | None = None) -> tuple[float, float]:
        """What the spawned sessions of the agent spent in the last 24 hours,
        and what their running turns may still spend. ``exclude``: a session
        whose hold is left out."""
        db = self.engine.db
        held = 0.0
        for session_id in list(self._dispatched):
            if session_id == exclude or not self._turn_busy(session_id):
                continue
            budget = budget_of(await db.get_session(session_id))
            if budget is not None:
                held += max(0.0, budget - await db.get_session_effective_cost(session_id))
        return await db.spawned_cost_last_day(), held

    async def _admission_refusal(
        self, caller_id: str, headroom: float, *, child: str | None = None,
    ) -> ToolResult | None:
        """Why a new turn (of a new session when ``child`` is ``None``) with
        ``headroom`` dollars to spend is refused now, or ``None``. Call it
        under the admission lock."""
        spawn = self._spawn
        if not self.engine.accepting_turns:
            from nerve.agent.engine import NotAcceptingTurnsError

            return refuse(DRAINING, str(NotAcceptingTurnsError()))
        running = [sid for sid in list(self._dispatched) if self._turn_busy(sid)]
        if len(running) >= spawn.max_running:
            return refuse(LIMIT, (
                f"{len(running)} spawned sessions run a turn now, the most for "
                f"this agent (sessions.spawn.max_running). Wait for one to end"
            ))
        mine = [
            row["id"] for row in await self.engine.db.sessions_spawned_by(caller_id)
            if self._turn_busy(row["id"])
        ]
        if len(mine) >= spawn.max_running_per_caller:
            return refuse(LIMIT, (
                f"{len(mine)} sessions that this session started run a turn now, "
                "the most for one session (sessions.spawn.max_running_per_caller). "
                "Wait for one to end"
            ))
        daily, held_all = await self._agent_spend(exclude=child)
        if daily + held_all + headroom > spawn.max_daily_budget_usd + 1e-9:
            return refuse(BUDGET, (
                f"The spawned sessions of this agent spent {usd(daily)} in the last 24 "
                f"hours, and their running turns may spend {usd(held_all)} more. A turn "
                f"with {usd(headroom)} to spend would pass the total of "
                f"{usd(spawn.max_daily_budget_usd)} (sessions.spawn.max_daily_budget_usd). "
                "Give a smaller budget_usd, or wait"
            ))
        spent, held = await self._caller_spend(caller_id, exclude=child)
        cap = spawn.max_caller_budget_usd
        if spent + held + headroom > cap + 1e-9:
            return refuse(BUDGET, (
                f"The sessions that this session started spent {usd(spent)}, and "
                f"their running turns may spend {usd(held)} more. A turn with "
                f"{usd(headroom)} to spend would pass the total of {usd(cap)} "
                "(sessions.spawn.max_caller_budget_usd). Give a smaller budget_usd, "
                "or wait for a turn to end"
            ))
        return None

    def _wait_ceiling(self, caller: dict) -> int:
        """The longest wait of one call: ``sessions.spawn.max_wait_seconds``,
        and :data:`_TOOL_LIMIT_MARGIN_SECONDS` below the caller's runtime's
        limit for one Nerve tool call. The runtime's idle timeout does not
        apply while the call waits (:func:`interactive.waiting_tool_call`)."""
        config = self.engine.config
        backend = caller.get("backend")
        if backend == "antigravity":
            limit = int(config.antigravity.tool_timeout_sec)
        elif backend == "codex":
            limit = int(config.codex.tool_timeout_sec)
        else:
            from nerve.agent.tools.claude_sdk_adapter import NERVE_TOOL_TIMEOUT_MS

            limit = NERVE_TOOL_TIMEOUT_MS // 1000
        return max(0, min(int(self._spawn.max_wait_seconds), limit - _TOOL_LIMIT_MARGIN_SECONDS))

    # ------------------------------------------------------------------ #
    #  Turns                                                              #
    # ------------------------------------------------------------------ #

    async def turn_note(self, child: dict, caller_id: str) -> str:
        """The note that goes with the model's input of a turn of ``child``
        (not stored): what the session and the caller's sessions spent."""
        db = self.engine.db
        spent = await db.get_session_effective_cost(child["id"])
        budget = budget_of(child)
        caller_spent, _ = await self._caller_spend(caller_id)
        parts = []
        if budget is not None:
            parts.append(f"this session spent {usd(spent)} of its {usd(budget)} budget")
        parts.append(
            f"all sessions that your caller started spent {usd(caller_spent)} of "
            f"{usd(self._spawn.max_caller_budget_usd)}"
        )
        return "[Nerve: " + "; ".join(parts) + ".]"

    def _dispatch(
        self, child: str, caller_id: str, message: str, delivery: int, *,
        strict: bool, timeout: int, note: str, wake: bool = False,
    ) -> None:
        task = turn_delivery.start(
            child,
            self._drive(child, message, delivery, strict=strict, note=note),
            name=f"session_send:{child}",
        )
        self._tasks[child] = task
        self._sends[child] = delivery
        self._last_send[child] = delivery
        self._dispatched.add(child)
        if wake:
            self._wake_wanted.add(delivery)

        def _done(ended: asyncio.Task) -> None:
            if self._tasks.get(child) is ended:
                del self._tasks[child]
                self._sends.pop(child, None)

        task.add_done_callback(_done)
        watch = asyncio.create_task(
            self._watch(child, caller_id, delivery, timeout, task, wake),
            name=f"session_send_watch:{child}",
        )
        self._watches.add(watch)
        watch.add_done_callback(self._watches.discard)

    async def _drive(
        self, child: str, message: str, delivery: int, *, strict: bool, note: str,
    ) -> None:
        """Run the turn of a message. Records how a message that started no
        turn ended (:meth:`_no_run`)."""
        from nerve.agent.engine import turn_options

        engine = self.engine
        try:
            with turn_options(strict_resume=strict, note=note, delivery=delivery):
                result = await engine.run_turn(
                    child, message, SPAWNED_SOURCE, None,
                    actor=engine.db.system_actor, origin=SPAWNED_SOURCE,
                )
        except asyncio.CancelledError:
            await asyncio.shield(self._no_run(
                child, delivery, "interrupted", "the turn was cancelled before it started",
            ))
            raise
        except Exception as e:  # noqa: BLE001 - recorded for session_wait
            logger.info("session turn in %s did not run: %s", child, e)
            await self._no_run(child, delivery, "failed", str(e))
            return
        await self._no_run(child, delivery, result.outcome.status, result.outcome.error)

    async def _no_run(self, child: str, delivery: int, status: str, error: str | None) -> None:
        """When no turn record names the delivery, write the end of a run
        that ended before it started, with the delivery: so its message reads
        as ended, not as waiting."""
        if await self._turn_of(child, delivery) is None:
            await TurnRecord(self.engine.db, child, delivery=delivery).end(status, error)

    async def _watch(
        self, child: str, caller_id: str, delivery: int, timeout: int,
        runner: asyncio.Task, wake: bool,
    ) -> None:
        """Watch the turn (:meth:`_watch_turn`). With ``wake``, then queue
        the wake-up of the caller (:meth:`_queue_wake`)."""
        await self._watch_turn(child, caller_id, delivery, timeout, runner)
        if wake:
            # The end of the turn is recorded first.
            await asyncio.wait({runner})
            if delivery in self._wake_wanted:
                self._wake_wanted.discard(delivery)
                self._queue_wake(caller_id, child, delivery)

    async def _watch_turn(
        self, child: str, caller_id: str, delivery: int, timeout: int,
        runner: asyncio.Task,
    ) -> None:
        """Cancel a turn that has not started ``max_queue_seconds`` after its
        message. Stop the turn, and the background work that it started,
        ``timeout`` seconds after the turn started. Returns when the turn and
        its background work ended."""
        engine = self.engine
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._spawn.max_queue_seconds
        while True:
            if runner.done():
                if await self._turn_of(child, delivery) is None:
                    return
                break
            if engine.sessions.is_running(child) and await self._turn_of(
                child, delivery,
            ) is not None:
                break
            if loop.time() >= deadline:
                await self._record_stop(
                    child, caller_id, delivery, QUEUE_TIMED_OUT,
                    f"the turn did not start within {self._spawn.max_queue_seconds} s",
                )
                runner.cancel()
                await asyncio.wait({runner})
                return
            await asyncio.sleep(_QUEUE_POLL_SECONDS)
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if runner.done() and (
                not engine.has_live_background_tasks(child)
                # A newer message runs now, with a watch of its own.
                or self._last_send.get(child) != delivery
            ):
                return
            left = deadline - loop.time()
            if not runner.done():
                await asyncio.wait({runner}, timeout=left)
            else:
                await asyncio.sleep(min(_BACKGROUND_POLL_SECONDS, left))
        if runner.done() and self._last_send.get(child) != delivery:
            return
        await self._record_stop(
            child, caller_id, delivery, TIMED_OUT,
            f"the turn ran longer than its limit of {duration(timeout)}",
        )
        # The stop runs to its end, also when the turn that it stops ends first.
        await asyncio.shield(engine.stop_all(child, attribution=self._attribution(caller_id)))

    # ------------------------------------------------------------------ #
    #  wake_on_done                                                       #
    # ------------------------------------------------------------------ #

    def _queue_wake(self, caller_id: str, child: str, delivery: int) -> None:
        """Wake the caller for the ended turn of ``delivery``, once the
        caller has no turn of its own. Not during a drain."""
        if not self.engine.accepting_turns:
            return
        self._wakes.setdefault(caller_id, {})[delivery] = child
        if caller_id in self._wakers:
            return
        task = asyncio.create_task(self._wake(caller_id), name=f"session_wake:{caller_id}")
        self._wakers[caller_id] = task

        def _done(ended: asyncio.Task) -> None:
            if self._wakers.get(caller_id) is ended:
                del self._wakers[caller_id]

        task.add_done_callback(_done)

    def _read(self, caller_id: str, send_id: int | None) -> None:
        """The caller read the ended turn of ``send_id``: no wake-up for it,
        also when the watch of the turn has not queued one yet."""
        self._wake_wanted.discard(send_id)
        pending = self._wakes.get(caller_id)
        if pending is not None and send_id is not None:
            pending.pop(send_id, None)
            if not pending:
                del self._wakes[caller_id]

    async def _wake(self, caller_id: str) -> None:
        """Run one turn in the caller for the ended turns that it has not
        read yet, after its own turn. Ended turns that come meanwhile go in
        the same turn, or in the next one."""
        engine = self.engine
        while self._wakes.get(caller_id):
            await asyncio.sleep(_WAKE_SETTLE_SECONDS)
            while engine.sessions.has_turn_work(caller_id):
                await asyncio.sleep(_WAKE_POLL_SECONDS)
            pending = self._wakes.pop(caller_id, {})
            if not pending or not engine.accepting_turns:
                continue
            message = await self._wake_message(pending)
            try:
                await engine.run(
                    caller_id, message, source="wakeup",
                    actor=engine.db.system_actor,
                    # Its reply goes to the caller's chat only.
                    chat_only=True,
                )
            except Exception as e:  # noqa: BLE001 - a closed caller, a drain
                logger.info("No wake-up for session %s: %s", caller_id, e)

    async def _wake_message(self, pending: dict[int, str]) -> str:
        lines = ["[Nerve] A turn of a session that you started ended:"]
        ids: list[str] = []
        for send_id, child in sorted(pending.items()):
            row = await self.engine.db.get_session(child)
            if row is None:
                continue
            state = await self.state(row, send_id, with_answer=False)
            what = state["status"]
            if state.get("error_code"):
                what += f" ({state['error_code']})"
            lines.append(f"- {child} \"{row.get('title') or child}\": {what}, send_id {send_id}")
            if child not in ids:
                ids.append(child)
        lines.append(
            "Read the answers with session_wait(session_ids="
            + json.dumps(ids) + ", wait_seconds=0)."
        )
        return "\n".join(lines)

    def _attribution(self, caller_id: str):
        engine = self.engine
        return attribution_for(engine.db.system_actor, engine.session_cause(caller_id))

    async def _record_stop(
        self, child: str, caller_id: str, delivery: int, code: str, error: str,
    ) -> None:
        try:
            await self.engine.db.log_session_event(
                child, TURN_STOPPED_EVENT,
                {"send_id": delivery, "error_code": code, "error": error, "by": caller_id},
                attribution=self._attribution(caller_id),
            )
        except Exception:  # noqa: BLE001 - the stop goes on
            logger.warning("No %s event for %s", TURN_STOPPED_EVENT, child)

    # ------------------------------------------------------------------ #
    #  session_create                                                     #
    # ------------------------------------------------------------------ #

    def _budget_arg(self, value: Any) -> float | ToolResult:
        spawn = self._spawn
        if value is None:
            return min(spawn.default_budget_usd, spawn.max_budget_usd)
        budget = _positive_number(value)
        if budget is None:
            return refuse(INVALID, "budget_usd must be a number above 0")
        if budget > spawn.max_budget_usd:
            return refuse(INVALID, (
                f"budget_usd {usd(budget)} is above the most of "
                f"{usd(spawn.max_budget_usd)} (sessions.spawn.max_budget_usd)"
            ))
        return budget

    def _timeout_arg(self, value: Any) -> int | ToolResult:
        spawn = self._spawn
        if value is None:
            return min(spawn.default_turn_timeout_seconds, spawn.max_turn_timeout_seconds)
        seconds = _positive_number(value)
        if seconds is None or seconds < 60:
            return refuse(INVALID, "turn_timeout_seconds must be at least 60")
        if seconds > spawn.max_turn_timeout_seconds:
            return refuse(INVALID, (
                f"turn_timeout_seconds is above the most of "
                f"{spawn.max_turn_timeout_seconds} (sessions.spawn.max_turn_timeout_seconds)"
            ))
        return int(seconds)

    def _sandbox_arg(self, value: Any, backend: str) -> str | None | ToolResult:
        from nerve.config import _CODEX_SANDBOX_MODES

        if not value:
            return None
        if backend != "codex":
            return refuse(INVALID, "sandbox is only for a session on the codex backend")
        if value not in _CODEX_SANDBOX_MODES:
            return refuse(INVALID, f"sandbox must be one of {', '.join(_CODEX_SANDBOX_MODES)}")
        configured = str(self.engine.config.codex.sandbox)
        if configured not in _CODEX_SANDBOX_MODES or (
            _CODEX_SANDBOX_MODES.index(value) > _CODEX_SANDBOX_MODES.index(configured)
        ):
            return refuse(INVALID, (
                f"sandbox {value!r} is less restrictive than codex.sandbox "
                f"({configured!r}): a session can only tighten the sandbox"
            ))
        return value

    def _unmetered(self, backend: str, model: str) -> bool:
        """Whether the spend of ``model`` on ``backend`` reads as $0: a Codex
        or Antigravity model without a price entry."""
        from nerve.agent.backends.codex.pricing import match_pricing

        config = self.engine.config
        table = {
            "codex": config.codex.pricing, "antigravity": config.antigravity.pricing,
        }.get(backend)
        return table is not None and match_pricing(model, table) is None

    async def _parent_arg(self, caller: dict, value: Any) -> str | None | ToolResult:
        if value in (None, ""):
            return caller["id"]
        if value == "none":
            return None
        if value in (caller["id"], caller.get("parent_session_id")):
            return value
        if await self._child(caller["id"], value) is not None:
            return value
        return refuse(INVALID, (
            "parent_session_id must be this session, 'none', the parent of this "
            "session, or a session that this session started"
        ))

    async def _new_session_id(self) -> str | None:
        db = self.engine.db
        for _ in range(5):
            session_id = str(uuid.uuid4())[:8]
            # The ID of a deleted session is not used again.
            if await db.closed_session_reason(session_id) is not None:
                continue
            if await db.get_session(session_id) is None:
                return session_id
        return None

    def _created(self, row: dict, send_id: int | None, status: str, **extra: Any) -> dict:
        spawn = spawn_limits_of(row)
        return {
            "session_id": row["id"],
            "send_id": send_id,
            "status": status,
            "title": row.get("title"),
            "backend": row.get("backend"),
            "model": row.get("model"),
            "cwd": row.get("cwd"),
            "parent_session_id": row.get("parent_session_id"),
            "budget_usd": spawn.get("budget_usd"),
            "turn_timeout_seconds": spawn.get("turn_timeout_seconds"),
            **extra,
        }

    async def create(self, ctx: ToolContext, args: dict) -> ToolResult:
        caller = await self._caller(ctx)
        if isinstance(caller, ToolResult):
            return caller
        spawn = self._spawn
        caller_id = caller["id"]
        depth = depth_of(caller) + 1
        if depth > spawn.max_depth:
            return refuse(NOT_ALLOWED, (
                "A session that another session started cannot start sessions "
                "(sessions.spawn.max_depth)"
            ))
        prompt = str(args.get("prompt") or "").strip()
        if not prompt:
            return refuse(INVALID, "The prompt is empty")
        key = args.get("idempotency_key")
        if key is not None and (not isinstance(key, str) or not IDEMPOTENCY_KEY.fullmatch(key)):
            return refuse(INVALID, "The idempotency_key must be 1 to 128 characters of A-Z, a-z, 0-9 and _.:-")
        if key is not None:
            repeated = await self._keyed(caller_id, key)
            if repeated is not None:
                return repeated
        title = " ".join(str(args.get("title") or "").split())[:TITLE_MAX_CHARS]
        parent = await self._parent_arg(caller, args.get("parent_session_id"))
        if isinstance(parent, ToolResult):
            return parent
        budget = self._budget_arg(args.get("budget_usd"))
        if isinstance(budget, ToolResult):
            return budget
        timeout = self._timeout_arg(args.get("turn_timeout_seconds"))
        if isinstance(timeout, ToolResult):
            return timeout
        try:
            options = await resolve_session_options(
                self.engine, backend=args.get("backend") or None,
                model=args.get("model") or None, effort=args.get("effort") or None,
                cwd=args.get("cwd") or caller.get("cwd") or None,
                source=SPAWNED_SOURCE, make_cwd=False,
            )
        except SessionOptionsError as e:
            return refuse(UNAVAILABLE if e.status == 503 else INVALID, str(e))
        sandbox = self._sandbox_arg(args.get("sandbox"), options.backend)
        if isinstance(sandbox, ToolResult):
            return sandbox
        wake = args.get("wake_on_done", False)
        if not isinstance(wake, bool):
            return refuse(INVALID, "wake_on_done must be true or false")
        if self._unmetered(options.backend, options.model):
            return refuse(INVALID, (
                f"The model {options.model!r} has no {options.backend}.pricing entry, "
                "so its spend cannot be metered against a budget. Pick a priced model"
            ))
        # The admission runs to its end when the caller is cancelled: a row
        # never stays without the task of its first turn.
        result = await asyncio.shield(self._admit_create(
            ctx, caller, prompt=prompt, key=key, title=title, parent=parent,
            budget=budget, timeout=timeout, options=options, sandbox=sandbox, depth=depth,
            wake=wake,
        ))
        return result

    async def _keyed(self, caller_id: str, key: str) -> ToolResult | None:
        """The answer to a repeated ``session_create`` key: the session of
        the first call, and the state of its first message."""
        rows = await self.engine.db.sessions_spawned_by(caller_id, idempotency_key=key, limit=1)
        if not rows:
            return None
        row = rows[0]
        deliveries = await self._deliveries(row["id"])
        first = deliveries[-1]["id"] if deliveries else None
        state = await self.state(row, first, with_answer=False)
        return json_result(self._created(row, first, state["status"], repeated=True))

    async def _admit_create(
        self, ctx: ToolContext, caller: dict, *, prompt: str, key: str | None,
        title: str, parent: str | None, budget: float, timeout: int, options: Any,
        sandbox: str | None, depth: int, wake: bool,
    ) -> ToolResult:
        engine = self.engine
        db = engine.db
        spawn = self._spawn
        caller_id = caller["id"]
        async with self._admission:
            if key is not None:
                repeated = await self._keyed(caller_id, key)
                if repeated is not None:
                    return repeated
            since = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
            created = len(await db.sessions_spawned_by(caller_id, since=since))
            if created >= spawn.max_created_per_caller_per_day:
                return refuse(LIMIT, (
                    f"This session started {created} sessions in the last 24 hours, "
                    "the most (sessions.spawn.max_created_per_caller_per_day)"
                ))
            refused = await self._admission_refusal(caller_id, budget)
            if refused is not None:
                return refused
            session_id = await self._new_session_id()
            if session_id is None:
                return refuse(UNAVAILABLE, "No session could be created")
            metadata = {
                **(options.metadata or {}),
                SPAWN_META: {
                    "budget_usd": budget,
                    "turn_timeout_seconds": timeout,
                    "caller_budget_usd": spawn.max_caller_budget_usd,
                    "depth": depth,
                },
            }
            if sandbox:
                metadata["codex_sandbox"] = sandbox
            # The new session has no MCP server or tool that its caller is
            # kept from.
            selection = selection_from_metadata(caller.get("metadata"))
            if selection:
                metadata[MCP_SELECTION_KEY] = selection.to_metadata()
            cause = ctx.cause_id
            self._admitting.add(session_id)
            try:
                return await self._create_and_dispatch(
                    caller, session_id, prompt=prompt, key=key, title=title,
                    parent=parent, timeout=timeout, options=options,
                    metadata=metadata, cause=cause, wake=wake,
                )
            finally:
                self._admitting.discard(session_id)

    async def _create_and_dispatch(
        self, caller: dict, session_id: str, *, prompt: str, key: str | None,
        title: str, parent: str | None, timeout: int, options: Any,
        metadata: dict, cause: str | None, wake: bool,
    ) -> ToolResult:
        """Create the row, write the delivery and start the turn, under the
        admission lock."""
        engine = self.engine
        db = engine.db
        caller_id = caller["id"]
        row = await engine.sessions.get_or_create(
            session_id, title=title or None, source=SPAWNED_SOURCE,
            metadata=metadata, backend=options.backend, model=options.model,
            cwd=options.cwd, actor=db.system_actor, cause=cause,
            origin=spawned_origin(session_origin(caller), caller_id, SESSION_CREATE, key),
            parent_session_id=parent,
        )
        note = await self.turn_note(row, caller_id)
        details: dict[str, Any] = {"by": caller_id}
        if key is not None:
            details[DETAIL_IDEMPOTENCY_KEY] = key
        if wake:
            details["wake_on_done"] = True
        delivery = await turn_delivery.log_delivery(
            engine, session_id, SESSION_SEND_DELIVERY,
            attribution=attribution_for(db.system_actor, cause), details=details,
        )
        if delivery is None:
            return refuse(UNAVAILABLE, (
                f"The session {session_id} was created, but its message could not "
                "be recorded, so it did not run"
            ))
        self._dispatch(
            session_id, caller_id, prompt, delivery,
            strict=False, timeout=timeout, note=note, wake=wake,
        )
        await broadcaster.broadcast("__global__", {
            "type": "session_created",
            "session_id": session_id,
            "parent_session_id": parent,
        })
        logger.info(
            "Session %s started session %s (%s, %s)",
            caller_id, session_id, options.backend, options.model,
        )
        return json_result(self._created(row, delivery, "running"))

    # ------------------------------------------------------------------ #
    #  State                                                              #
    # ------------------------------------------------------------------ #

    async def _deliveries(self, session_id: str) -> list[dict]:
        """The deliveries of the session, newest first."""
        return await self.engine.db.latest_session_events(
            session_id, event_type=SESSION_SEND_DELIVERY,
            limit=self._spawn.max_turns_per_session + 50,
        )

    async def _turn_of(self, session_id: str, delivery: int) -> dict | None:
        """The first turn record of the run of the message of ``delivery``
        (both records of that run name the delivery), or ``None``."""
        for record in await self.engine.db.session_events_after(
            delivery, event_type=TURN_EVENT, session_id=session_id,
            limit=_RECORDS_AFTER_A_SEND,
        ):
            details = record.get("details")
            if (
                isinstance(details, dict) and details.get("delivery") == delivery
                and is_run_of_a_message(details)
            ):
                return record
        return None

    async def _turn_end(self, session_id: str, turn: int) -> dict | None:
        for record in await self.engine.db.session_events_after(
            turn, event_type=TURN_EVENT, session_id=session_id,
            limit=turn_delivery.RECORDS_AFTER_A_DELIVERY,
        ):
            details = record.get("details")
            if isinstance(details, dict) and details.get("turn") == turn:
                return details
        return None

    async def _stop_of(self, session_id: str, send_id: int) -> dict | None:
        for event in await self.engine.db.session_events_after(
            send_id, event_type=TURN_STOPPED_EVENT, session_id=session_id, limit=20,
        ):
            details = event.get("details")
            if isinstance(details, dict) and details.get("send_id") == send_id:
                return details
        return None

    async def state(
        self, row: dict, send_id: int | None = None, *, answer: str = "final",
        offset: int = 0, max_chars: int = ANSWER_DEFAULT_CHARS, with_answer: bool = True,
    ) -> dict:
        """The state of a spawned session and of the turn of one of its
        messages (default: the newest)."""
        from nerve.agent.engine import TurnOutcome

        engine = self.engine
        db = engine.db
        session_id = row["id"]
        deliveries = await self._deliveries(session_id)
        if send_id is None:
            delivery = deliveries[0] if deliveries else None
        else:
            delivery = next((d for d in deliveries if d["id"] == send_id), None)
        latest = delivery is not None and delivery is (deliveries[0] if deliveries else None)
        spent = await db.get_session_effective_cost(session_id)
        state: dict[str, Any] = {
            "session_id": session_id,
            "send_id": delivery["id"] if delivery else None,
            "title": row.get("title"),
            "status": "done",
            "turns": len(deliveries),
            "spent_usd": round(spent, 4),
            "budget_usd": budget_of(row),
        }
        if delivery is None and session_id in self._admitting:
            state["status"] = "running"
            return state
        if delivery is None:
            if send_id is not None:
                state.update(status="failed", error_code=NOT_FOUND,
                             error=f"No message {send_id} in this session")
            return state
        status, error, code, message_id = "running", None, None, None
        record = await self._turn_of(session_id, delivery["id"])
        if record is None:
            task = self._tasks.get(session_id)
            waiting = (
                latest and session_id in self._admitting
            ) or (
                self._sends.get(session_id) == delivery["id"]
                and task is not None and not task.done()
            )
            if not waiting:
                status, error, code = "failed", NOT_STARTED, NOT_STARTED_CODE
        else:
            details = record.get("details") or {}
            if details.get("status") != RUNNING:
                # The run ended before it started.
                outcome = TurnOutcome(details.get("status") or "failed", details.get("error"))
                status = "done" if outcome.ok else "failed"
                error = None if outcome.ok else outcome.describe()
            else:
                message_id = details.get("message_id")
                end = await self._turn_end(session_id, record["id"])
                if end is not None:
                    outcome = TurnOutcome(end.get("status") or "failed", end.get("error"))
                    status = "done" if outcome.ok else "failed"
                    error = None if outcome.ok else outcome.describe()
                    if outcome.ok and latest and await self._continues(session_id, message_id):
                        status = "running"
        if status == "failed":
            stop = await self._stop_of(session_id, delivery["id"])
            if stop is not None:
                code, error = stop.get("error_code"), stop.get("error") or error
            elif error and CONTEXT_LOST in error:
                code = CONTEXT_LOST_CODE
            elif code is None:
                code = INTERRUPTED if error and error.startswith("turn interrupted") else TURN_FAILED
        if latest and status != "failed":
            question = await turn_delivery.open_question(db, session_id)
            if question is not None:
                status = "waiting_for_answer"
                state["question"] = question
        state["status"] = status
        if error is not None:
            state["error"] = turn_delivery.cut(error, ERROR_MAX_CHARS)[0]
            state["error_code"] = code
        if message_id is not None:
            # A person's messages after this turn's message and before the
            # caller's next one.
            system_id = db.system_actor.actor_id if db.system_actor else None
            count = 0
            for message in await db.messages_between(session_id, message_id, role="user"):
                if message.get("actor_id") == system_id:
                    break
                count += 1
            state["intervening_messages"] = count
        if with_answer and status != "running" and message_id is not None:
            text = await self._answer(session_id, message_id, answer)
            offset = max(0, offset)
            page = text[offset:offset + max_chars]
            state["answer"] = page
            state["answer_chars"] = len(text)
            state["answer_offset"] = offset
            if offset + len(page) < len(text):
                state["next_answer_offset"] = offset + len(page)
        return state

    async def _continues(self, session_id: str, message_id: int | None) -> bool:
        """Whether the runtime still works after the turn's end: background
        work runs, or a turn that the runtime started by itself runs before
        any later message."""
        if self.engine.has_live_background_tasks(session_id):
            return True
        if not self.engine.is_session_running(session_id) or message_id is None:
            return False
        return await self.engine.db.first_message_id_after(session_id, "user", message_id) is None

    async def _answer(self, session_id: str, message_id: int, mode: str) -> str:
        db = self.engine.db
        upper = await db.first_message_id_after(session_id, "user", message_id)
        messages = await db.messages_between(session_id, message_id, upper, role="assistant")
        return full_answer(messages) if mode == "full" else final_answer(messages)

    # ------------------------------------------------------------------ #
    #  session_send                                                       #
    # ------------------------------------------------------------------ #

    async def _context_lost(self, row: dict) -> bool:
        """Whether a new turn of the session would find no conversation to
        resume: no live client, and no stored conversation that the
        backend still has. A live client has the conversation."""
        engine = self.engine
        if engine.sessions.get_client(row["id"]) is not None:
            return False
        native = row.get("sdk_session_id")
        backend = engine._backends.get(row.get("backend") or "claude")
        if not native or backend is None:
            return True
        cwd = str(row.get("cwd") or engine.config.workspace)
        return not backend.validate_resume_target(native, cwd)

    async def _set_budget(self, row: dict, budget: float) -> dict:
        """Give the session a new budget, and return its row."""
        db = self.engine.db
        async with self.engine._metadata_lock(row["id"]):
            meta = metadata_of(await db.get_session(row["id"]) or row)
            limits = dict(spawn_limits(meta))
            limits["budget_usd"] = budget
            meta[SPAWN_META] = limits
            await db.update_session_metadata(row["id"], meta)
        logger.info("Spawned session %s: budget is now %s", row["id"], usd(budget))
        return await db.get_session(row["id"]) or row

    async def _keyed_send(self, row: dict, key: str) -> ToolResult | None:
        """The answer to a repeated ``session_send`` key of the session."""
        for delivery in await self._deliveries(row["id"]):
            details = delivery.get("details")
            if isinstance(details, dict) and details.get(DETAIL_IDEMPOTENCY_KEY) == key:
                state = await self.state(row, delivery["id"], with_answer=False)
                return json_result({
                    "session_id": row["id"], "send_id": delivery["id"],
                    "status": state["status"], "repeated": True,
                })
        return None

    async def send(self, ctx: ToolContext, args: dict) -> ToolResult:
        caller = await self._caller(ctx)
        if isinstance(caller, ToolResult):
            return caller
        caller_id = caller["id"]
        row = await self._child(caller_id, args.get("session_id"))
        if row is None:
            return refuse(NOT_FOUND, f"No session {args.get('session_id')!r} that this session started")
        message = str(args.get("message") or "").strip()
        if not message:
            return refuse(INVALID, "The message is empty")
        key = args.get("idempotency_key")
        if key is not None and (not isinstance(key, str) or not IDEMPOTENCY_KEY.fullmatch(key)):
            return refuse(INVALID, "The idempotency_key must be 1 to 128 characters of A-Z, a-z, 0-9 and _.:-")
        budget = None
        if args.get("budget_usd") is not None:
            budget = self._budget_arg(args["budget_usd"])
            if isinstance(budget, ToolResult):
                return budget
        wake = args.get("wake_on_done", False)
        if not isinstance(wake, bool):
            return refuse(INVALID, "wake_on_done must be true or false")
        return await asyncio.shield(self._admit_send(
            ctx, caller_id, row, message, key, budget, wake,
        ))

    async def _admit_send(
        self, ctx: ToolContext, caller_id: str, row: dict, message: str, key: str | None,
        new_budget: float | None, wake: bool,
    ) -> ToolResult:
        engine = self.engine
        db = engine.db
        spawn = self._spawn
        session_id = row["id"]
        async with self._admission:
            row = await db.get_session(session_id) or row
            if key is not None:
                repeated = await self._keyed_send(row, key)
                if repeated is not None:
                    return repeated
            if row.get("status") == "archived" or engine.sessions.closing_reason(session_id):
                return refuse(CLOSED, "The session is archived. A person can unarchive it in the web UI")
            if await self._busy(session_id):
                return refuse(BUSY, (
                    "The session has a turn that runs or waits. Wait for it with "
                    "session_wait, or stop it with session_stop"
                ))
            turns = len(await self._deliveries(session_id))
            if turns >= spawn.max_turns_per_session:
                return refuse(LIMIT, (
                    f"The session had {turns} turns, the most for one session "
                    "(sessions.spawn.max_turns_per_session)"
                ))
            spent = await db.get_session_effective_cost(session_id)
            budget = new_budget if new_budget is not None else budget_of(row)
            if budget is not None and spent >= budget:
                return refuse(BUDGET, (
                    f"The session spent {usd(spent)} of its budget of {usd(budget)}. "
                    "Send the message again with a larger budget_usd to go on"
                ))
            refused = await self._admission_refusal(
                caller_id, max(0.0, (budget or 0.0) - spent), child=session_id,
            )
            if refused is not None:
                return refused
            if await self._context_lost(row):
                return refuse(CONTEXT_LOST_CODE, CONTEXT_LOST)
            if new_budget is not None and new_budget != budget_of(row):
                row = await self._set_budget(row, new_budget)
            timeout = spawn_limits_of(row).get("turn_timeout_seconds")
            if not isinstance(timeout, int) or timeout <= 0:
                timeout = spawn.default_turn_timeout_seconds
            note = await self.turn_note(row, caller_id)
            details: dict[str, Any] = {"by": caller_id}
            if key is not None:
                details[DETAIL_IDEMPOTENCY_KEY] = key
            if wake:
                details["wake_on_done"] = True
            self._admitting.add(session_id)
            try:
                delivery = await turn_delivery.log_delivery(
                    engine, session_id, SESSION_SEND_DELIVERY,
                    attribution=attribution_for(db.system_actor, ctx.cause_id),
                    details=details,
                )
                if delivery is None:
                    return refuse(UNAVAILABLE, "The message could not be recorded, so it did not run")
                self._dispatch(
                    session_id, caller_id, message, delivery,
                    strict=True, timeout=timeout, note=note, wake=wake,
                )
            finally:
                self._admitting.discard(session_id)
        return json_result({"session_id": session_id, "send_id": delivery, "status": "running"})

    # ------------------------------------------------------------------ #
    #  session_wait                                                       #
    # ------------------------------------------------------------------ #

    async def wait(self, ctx: ToolContext, args: dict) -> ToolResult:
        caller = await self._caller(ctx)
        if isinstance(caller, ToolResult):
            return caller
        caller_id = caller["id"]
        ids = args.get("session_ids")
        if (
            not isinstance(ids, list) or not 1 <= len(ids) <= SESSION_IDS_MAX
            or not all(isinstance(i, str) and i for i in ids)
        ):
            return refuse(INVALID, f"session_ids must be a list of 1 to {SESSION_IDS_MAX} session IDs")
        ids = list(dict.fromkeys(ids))
        rows: dict[str, dict] = {}
        for session_id in ids:
            row = await self._child(caller_id, session_id)
            if row is None:
                return refuse(NOT_FOUND, f"No session {session_id!r} that this session started")
            rows[session_id] = row
        send_id = args.get("send_id")
        offset = args.get("answer_offset") or 0
        if (send_id is not None or offset) and len(ids) != 1:
            return refuse(INVALID, "send_id and answer_offset are for a wait on one session")
        if send_id is not None:
            if isinstance(send_id, bool) or not isinstance(send_id, int) or send_id not in {
                d["id"] for d in await self._deliveries(ids[0])
            }:
                return refuse(NOT_FOUND, f"No message {send_id!r} in the session {ids[0]}")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            return refuse(INVALID, "answer_offset must be a whole number of 0 or more")
        seconds = args.get("wait_seconds")
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not (
            math.isfinite(seconds) and seconds >= 0
        ):
            return refuse(INVALID, "wait_seconds must be a number of 0 or more")
        until = args.get("until") or "all"
        if until not in ("all", "any"):
            return refuse(INVALID, "until must be 'all' or 'any'")
        answer = args.get("answer") or "final"
        if answer not in ("final", "full"):
            return refuse(INVALID, "answer must be 'final' or 'full'")
        max_chars = args.get("max_answer_chars") or ANSWER_DEFAULT_CHARS
        if isinstance(max_chars, bool) or not isinstance(max_chars, int) or max_chars < 1:
            return refuse(INVALID, "max_answer_chars must be a whole number above 0")
        max_chars = min(max_chars, ANSWER_MAX_CHARS)

        ceiling = self._wait_ceiling(caller)
        applied = min(float(seconds), float(ceiling))
        result: dict[str, Any] = {"wait_seconds": applied}
        if seconds > ceiling:
            result["wait_clamped"] = (
                f"{seconds:g} s is above the most of {ceiling} s for one call "
                "(sessions.spawn.max_wait_seconds, and below the runtime's limit "
                "for one tool call). Call again to wait longer"
            )
        # The runtime is silent while the call waits: not hung.
        with interactive.waiting_tool_call(caller_id):
            waited, timed_out, skipped = await self._wait_for(ids, send_id, applied, until)
        states = []
        for session_id in ids:
            row = await self.engine.db.get_session(session_id) or rows[session_id]
            state = await self.state(
                row, send_id, answer=answer, offset=offset, max_chars=max_chars,
            )
            if state["status"] != "running":
                # The caller has the end of this turn: no wake-up for it.
                self._read(caller_id, state.get("send_id"))
            states.append(state)
        result.update(waited_seconds=round(waited, 1), timed_out=timed_out, sessions=states)
        if skipped:
            result["wait_skipped"] = skipped
        return json_result(result)

    async def _running_send(self, session_id: str, send_id: int | None) -> bool:
        row = await self.engine.db.get_session(session_id)
        if row is None:
            return False
        state = await self.state(row, send_id, with_answer=False)
        return state["status"] == "running"

    def _starved(self, pending: list[str]) -> str | None:
        """Why a blocking wait would hold a slot that the turns it waits for
        need, or ``None``. The waiting turn holds one of the engine's
        ``agent.max_concurrent`` slots; a turn that has not started needs
        another one."""
        if self.engine.free_turn_slots() > 0:
            return None
        for session_id in pending:
            task = self._tasks.get(session_id)
            if task is not None and not task.done() and not self.engine.is_session_running(session_id):
                return (
                    "No free turn slot (agent.max_concurrent): the turns that this "
                    "call waits for cannot start while this turn waits. End this "
                    "turn and read the sessions later"
                )
        return None

    async def _wait_for(
        self, ids: list[str], send_id: int | None, seconds: float, until: str,
    ) -> tuple[float, bool, str | None]:
        """Wait at most ``seconds`` until all (or any) of the sessions has no
        running turn. Returns how long it waited, whether sessions still run
        at the end, and why it did not wait, if so."""
        loop = asyncio.get_running_loop()
        started = loop.time()
        deadline = started + seconds
        wake = asyncio.Event()
        watched = set(ids)

        def _on_running(session_id: str, _running: bool) -> None:
            if session_id in watched:
                wake.set()

        self.engine.sessions.add_running_listener(_on_running)
        for session_id in ids:
            task = self._tasks.get(session_id)
            if task is not None:
                task.add_done_callback(lambda _task: wake.set())
        try:
            while True:
                # Cleared before the check: a turn that ends during the check
                # wakes the wait below.
                wake.clear()
                pending = [sid for sid in ids if await self._running_send(sid, send_id)]
                if not pending or (until == "any" and len(pending) < len(ids)):
                    return loop.time() - started, False, None
                now = loop.time()
                if now >= deadline:
                    return now - started, True, None
                skipped = self._starved(pending)
                if skipped:
                    return now - started, True, skipped
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(wake.wait(), min(_POLL_SECONDS, deadline - now))
        finally:
            self.engine.sessions.remove_running_listener(_on_running)

    # ------------------------------------------------------------------ #
    #  session_stop                                                       #
    # ------------------------------------------------------------------ #

    async def stop(self, ctx: ToolContext, args: dict) -> ToolResult:
        caller = await self._caller(ctx)
        if isinstance(caller, ToolResult):
            return caller
        caller_id = caller["id"]
        row = await self._child(caller_id, args.get("session_id"))
        if row is None:
            return refuse(NOT_FOUND, f"No session {args.get('session_id')!r} that this session started")
        session_id = row["id"]
        deliveries = await self._deliveries(session_id)
        latest = deliveries[0]["id"] if deliveries else None
        send_id = args.get("send_id")
        if send_id is not None and send_id not in {d["id"] for d in deliveries}:
            return refuse(NOT_FOUND, f"No message {send_id!r} in the session {session_id}")
        reason = " ".join(str(args.get("reason") or "").split())[:500]
        stopped = False
        if (send_id is None or send_id == latest) and latest is not None and self._turn_busy(session_id):
            error = "stopped by the caller" + (f": {reason}" if reason else "")
            await self._record_stop(session_id, caller_id, latest, STOPPED, error)
            task = self._tasks.get(session_id)
            if task is not None and await self._turn_of(session_id, latest) is None:
                # The turn has not started: its message leaves the queue.
                task.cancel()
            else:
                await self.engine.stop_all(session_id, attribution=self._attribution(caller_id))
            stopped = True
            await self._settle(session_id)
        state = await self.state(
            await self.engine.db.get_session(session_id) or row, send_id, with_answer=False,
        )
        state["stopped"] = stopped
        return json_result(state)

    async def _settle(self, session_id: str) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _STOP_SETTLE_SECONDS
        while self._turn_busy(session_id) and loop.time() < deadline:
            await asyncio.sleep(0.1)

    # ------------------------------------------------------------------ #
    #  session_list                                                       #
    # ------------------------------------------------------------------ #

    async def list(self, ctx: ToolContext, args: dict) -> ToolResult:
        caller = await self._caller(ctx)
        if isinstance(caller, ToolResult):
            return caller
        caller_id = caller["id"]
        wanted = args.get("status") or "all"
        if wanted not in ("all", "running", "waiting_for_answer", "done", "failed"):
            return refuse(INVALID, "status must be all, running, waiting_for_answer, done or failed")
        limit = args.get("limit") or LIST_DEFAULT
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            return refuse(INVALID, "limit must be a whole number above 0")
        limit = min(limit, LIST_MAX)
        rows = await self.engine.db.sessions_spawned_by(caller_id)
        sessions = []
        for row in rows:
            state = await self.state(row, with_answer=False)
            if wanted != "all" and state["status"] != wanted:
                continue
            entry = {
                key: state[key]
                for key in ("session_id", "send_id", "title", "status", "turns",
                            "spent_usd", "budget_usd", "error_code")
                if key in state
            }
            entry.update(
                backend=row.get("backend"), model=row.get("model"),
                created_at=row.get("created_at"), archived=row.get("status") == "archived",
            )
            sessions.append(entry)
            if len(sessions) >= limit:
                break
        spent, held = await self._caller_spend(caller_id)
        return json_result({
            "sessions": sessions,
            "started_sessions": len(rows),
            "spent_usd": round(spent, 4),
            "held_usd": round(held, 4),
            "total_budget_usd": self._spawn.max_caller_budget_usd,
        })

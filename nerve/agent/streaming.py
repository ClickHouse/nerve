"""Streaming bridge — routes SDK async messages to WebSocket and Telegram.

Broadcasts tokens, tool calls, thinking, and completion events to all
connected interfaces for a given session. Buffers events during active
runs for replay on client reconnect. Buffers are bounded to prevent
unbounded memory growth on long-running sessions.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Coroutine

logger = logging.getLogger(__name__)

# Type for broadcast callback: async fn(session_id, message_dict)
BroadcastCallback = Callable[[str, dict[str, Any]], Coroutine[Any, Any, None]]

# Default max events per session buffer
MAX_BUFFER_SIZE = 10_000


@dataclass
class StreamEvent:
    """A single streaming event."""
    type: str  # "token", "thinking", "tool_use", "tool_result", "done", "error"
    session_id: str
    content: Any = None
    tool: str | None = None
    tool_input: dict | None = None


@dataclass(frozen=True)
class TurnListener:
    """A listener of one run (``AgentEngine.run(listener=...)``): it gets
    the session's events only while that run holds the session's run lock."""
    listener_id: str
    callback: BroadcastCallback


class StreamBroadcaster:
    """Manages broadcast callbacks for streaming agent responses.

    Multiple interfaces (WebSocket clients, Telegram) can register callbacks
    for a session. All registered callbacks receive every streaming event.
    Also buffers events during active runs for replay on reconnect.

    Buffers are bounded: when a session exceeds max_buffer_size events,
    the oldest events are dropped to keep memory usage predictable.
    """

    def __init__(self, max_buffer_size: int = MAX_BUFFER_SIZE):
        # session_id -> list of (callback_id, callback)
        self._listeners: dict[str, list[tuple[str, BroadcastCallback]]] = {}
        self._lock = asyncio.Lock()
        # Per-session event buffer for reconnect replay
        self._session_buffers: dict[str, list[dict[str, Any]]] = {}
        self._max_buffer_size = max_buffer_size
        # Per-session "turn is in flight" flag.  Set by mark_turn_open()
        # at the start of a run, cleared automatically when broadcast()
        # ships a terminal event ("done", "stopped", "error").  Used by
        # the engine's run() finally as a backstop: if the flag is still
        # set after _run_inner exits, no terminal event was sent (post-
        # stream exception, hung CLI cancelled externally, etc.) and we
        # need to ship a synthetic "done" so the frontend exits its
        # streaming UI state.  Without this, the chat detail stays on
        # "thinking..." forever even though the server has cleared
        # is_running and the session card has dropped out of the
        # "Running" sidebar group.
        self._open_turns: set[str] = set()

    async def register(self, session_id: str, callback_id: str, callback: BroadcastCallback) -> None:
        """Register a broadcast listener for a session."""
        async with self._lock:
            if session_id not in self._listeners:
                self._listeners[session_id] = []
            self._listeners[session_id].append((callback_id, callback))
            logger.debug("Registered listener %s for session %s", callback_id, session_id)

    async def unregister(self, session_id: str, callback_id: str) -> None:
        """Remove a broadcast listener."""
        async with self._lock:
            if session_id in self._listeners:
                self._listeners[session_id] = [
                    (cid, cb) for cid, cb in self._listeners[session_id]
                    if cid != callback_id
                ]
                if not self._listeners[session_id]:
                    del self._listeners[session_id]

    def add_listener(self, session_id: str, listener: TurnListener) -> None:
        """:meth:`register` with no await, so no cancel can come in between."""
        self._listeners.setdefault(session_id, []).append(
            (listener.listener_id, listener.callback),
        )

    def remove_listener(self, session_id: str, listener: TurnListener) -> None:
        """Remove what :meth:`add_listener` added, with no await. Other
        listeners with the same ID stay."""
        listeners = self._listeners.get(session_id)
        if listeners is None:
            return
        entry = (listener.listener_id, listener.callback)
        if entry in listeners:
            listeners.remove(entry)
        if not listeners:
            del self._listeners[session_id]

    async def broadcast(
        self, session_id: str, message: dict[str, Any],
        exclude: str | None = None, *, buffer: bool = True,
    ) -> None:
        """Send a message to all listeners of a session. Also buffers if active.

        ``exclude`` skips the listener with that callback id — used to echo an
        event to every client except the one that originated it (and already
        rendered it optimistically).

        ``buffer=False`` keeps the message out of the turn replay buffer:
        state snapshots (agent roster, queue) that a reconnecting client gets
        from ``session_status`` instead, and that would only crowd the turn's
        events out of the bounded buffer.
        """
        # Terminal events close the open-turn flag so the engine's
        # backstop in run() knows no synthetic "done" is needed.
        if message.get("type") in ("done", "stopped", "error"):
            self._open_turns.discard(session_id)

        # Buffer events during active streaming
        if buffer and session_id in self._session_buffers:
            buf = self._session_buffers[session_id]
            buf.append(message)
            # Enforce buffer limit — drop oldest events
            if len(buf) > self._max_buffer_size:
                self._session_buffers[session_id] = buf[-self._max_buffer_size:]

        async with self._lock:
            listeners = list(self._listeners.get(session_id, []))

        for callback_id, callback in listeners:
            if callback_id == exclude:
                continue
            try:
                await callback(session_id, message)
            except Exception as e:
                logger.warning("Broadcast to %s failed: %s", callback_id, e)

    def has_listeners(self, channel: str) -> bool:
        """Whether any listener is registered on ``channel`` (a session id,
        ``__global__``, or a per-agent channel). Lets producers skip building
        messages nobody would receive."""
        return bool(self._listeners.get(channel))

    # --- Turn tracking (engine backstop) ---

    def mark_turn_open(self, session_id: str) -> None:
        """Mark a turn as in flight. Cleared when a terminal event is
        broadcast (done/stopped/error) or via clear_turn_open()."""
        self._open_turns.add(session_id)

    def is_turn_open(self, session_id: str) -> bool:
        """Whether a turn is in flight (no terminal event sent yet)."""
        return session_id in self._open_turns

    def clear_turn_open(self, session_id: str) -> None:
        """Force-clear the open-turn flag without broadcasting."""
        self._open_turns.discard(session_id)

    # --- Buffering for reconnect replay ---

    def start_buffering(self, session_id: str) -> None:
        """Start buffering events for a session (call at run start)."""
        self._session_buffers[session_id] = []

    def stop_buffering(self, session_id: str) -> list[dict[str, Any]]:
        """Stop buffering and return accumulated events."""
        return self._session_buffers.pop(session_id, [])

    def get_buffer(self, session_id: str) -> list[dict[str, Any]]:
        """Get buffered events for a running session (for replay)."""
        return list(self._session_buffers.get(session_id, []))

    def is_buffering(self, session_id: str) -> bool:
        """Check if a session is currently buffering (i.e., running)."""
        return session_id in self._session_buffers

    def get_buffer_stats(self) -> dict[str, int]:
        """Return {session_id: event_count} for all active buffers."""
        return {sid: len(buf) for sid, buf in self._session_buffers.items()}

    # --- Typed broadcast helpers ---

    async def broadcast_token(self, session_id: str, text: str, parent_tool_use_id: str | None = None) -> None:
        msg: dict[str, Any] = {"type": "token", "session_id": session_id, "content": text}
        if parent_tool_use_id:
            msg["parent_tool_use_id"] = parent_tool_use_id
        await self.broadcast(session_id, msg)

    async def broadcast_thinking(self, session_id: str, text: str, parent_tool_use_id: str | None = None) -> None:
        msg: dict[str, Any] = {"type": "thinking", "session_id": session_id, "content": text}
        if parent_tool_use_id:
            msg["parent_tool_use_id"] = parent_tool_use_id
        await self.broadcast(session_id, msg)

    async def broadcast_tool_use(
        self, session_id: str, tool_name: str, tool_input: dict,
        tool_use_id: str | None = None, parent_tool_use_id: str | None = None,
        mcp_app: dict[str, str] | None = None,
    ) -> None:
        """``mcp_app`` (``{"server", "tool", "resource_uri"}``) names the MCP
        App the call opens, when its tool is linked to one (nerve/mcp_apps.py)."""
        msg: dict[str, Any] = {
            "type": "tool_use",
            "session_id": session_id,
            "tool": tool_name,
            "input": tool_input,
            "tool_use_id": tool_use_id,
        }
        if parent_tool_use_id:
            msg["parent_tool_use_id"] = parent_tool_use_id
        if mcp_app:
            msg["mcp_app"] = mcp_app
        await self.broadcast(session_id, msg)

    async def broadcast_tool_result(
        self, session_id: str, result: str, tool_use_id: str | None = None,
        is_error: bool = False, parent_tool_use_id: str | None = None,
        mcp_app_result: dict[str, Any] | None = None,
    ) -> None:
        """``mcp_app_result`` is the result as an MCP ``CallToolResult``, for
        a call that opened an MCP App."""
        msg: dict[str, Any] = {
            "type": "tool_result",
            "session_id": session_id,
            "tool_use_id": tool_use_id,
            "result": result,
            "is_error": is_error,
        }
        if parent_tool_use_id:
            msg["parent_tool_use_id"] = parent_tool_use_id
        if mcp_app_result is not None:
            msg["mcp_app_result"] = mcp_app_result
        await self.broadcast(session_id, msg)

    async def broadcast_tool_output(
        self, session_id: str, content: str,
        tool_use_id: str | None = None,
        parent_tool_use_id: str | None = None,
    ) -> None:
        msg: dict[str, Any] = {
            "type": "tool_output",
            "session_id": session_id,
            "tool_use_id": tool_use_id,
            "content": content,
        }
        if parent_tool_use_id:
            msg["parent_tool_use_id"] = parent_tool_use_id
        await self.broadcast(session_id, msg)

    async def broadcast_done(
        self,
        session_id: str,
        usage: dict[str, Any] | None = None,
        max_context_tokens: int | None = None,
        num_turns: int | None = None,
        context_tokens: int | None = None,
        session_cost_usd: float | None = None,
        agents_cost_base: float | None = None,
    ) -> None:
        msg: dict[str, Any] = {"type": "done", "session_id": session_id}
        if usage is not None:
            msg["usage"] = usage
        if max_context_tokens is not None:
            msg["max_context_tokens"] = max_context_tokens
        if num_turns is not None:
            msg["num_turns"] = num_turns
        # The last model call's context, the session's new billed total and
        # the agents' cost it already covers (see broadcast_usage_update).
        if context_tokens is not None:
            msg["context_tokens"] = context_tokens
        if session_cost_usd is not None:
            msg["session_cost_usd"] = session_cost_usd
        if agents_cost_base is not None:
            msg["agents_cost_base"] = agents_cost_base
        await self.broadcast(session_id, msg)

    async def broadcast_usage_update(self, session_id: str, live: dict[str, Any]) -> None:
        """The running turn's usage and cost estimate, once per model call
        start and end (engine ``_on_call_usage``). A state snapshot: kept
        out of the replay buffer, ``session_status.live_usage`` carries the
        latest one to a client that connects."""
        await self.broadcast(
            session_id, {"type": "usage_update", "session_id": session_id, **live},
            buffer=False,
        )

    async def broadcast_plan_update(self, session_id: str, content: str) -> None:
        await self.broadcast(session_id, {"type": "plan_update", "session_id": session_id, "content": content})

    async def broadcast_backend_status(
        self, session_id: str, subtype: str, data: dict[str, Any],
    ) -> None:
        await self.broadcast(session_id, {
            "type": "backend_status",
            "session_id": session_id,
            "subtype": subtype,
            "data": data,
        })

    async def broadcast_wakeup(self, session_id: str) -> None:
        """Mark the start of a turn fired by a self-scheduled ScheduleWakeup."""
        await self.broadcast(session_id, {"type": "wakeup", "session_id": session_id})

    async def broadcast_model_changed(
        self,
        session_id: str,
        from_model: str,
        to_model: str,
        downgrade: bool = False,
    ) -> None:
        """The model serving this session changed (e.g. a silent API
        downgrade to a fallback tier, or the later recovery back to the
        configured model). ``downgrade`` is True when the new model moved
        *away* from the session's configured model."""
        await self.broadcast(session_id, {
            "type": "model_changed",
            "session_id": session_id,
            "from_model": from_model,
            "to_model": to_model,
            "downgrade": downgrade,
        })

    async def broadcast_interaction(self, session_id: str, interaction_type: str, interaction_id: str, tool_name: str, tool_input: dict) -> None:
        await self.broadcast(session_id, {
            "type": "interaction",
            "session_id": session_id,
            "interaction_id": interaction_id,
            "interaction_type": interaction_type,
            "tool_name": tool_name,
            "tool_input": tool_input,
        })

    async def broadcast_workflow_progress(
        self,
        session_id: str,
        tool_use_id: str,
        workflow: dict[str, Any],
    ) -> None:
        """Broadcast a dynamic-workflow progress snapshot.

        ``workflow`` is the normalized progress tree (phases + agents +
        totals + status) parsed from the CLI's ``task_progress``
        ``workflow_progress`` payload. The UI renders it in a dedicated
        side-panel tab keyed by ``tool_use_id`` (the Workflow tool call).
        """
        await self.broadcast(session_id, {
            "type": "workflow_progress",
            "session_id": session_id,
            "tool_use_id": tool_use_id,
            "workflow": workflow,
        })

    async def broadcast_task_event(self, task: dict[str, Any], event: str) -> None:
        """A task row changed: ``created``/``updated``/``moved``/``done``,
        or ``commented``/``comment_deleted``.

        Fanned out on ``__global__`` rather than a session channel because
        the task board is a global view: a card has to move whether the
        mutation came from the HTTP API, another browser tab, or the agent
        working in some unrelated session. ``session_id`` is None for the
        same reason — the frontend drops view-scoped events addressed to a
        session the client isn't looking at, and this one is for everyone.

        The whole row travels with the event so a client can upsert it
        without a follow-up fetch (same shape as ``workflow_run_update``).
        """
        await self.broadcast("__global__", {
            "type": "task_updated",
            "session_id": None,
            "event": event,
            "task": task,
        })

    async def broadcast_error(self, session_id: str, error: str) -> None:
        await self.broadcast(session_id, {"type": "error", "session_id": session_id, "error": error})

    async def broadcast_file_changed(
        self,
        session_id: str,
        path: str,
        operation: str,
        tool_use_id: str,
    ) -> None:
        await self.broadcast(session_id, {
            "type": "file_changed",
            "session_id": session_id,
            "path": path,
            "operation": operation,
            "tool_use_id": tool_use_id,
        })


# Global broadcaster instance
broadcaster = StreamBroadcaster()


async def emit_task_event(task: dict[str, Any] | None, event: str) -> None:
    """Best-effort task broadcast — never let the UI break a mutation.

    Every task write site calls this, including ones that run with no
    websocket listeners at all (CLI, cron, tests). A broadcast failure is
    a cosmetic problem — a stale card until the next refresh — so it is
    logged at debug and swallowed rather than propagated into the write.
    """
    if not task:
        return
    try:
        await broadcaster.broadcast_task_event(task, event)
    except Exception:  # noqa: BLE001
        logger.debug("task event broadcast failed", exc_info=True)

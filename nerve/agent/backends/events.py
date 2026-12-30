"""Normalized agent events — the engine↔backend boundary vocabulary.

Every backend translates its native stream into these types; the engine
consumes ONLY these. No ``claude_agent_sdk`` or Codex protocol types may
cross this boundary (see docs/plans/codex-backend.md §1/§4).

Design notes:

* One native message may translate into several events (a multi-block
  Claude ``AssistantMessage`` yields one event per block).
* ``TurnCompleted`` is the terminal event of every turn — including
  interrupted and failed turns — so the engine's turn loop has exactly
  one exit shape.
* ``NormalizedUsage.to_anthropic_shape()`` defines the usage-dict
  contract for everything downstream of the engine (DB usage rows, the
  ``done`` broadcast the web UI reads, the cache-TTL split). The Claude
  backend passes its native dict through untouched (it already IS this
  shape); Codex maps its camelCase breakdown into it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal


@dataclass
class NormalizedUsage:
    """Backend-neutral token usage for a single turn.

    ``raw`` retains the backend-native payload for diagnostics (persisted
    inside the anthropic-shaped dict under ``_raw`` when it differs).
    """

    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_creation_tokens: int = 0
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_anthropic(cls, usage: dict[str, Any]) -> "NormalizedUsage":
        """Build from an Anthropic-shaped usage dict (Claude backend)."""
        return cls(
            input_tokens=int(usage.get("input_tokens") or 0),
            output_tokens=int(usage.get("output_tokens") or 0),
            cache_read_tokens=int(usage.get("cache_read_input_tokens") or 0),
            cache_creation_tokens=int(usage.get("cache_creation_input_tokens") or 0),
            raw=usage,
        )

    def to_anthropic_shape(self) -> dict[str, Any]:
        """The engine-facing usage dict.

        For the Claude backend ``raw`` is already Anthropic-shaped and is
        returned untouched — preserving nested fields the cache-TTL split
        reads (``cache_creation.ephemeral_*``) byte-for-byte. For other
        backends the canonical keys are synthesized and the native payload
        is kept under ``_raw``.
        """
        if "input_tokens" in self.raw:
            return self.raw
        shaped: dict[str, Any] = {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_input_tokens": self.cache_read_tokens,
            "cache_creation_input_tokens": self.cache_creation_tokens,
        }
        if self.raw:
            shaped["_raw"] = self.raw
        return shaped


@dataclass
class TextDelta:
    """Streamed assistant text."""

    text: str
    parent_tool_use_id: str | None = None


@dataclass
class ThinkingDelta:
    """Streamed reasoning/thinking text."""

    text: str
    parent_tool_use_id: str | None = None


@dataclass
class ToolUse:
    """The agent invoked a tool."""

    tool_use_id: str | None
    name: str
    input: dict[str, Any]
    parent_tool_use_id: str | None = None


@dataclass
class ToolResult:
    """A tool finished; ``content`` mirrors the SDK's content shape
    (string, list of content blocks, or None).

    ``structured`` is the tool's structured output when the backend has one
    (Claude: ``UserMessage.tool_use_result``, set only when the message
    carried exactly one tool result). For the Agent tool it is the launch
    receipt (``status``, ``agentId``, ``outputFile``) or the foreground
    completion (``content``, ``totalTokens``, ``totalToolUseCount``).

    ``rejected`` is true when the person stopped or refused the call
    (Claude: the CLI's ``tool_use_result`` is its rejection notice).
    ``content`` is then the runtime's notice to the model, not a result of
    the tool.
    """

    tool_use_id: str | None
    content: Any
    is_error: bool = False
    parent_tool_use_id: str | None = None
    structured: dict[str, Any] | None = None
    rejected: bool = False


@dataclass
class ToolOutputDelta:
    """Live output from a long-running command/tool before completion."""

    tool_use_id: str | None
    content: str
    parent_tool_use_id: str | None = None


@dataclass
class SubagentStarted:
    """A backend-native sub-agent began (Claude Task or Codex collab item).

    ``parent_tool_use_id`` is set for a nested spawn (an agent launched by
    another agent); ``None`` when the orchestrator spawned it.
    """

    tool_use_id: str
    subagent_type: str
    description: str
    model: str | None = None
    parent_tool_use_id: str | None = None


@dataclass
class SubagentUsage:
    """Token usage of one sidechain (sub-agent) model call.

    One per sidechain assistant message that carries usage. The same
    ``message_id`` can repeat across frames of one call (output tokens grow),
    so consumers keep the last frame per id. Always routed to the agent
    registry, never into the parent turn.
    """

    parent_tool_use_id: str
    message_id: str | None
    model: str | None
    usage: dict[str, Any]
    # The call's cost when the backend prices it itself (Codex: its pricing
    # table). ``None``: the registry estimates it from ``usage``.
    cost_usd: float | None = None


@dataclass
class ContextObserved:
    """The context use of the orchestrator after one model call of the
    running turn: ``tokens`` is that call's input, ``max_tokens`` the model's
    context window (``None`` when unknown). The context meter shows it before
    the turn ends."""

    tokens: int
    max_tokens: int | None = None


# The model name on a message that the Claude CLI wrote itself (the text of
# an API error, for one). No model answered it, so it is no observation of
# the serving model.
SYNTHETIC_MODEL = "<synthetic>"


@dataclass
class CallUsage:
    """Token usage of one main-chain model call, as it becomes known mid-turn.

    Claude, with partial messages on: once at the call's ``message_start``
    (input, cache read and cache write exact; output the start value,
    ``final=False``) and once at its ``message_delta`` (the call's final
    usage, ``final=True``). With partial messages off: from the call's
    frames, ``final=False`` only (frames carry the start value of output).
    A later event for the same ``message_id`` replaces the earlier one.
    Feeds the live cost estimate (``usage_update``); the billed cost still
    comes from :class:`TurnCompleted`.
    """

    message_id: str | None
    model: str | None
    usage: dict[str, Any]
    final: bool = False


@dataclass
class ModelObserved:
    """The serving model was observed/changed mid-stream.

    Claude: ``AssistantMessage.model`` on main-agent messages, except the
    CLI's own (``SYNTHETIC_MODEL``).
    Codex: resolved thread model at turn start + ``model/rerouted``.
    Feeds ``st.last_model`` / serving-model change detection.
    """

    model: str


# The SystemEvent subtype that marks a compacted conversation (the name of
# Claude's own frame).
COMPACT_BOUNDARY = "compact_boundary"


@dataclass
class SystemEvent:
    """Backend system/meta message passthrough.

    Claude: ``SystemMessage`` subtypes (init, task_* lifecycle chips,
    workflow progress). Codex: plan deltas (``codex_plan``), retryable
    errors (``codex_error``), rate-limit updates. The engine routes by
    ``subtype``; unknown subtypes are informational only.
    """

    subtype: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class SteerDelivered:
    """The model read a message that went into the running turn
    (``AgentClient.steer``). It comes at the point of the stream where the
    message is in the conversation.

    ``retracted_text``: reply text that was streamed before this point and
    that is not in the conversation. Codex stops the answer that it is
    writing when a steered message arrives, and writes a new one. The
    engine and the UI remove this text from the end of the streamed reply.
    """

    client_msg_id: str
    retracted_text: str = ""


TurnStatus = Literal["completed", "interrupted", "failed"]


@dataclass
class TurnCompleted:
    """Terminal event of a turn — always emitted exactly once per turn.

    ``total_cost_usd`` semantics depend on the backend's
    ``cost_is_cumulative`` capability: Claude reports a cumulative figure
    (the engine diffs it); Codex reports THIS turn's nullable billed
    cost plus a separate basis/API-equivalent estimate when applicable.
    """

    native_session_id: str | None = None
    native_turn_id: str | None = None
    model: str | None = None
    usage: NormalizedUsage | None = None
    total_cost_usd: float | None = None
    cost_basis: str = "unknown"
    estimated_cost_usd: float | None = None
    duration_ms: int | None = None
    duration_api_ms: int | None = None
    num_turns: int | None = None
    context_window: int | None = None
    # Input tokens of the turn's last model call, when the backend knows them.
    # Without it, the context bar divides the turn's input by ``num_turns``.
    context_tokens: int | None = None
    status: TurnStatus = "completed"
    error: str | None = None


AgentEvent = (
    TextDelta
    | ThinkingDelta
    | ToolUse
    | ToolResult
    | ToolOutputDelta
    | SubagentStarted
    | SubagentUsage
    | CallUsage
    | ContextObserved
    | ModelObserved
    | SystemEvent
    | SteerDelivered
    | TurnCompleted
)

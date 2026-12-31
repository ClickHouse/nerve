"""Models of the WebSocket events that clients read ("Server → Client" in docs/api.md).

Nerve builds an event as a dict and does not use these models.
scripts/write_openapi.py writes them into docs/openapi.json, and
tests/conftest.py checks that each event that Nerve sends fits its model. An
event without a model is not in ``LiveEvent``. A field with ``MISSING`` is not
in each event.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import MISSING, BaseModel, BeforeValidator, Field, StrictBool, TypeAdapter

from nerve.agent.agents.model import AgentKind, AgentStatus, Attention, EndReason
from nerve.gateway.routes.tasks import Task

# Literal[True] alone also takes 1, because 1 == True.
OnlyTrue = Annotated[Literal[True], BeforeValidator(TypeAdapter(StrictBool).validate_python)]


class QueueEntryView(BaseModel):
    """A message that waits for the end of the running turn."""

    queue_id: str
    client_msg_id: str | None
    preview: str
    source: str
    internal: bool
    actor_id: str | None
    created_at: str


class SteeringEntryView(BaseModel):
    """A message that went into the running turn and that the model did not read yet."""

    client_msg_id: str
    preview: str
    source: str
    actor_id: str | None
    created_at: str


class QueueRemoval(BaseModel):
    queue_id: str | None
    client_msg_id: str | None
    reason: Literal["started", "cancelled", "duplicate", "refused"]


class AgentModelChange(BaseModel):
    from_: str = Field(alias="from")
    to: str
    at: str


class AgentControls(BaseModel):
    stop: bool
    transcript: bool
    output: bool
    message: bool


class AgentView(BaseModel):
    """A sub-agent or background task of a session."""

    id: str
    session_id: str
    backend: Literal["claude", "codex", "antigravity"]
    kind: AgentKind
    task_id: str | None
    task_type: str | None
    spawn_tool_use_id: str | None
    parent_agent_id: str | None
    depth: int
    name: str | None
    label: str
    description: str
    agent_type: str | None
    command: str | None
    background: bool
    ambient: bool
    status: AgentStatus
    end_reason: EndReason | None
    error: str | None
    attention: Attention | None
    activity: str | None
    summary: str | None
    result_preview: str | None
    requested_model: str | None
    model: str | None
    model_changed: AgentModelChange | None
    tokens: int
    tool_uses: int
    cost_usd: float
    runs: int
    created_at: str
    started_at: str | None
    run_started_at: str | None
    last_activity_at: str | None
    ended_at: str | None
    stop_requested_at: str | None
    stopped_by_actor_id: str | None
    resumable: bool
    controls: AgentControls
    workflow: dict[str, Any] | None = Field(
        description="The progress tree of the runtime, only with the kind workflow",
    )
    rev: int


class AgentSummary(BaseModel):
    total: int
    live: int
    starting: int
    running: int
    stopping: int
    completed: int
    failed: int
    stopped: int
    interrupted: int
    lost: int
    attention: int
    shells_live: int
    tokens: int
    cost_usd: float
    oldest_live_started_at: str | None


class AgentCapabilities(BaseModel):
    stop_task: bool
    transcript: bool
    output: bool
    interrupt_spares_background: bool
    steer: bool
    background_task: bool
    quiet_after_minutes: int


class AgentSnapshot(BaseModel):
    session_id: str
    agents: list[AgentView]
    summary: AgentSummary
    capabilities: AgentCapabilities
    foreground: list[str]
    queue: list[QueueEntryView]
    steering: list[SteeringEntryView]
    generated_at: str


class AutoTurnTrigger(BaseModel):
    """An agent that ended since the last turn."""

    agent_id: str
    label: str
    kind: AgentKind
    status: AgentStatus


class AttachedFile(BaseModel):
    """A file that a person sent with a message."""

    type: Literal["image", "file"]
    url: str
    filename: str
    media_type: str


class InteractionAgentRef(BaseModel):
    agent_id: str | None
    task_id: str
    label: str


class McpApp(BaseModel):
    server: str
    tool: str
    resource_uri: str


class ReviewLoopCriterion(BaseModel):
    id: str
    statement: str
    source: Literal["user", "verifier"]
    added_iteration: int
    last_status: Literal["pending", "met", "unmet", "unverifiable"]


class ReviewLoopLeg(BaseModel):
    engine: str
    model: str
    effort: str


class ReviewLoop(BaseModel):
    id: str
    title: str
    session_id: str | None
    status: Literal[
        "pending", "implementing", "verifying", "awaiting_user", "passed", "failed", "killed",
    ]
    failure_reason: str | None
    goal_prompt: str
    verifier_prompt: str
    criteria_adoption: Literal["no", "ask", "auto"]
    criteria: list[ReviewLoopCriterion]
    implementer: ReviewLoopLeg
    verifier: ReviewLoopLeg
    cwd: str
    max_iterations: int
    budget_usd: float
    spent_usd: float
    iteration: int
    current_run_id: str | None
    escalation_count: int
    discovery_rounds: int
    warned_at: str | None
    created_by: str
    created_at: str
    updated_at: str
    ended_at: str | None
    created_by_actor_id: str | None
    caused_by_actor_id: str | None
    killed_by_actor_id: str | None
    killed_caused_by_actor_id: str | None


class ReviewLoopMessage(BaseModel):
    role: Literal["assistant"]
    content: str
    channel: Literal["review-loop"]
    created_at: str


class SessionEvent(BaseModel):
    session_id: str


# The events that answer a client, or that go to the clients of one session.


class SessionStatusEvent(SessionEvent):
    type: Literal["session_status"]
    is_running: bool
    status: Literal["created", "active", "idle", "stopped", "archived", "error", "unknown"]
    serving_model: str | None
    history_expired: bool
    buffered_events: list[dict[str, Any]] | MISSING = Field(
        MISSING,
        description=(
            "Only while a turn runs: its last events, at most 10,000, also those that have no "
            "model. Changes of agents and of the queue are not in it: agents has their state"
        ),
    )
    agents: AgentSnapshot


class SessionNotFoundEvent(SessionEvent):
    type: Literal["session_not_found"]
    session_id: str = Field(description="The value that the client sent, unchanged")


class PongEvent(BaseModel):
    type: Literal["pong"]


class UserMessageEvent(SessionEvent):
    type: Literal["user_message"]
    content: str
    blocks: list[AttachedFile] | None
    actor_id: str
    client_msg_id: str | None


class SteerDeliveredEvent(SessionEvent):
    type: Literal["steer_delivered"]
    client_msg_id: str
    content: str
    blocks: list[AttachedFile] | None
    actor_id: str | None
    retracted_text: str


class AnswerInjectedEvent(SessionEvent):
    type: Literal["answer_injected"]
    notification_id: str
    title: str
    answer: str
    answered_by: str
    answered_by_actor: str | MISSING = MISSING
    content: str
    actor_id: str | None
    client_msg_id: str


class ThinkingEvent(SessionEvent):
    type: Literal["thinking"]
    content: str


class TokenEvent(SessionEvent):
    type: Literal["token"]
    content: str


class ToolUseEvent(SessionEvent):
    type: Literal["tool_use"]
    tool: str
    input: dict[str, Any]
    tool_use_id: str | None
    mcp_app: McpApp | MISSING = MISSING


class ToolResultEvent(SessionEvent):
    type: Literal["tool_result"]
    tool_use_id: str | None
    result: str
    is_error: bool
    mcp_app_result: dict[str, Any] | MISSING = Field(
        MISSING, description="An MCP CallToolResult, only for a call with an mcp_app",
    )
    message_id: int | MISSING = Field(
        MISSING, description="The stored message of the call, only in a synced Codex thread",
    )


class ToolOutputEvent(SessionEvent):
    type: Literal["tool_output"]
    tool_use_id: str | None
    content: str


class DoneEvent(SessionEvent):
    type: Literal["done"]
    usage: dict[str, Any] | MISSING = Field(
        MISSING, description="The token counts of the turn, as the runtime gives them",
    )
    max_context_tokens: int | MISSING = MISSING
    num_turns: int | MISSING = MISSING
    context_tokens: int | MISSING = MISSING


class StoppedEvent(SessionEvent):
    type: Literal["stopped"]


class ErrorEvent(SessionEvent):
    type: Literal["error"]
    session_id: str = Field(
        description="When Nerve refused a message, the value that the client sent, unchanged",
    )
    error: str
    client_msg_id: str | None | MISSING = Field(
        MISSING, description="Only when Nerve refused a message. A running turn goes on",
    )


class AutoTurnEvent(SessionEvent):
    type: Literal["auto_turn"]
    triggers: list[AutoTurnTrigger] | MISSING = MISSING
    more: int | MISSING = MISSING


class WakeupEvent(SessionEvent):
    type: Literal["wakeup"]


class ContextUsageEvent(SessionEvent):
    type: Literal["context_usage"]
    context_tokens: int
    max_context_tokens: int | None


class ModelChangedEvent(SessionEvent):
    type: Literal["model_changed"]
    from_model: str
    to_model: str
    downgrade: bool


class QueueUpdateEvent(SessionEvent):
    type: Literal["queue_update"]
    queue: list[QueueEntryView]
    steering: list[SteeringEntryView]
    removed: list[QueueRemoval] | MISSING = MISSING


class InteractionEvent(SessionEvent):
    type: Literal["interaction"]
    interaction_id: str
    interaction_type: Literal[
        "question", "form", "library_install", "plan_exit",
        "command_approval", "file_approval", "permission_approval",
    ]
    tool_name: str
    tool_input: dict[str, Any]
    agent: InteractionAgentRef | None = Field(
        description="The sub-agent that asks, null for the agent of the session",
    )


class InteractionResolvedEvent(SessionEvent):
    type: Literal["interaction_resolved"]
    interaction_id: str


class PlanSummaryEvent(SessionEvent):
    type: Literal["plan_summary"]
    interaction_id: str
    bullets: list[str]
    status: Literal["ok", "unavailable"]


class SessionUpdatedEvent(SessionEvent):
    type: Literal["session_updated"]
    title: str


# The events that go to all clients.


class SessionCreatedEvent(SessionEvent):
    type: Literal["session_created"]
    parent_session_id: str | None | MISSING = MISSING


class SessionRunningEvent(SessionEvent):
    type: Literal["session_running"]
    is_running: bool
    pending_wakeup_at: str | None
    pending_wakeup_created_by_actor_id: str | None
    pending_wakeup_caused_by_actor_id: str | None
    has_background_tasks: bool
    background_count: int


class WakeupChangedEvent(SessionEvent):
    type: Literal["wakeup_changed"]
    pending_wakeup_at: str | None
    pending_wakeup_created_by_actor_id: str | None
    pending_wakeup_caused_by_actor_id: str | None


class SessionAwaitingInputEvent(SessionEvent):
    type: Literal["session_awaiting_input"]
    awaiting: bool


class SessionAgentsEvent(SessionEvent):
    type: Literal["session_agents"]
    background_count: int
    has_background_tasks: bool


class NotificationEvent(SessionEvent):
    type: Literal["notification"]
    notification_id: str
    notification_type: Literal["notify", "question", "approval"]
    title: str
    body: str
    priority: str
    options: list[str] | None
    option_labels: dict[str, str] | MISSING = Field(
        MISSING, description="The text of the button for each option of an approval",
    )
    target_kind: str | MISSING = Field(
        MISSING, description="What an approval acts on, with target_id for which one",
    )
    target_id: str | MISSING = MISSING
    metadata: dict[str, Any] | MISSING = MISSING
    silent: OnlyTrue | MISSING = MISSING
    redelivered: OnlyTrue | MISSING = MISSING
    redelivery_count: int | MISSING = MISSING
    silenced: OnlyTrue | MISSING = MISSING
    silenced_by: str | MISSING = MISSING
    silence_reason: str | MISSING = MISSING
    silence_pattern: str | MISSING = MISSING


class NotificationAnsweredEvent(SessionEvent):
    type: Literal["notification_answered"]
    notification_id: str
    answer: str
    answered_by: str
    answered_by_actor: str | MISSING = MISSING
    answered_at: str | None | MISSING = MISSING
    actor_id: str | None
    approval_status: Literal["answered", "snoozed"] | MISSING = MISSING
    dispatch_ok: bool | MISSING = MISSING
    dispatch_error: str | MISSING = Field(MISSING, description="Empty when the action worked")
    snooze_until: str | MISSING = MISSING


class NotificationExpiredEvent(SessionEvent):
    type: Literal["notification_expired"]
    notification_id: str
    notification_type: Literal["question", "approval"]
    title: str


class NotificationDismissedEvent(SessionEvent):
    type: Literal["notification_dismissed"]
    notification_id: str
    notification_type: Literal["notify", "question", "approval"]
    title: str
    actor_id: str | None


class ReviewLoopUpdateEvent(BaseModel):
    type: Literal["review_loop_update"]
    session_id: str | None
    loop: ReviewLoop
    message: ReviewLoopMessage | MISSING = MISSING


class TaskUpdatedEvent(BaseModel):
    type: Literal["task_updated"]
    session_id: None
    event: Literal["created", "updated", "moved", "done", "commented", "comment_deleted"]
    task: Task


class CronRunEvent(BaseModel):
    type: Literal["cron_run"]
    session_id: str | None
    job_id: str
    running: bool


LiveEvent = Annotated[
    SessionStatusEvent
    | SessionNotFoundEvent
    | PongEvent
    | UserMessageEvent
    | SteerDeliveredEvent
    | AnswerInjectedEvent
    | ThinkingEvent
    | TokenEvent
    | ToolUseEvent
    | ToolResultEvent
    | ToolOutputEvent
    | DoneEvent
    | StoppedEvent
    | ErrorEvent
    | AutoTurnEvent
    | WakeupEvent
    | ContextUsageEvent
    | ModelChangedEvent
    | QueueUpdateEvent
    | InteractionEvent
    | InteractionResolvedEvent
    | PlanSummaryEvent
    | SessionUpdatedEvent
    | SessionCreatedEvent
    | SessionRunningEvent
    | WakeupChangedEvent
    | SessionAwaitingInputEvent
    | SessionAgentsEvent
    | NotificationEvent
    | NotificationAnsweredEvent
    | NotificationExpiredEvent
    | NotificationDismissedEvent
    | ReviewLoopUpdateEvent
    | TaskUpdatedEvent
    | CronRunEvent,
    Field(discriminator="type"),
]

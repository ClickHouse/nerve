"""The models of the answers of the chat routes, as in tasks.py."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, RootModel

from nerve.agent.agents.model import AgentKind, AgentStatus

SessionTrigger = Literal[
    "chat", "api", "slack", "telegram", "email", "cron", "plan", "workflow",
    "external", "system", "unknown",
]


class _SessionRow(BaseModel):
    id: str
    title: str | None
    title_source: Literal["placeholder", "generated", "fork", "outcome", "manual"] | None
    source: str
    status: Literal["created", "active", "idle", "stopped", "archived", "error"]
    starred: int
    created_at: str
    updated_at: str
    connected_at: str | None
    last_activity_at: str | None
    last_memorized_at: str | None
    archived_at: str | None
    message_count: int
    total_cost_usd: float
    backend: Literal["claude", "codex", "antigravity"]
    model: str | None
    effort: Literal["low", "medium", "high", "xhigh", "max", "persistent"] | None = Field(
        description="null for the default",
    )
    context_window: int | None = Field(description="In tokens, null for the default")
    cwd: str | None
    metadata: str = Field(description="JSON text of an object")
    created_by_actor_id: str | None
    caused_by_actor_id: str | None
    parent_session_id: str | None
    forked_from_message: str | None
    sdk_session_id: str | None
    fork_source_native_id: str | None
    fork_source_turn_id: str | None
    codex_daybreak: bool | None = Field(None, description="Only with the backend codex")
    langfuse_trace: bool | None = Field(None, description="Not with the backend codex")


class SessionOriginDetail(BaseModel):
    channel: str | None = None
    channel_name: str | None = None
    thread: str | None = None
    cron_job: str | None = None
    run_later: str | None = None
    plan_id: str | None = None
    task_id: str | None = None
    fork_of: str | None = None
    workflow_run: str | None = None
    client: str | None = None
    tool: str | None = None
    idempotency_key: str | None = None
    hook: str | None = None
    spawned_by: str | None = None


class Session(_SessionRow):
    trigger: SessionTrigger
    origin_label: str
    origin_detail: SessionOriginDetail


class SessionCreated(Session):
    review_loop_id: str | None = Field(None, description="Only with a review loop")


class SessionUpdated(_SessionRow):
    trigger: SessionTrigger | None
    origin_detail: str | None = Field(description="JSON text of a SessionOriginDetail")
    codex_daybreak_notice: str | None = Field(
        None, description="Only when the new model turned codex_daybreak off",
    )


class SessionUpdateRefusal(BaseModel):
    code: Literal["live_background_agents"]
    message: str
    live: int


class SessionAttention(BaseModel):
    questions: int
    approvals: int
    plans: int
    awaiting_input: bool
    review: bool


class SessionReviewLoop(BaseModel):
    id: str
    status: Literal[
        "pending", "implementing", "verifying", "awaiting_user", "passed", "failed", "killed",
    ]
    iteration: int
    max_iterations: int
    failure_reason: str | None
    budget_usd: float
    spent_usd: float
    updated_at: str


class SessionListItem(Session):
    attention: SessionAttention
    is_running: bool
    awaiting_input: bool
    pending_wakeup_at: str | None
    pending_wakeup_created_by_actor_id: str | None
    pending_wakeup_caused_by_actor_id: str | None
    has_background_tasks: bool
    background_count: int
    review_loop: SessionReviewLoop | None = Field(
        None, description="The newest one. A session without this field can still have a loop",
    )


class SessionList(BaseModel):
    sessions: list[SessionListItem]
    archived_count: int
    system_count: int
    has_more: bool
    next_offset: int


class SessionSearch(BaseModel):
    sessions: list[SessionListItem]


class SessionNotFound(BaseModel):
    code: Literal["session_not_found"]
    message: str


class SessionAgentBrief(BaseModel):
    id: str
    label: str
    kind: AgentKind
    status: AgentStatus
    started_at: str | None
    tokens: int


class SessionStopTurn(BaseModel):
    scope: Literal["turn"]
    turn: Literal["stopped", "not_running", "not_stopped", "needs_confirmation", "killed"]
    would_end: list[SessionAgentBrief]
    shell_count: int


class SessionStopAll(BaseModel):
    scope: Literal["all"]
    turn: Literal["stopped", "not_running", "killed"]
    stopping: list[str]
    unsupported: list[str]


class SessionStopForce(BaseModel):
    scope: Literal["force"]
    turn: Literal["not_running", "killed"]
    ended: list[str]


class SessionStopped(RootModel[Annotated[
    SessionStopTurn | SessionStopAll | SessionStopForce, Field(discriminator="scope"),
]]):
    pass


class SessionStopRefusal(BaseModel):
    code: Literal["bad_scope"]
    message: str


class SessionStopFault(BaseModel):
    type: str
    loc: list[str | int]
    msg: str
    ctx: dict[str, Any] | None = None


class SessionStopInvalid(BaseModel):
    detail: SessionStopRefusal | list[SessionStopFault] = Field(
        description="A list when the body is not a JSON object and not null",
    )


class SessionQueueCancelled(BaseModel):
    cancelled: bool
    content: str


class SessionQueueRefusal(BaseModel):
    code: Literal["queue_entry_not_found", "already_started", "not_owner"]
    message: str


class BlockText(BaseModel):
    type: Literal["text"]
    content: str


class BlockThinking(BaseModel):
    type: Literal["thinking"]
    content: str


class BlockMcpApp(BaseModel):
    server: str
    tool: str
    resource_uri: str


class BlockWorkflowPhase(BaseModel):
    index: int | None
    title: str | None


class BlockWorkflowAgent(BaseModel):
    label: str | None
    phaseIndex: int | None
    phaseTitle: str | None
    state: str | None
    model: str | None
    tokens: int | None
    toolCalls: int | None
    lastToolName: str | None
    lastToolSummary: str | None
    durationMs: int | None


class BlockWorkflow(BaseModel):
    name: str
    status: str = Field(
        description="pending, running, paused, completed, failed, stopped. From the runtime",
    )
    summary: str | None = None
    phases: list[BlockWorkflowPhase]
    agents: list[BlockWorkflowAgent]
    totalTokens: int
    totalToolCalls: int
    agentCount: int


class BlockToolCall(BaseModel):
    """A call that did not end has no ``is_error``, but can have a part of its
    output in ``result``."""

    type: Literal["tool_call"]
    tool: str
    tool_use_id: str | None
    input: dict[str, Any]
    result: Any = None
    is_error: bool | None = None
    agent_id: str | None = Field(None, description="The agent that the call started")
    workflow: BlockWorkflow | None = Field(None, description="Only for a Workflow call")
    mcp_app: BlockMcpApp | None = Field(None, description="Only for a tool with a view")
    mcp_app_result: dict[str, Any] | None = Field(
        None,
        description=(
            "The result as an MCP CallToolResult. Only with mcp_app, and not for a call that "
            "was stopped or refused"
        ),
    )


class BlockImage(BaseModel):
    type: Literal["image"]
    url: str
    filename: str
    media_type: str


class BlockFile(BaseModel):
    type: Literal["file"]
    url: str
    filename: str
    media_type: str


class BlockWakeup(BaseModel):
    """The turn came from a wakeup."""

    type: Literal["wakeup"]


class BlockAutoTrigger(BaseModel):
    """An agent that ended since the last turn."""

    agent_id: str
    label: str
    kind: AgentKind
    status: AgentStatus


class BlockAuto(BaseModel):
    """The runtime started the turn. ``triggers`` has the agents that ended,
    and ``more`` the number of the others."""

    type: Literal["auto"]
    triggers: list[BlockAutoTrigger] | None = None
    more: int | None = None


class BlockModelChange(BaseModel):
    type: Literal["model_change"]
    from_: str = Field(alias="from")
    to: str
    downgrade: bool


class BlockLibraryDecision(BaseModel):
    type: Literal["library_decision"]
    proposal: str
    item: str
    state: Literal["approved", "rejected", "changes_requested", "drafted"]
    version: int | None
    comment: str
    decided_at: str


type Block = Annotated[
    BlockText | BlockThinking | BlockToolCall | BlockImage | BlockFile | BlockWakeup
    | BlockAuto | BlockModelChange | BlockLibraryDecision,
    Field(discriminator="type"),
]


class Message(BaseModel):
    id: int
    session_id: str
    role: Literal["user", "assistant"]
    content: str
    blocks: list[Block] | None
    channel: str | None
    created_at: str = Field(description="UTC, also as YYYY-MM-DD HH:MM:SS without a zone")
    actor_id: str | None
    external_id: str | None
    native_turn_id: str | None


class MessageList(BaseModel):
    messages: list[Message]
    last_usage: dict[str, Any] | None = Field(
        description=(
            "The usage of the last turn, as the runtime gives it, with max_context_tokens, "
            "num_turns and sometimes context_tokens"
        ),
    )
    has_more: bool | None = Field(None, description="Only in a page")
    history_calls: list[BlockToolCall] | None = Field(
        None, description="Only in a page without before",
    )


class ContextWindow(BaseModel):
    supported: bool
    picked: int | None
    job: int | None
    default: int | None


class ContextCategory(BaseModel):
    name: str
    tokens: int


class ContextUsage(BaseModel):
    session_id: str
    live: bool
    can_compact: bool
    window: ContextWindow
    total_tokens: int
    max_tokens: int
    auto_compact_threshold: int | None
    categories: list[ContextCategory]


class ContextCompactRefusal(BaseModel):
    code: Literal[
        "unavailable", "busy", "nothing_to_compact", "stopped", "failed", "not_accepting_turns",
    ]
    message: str


class SideQuestionAnswer(BaseModel):
    answer: str


class SideQuestionRefusal(BaseModel):
    code: Literal["unavailable", "busy", "failed", "not_accepting_turns"]
    message: str

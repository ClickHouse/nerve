import type { AutoTurnTrigger } from './agents';
import type { McpAppRef, McpCallToolResult } from './mcpApps';

export interface ThinkingBlockData {
  type: 'thinking';
  content: string;
}

export interface TextBlockData {
  type: 'text';
  content: string;
}

export interface ToolCallBlockData {
  type: 'tool_call';
  toolUseId: string;
  tool: string;
  input: Record<string, unknown>;
  result?: string;
  isError?: boolean;
  status: 'running' | 'complete';
  /** Dynamic-workflow progress snapshot (populated during Workflow runs) */
  workflow?: WorkflowSnapshot;
  /** The agent record this spawn call created (persisted `agent_id`, or a
   *  transcript's `child_agent_id`). Absent on old history and on calls that
   *  spawn nothing; the store also resolves records by `toolUseId`. */
  agentId?: string;
  /** The interactive view of the tool (MCP Apps): the call is linked to a
   *  `ui://` resource of its MCP server. Absent on every other call. */
  mcpApp?: McpAppRef;
  /** The call's result as the view takes it: an MCP `CallToolResult`. Only on
   *  a call with `mcpApp`, once it has a result; `result` stays the text. */
  mcpAppResult?: McpCallToolResult;
}

// --- Dynamic workflow (Claude Code Workflow tool) progress ---

export interface WorkflowPhase {
  index?: number;
  title?: string;
}

export interface WorkflowAgent {
  label?: string;
  phaseIndex?: number;
  phaseTitle?: string;
  /** queued | running | done | failed (CLI vocabulary) */
  state?: string;
  model?: string;
  backend?: string;
  cwd?: string;
  tokens?: number;
  toolCalls?: number;
  lastToolName?: string;
  lastToolSummary?: string;
  durationMs?: number;
}

export interface WorkflowSnapshot {
  name: string;
  /** running | completed | failed | stopped */
  status: string;
  summary?: string;
  phases: WorkflowPhase[];
  agents: WorkflowAgent[];
  totalTokens?: number;
  totalToolCalls?: number;
  agentCount?: number;
}

export interface ImageBlockData {
  type: 'image';
  url: string;
  filename: string;
  media_type: string;
}

/** Why a shared chat has no copy of a file. */
export type FileNote = 'not_included' | 'missing' | 'outside';

export interface FileBlockData {
  type: 'file';
  url: string;
  filename: string;
  size?: number;
  /** Only in a shared chat, which has no copy of the file: why. */
  note?: FileNote;
}

/** Leading marker on a turn that fired from a self-scheduled ScheduleWakeup. */
export interface WakeupBlockData {
  type: 'wakeup';
}

/** Leading marker on an autonomous turn the CLI ran on its own (e.g. after
 *  a background task settled) — no user message preceded it. `triggers`
 *  names the agents whose settling woke the orchestrator (`more` counts the
 *  ones beyond the list); old history has neither. */
export interface AutoTurnBlockData {
  type: 'auto';
  triggers?: AutoTurnTrigger[];
  more?: number;
}

/** Marker emitted when the API switched the model serving this session —
 *  e.g. a silent capacity downgrade away from the configured model
 *  (downgrade: true), or the later recovery back to it. */
export interface ModelChangeBlockData {
  type: 'model_change';
  from?: string;
  to: string;
  downgrade?: boolean;
}

/** A decision of the organization's skills library on a proposal of this
 *  session, written into the transcript by Nerve. Every field is plain text:
 *  the comment comes from a person who reviewed the proposal. */
export interface LibraryDecisionBlockData {
  type: 'library_decision';
  proposal: string;
  item: string;
  /** approved | rejected | changes_requested | drafted */
  state: string;
  /** The version number that an approval made. */
  version?: number | null;
  comment: string;
  decided_at?: string;
}

export type MessageBlock = ThinkingBlockData | TextBlockData | ToolCallBlockData | ImageBlockData | FileBlockData | WakeupBlockData | AutoTurnBlockData | ModelChangeBlockData | LibraryDecisionBlockData;

export interface ChatMessage {
  id?: number;
  /** The session this message is part of, as the server says with every
      stored row. A row that this tab made itself has none until the server
      hands it out. */
  session_id?: string;
  role: 'user' | 'assistant';
  blocks: MessageBlock[];
  channel?: string;
  created_at?: string;
  /** Backend-native turn id recorded on completed assistant rows — the
      anchor that makes "fork from here" possible at this point. */
  native_turn_id?: string | null;
  /** Who sent this message: an actor id to resolve against GET /api/actors.
      Null for unidentified external people, assistant/tool output, and
      history that predates attribution. */
  actor_id?: string | null;
  /** The id this tab generated when it sent the message (live rows only; the
      server does not persist it). Matches `QueueEntryView.client_msg_id`. */
  client_msg_id?: string | null;
  /** A row of the running turn that a steered message made: the reply up to
      the message, or the message itself (live rows only). The turn's replay
      after a reconnect makes these rows again; the end of the turn clears
      the flag. */
  livePart?: boolean;
  /** A message of another sender that arrived while a turn ran, and that the
      server has not placed yet: it lists the message a moment later (in the
      turn queue, or steered into the turn), and the bubble comes where the
      agent gets it. Until the turn ends the bubble does not show (live rows
      only; the start of the message's own turn and the end of the running
      one clear the flag). */
  awaitsPlace?: boolean;
}

/** The kind of event that started a session: a closed vocabulary that the
    server sets once, when it creates the session. */
export type SessionTrigger =
  | 'chat' | 'api' | 'slack' | 'telegram' | 'email' | 'cron' | 'plan'
  | 'workflow' | 'external' | 'system' | 'unknown';

/** Details of where a session comes from. Each key is optional. */
export interface SessionOriginDetail {
  channel?: string;
  channel_name?: string;
  thread?: string;
  cron_job?: string;
  run_later?: string;
  plan_id?: string;
  task_id?: string;
  fork_of?: string;
  workflow_run?: string;
  client?: string;
  hook?: string;
  /** The tool that started the session (agent_send, session_create). */
  tool?: string;
  /** The session that started this one with session_create. */
  spawned_by?: string;
}

/** What a chat can use, under the keys of a cron job: `mcp_only` (these MCP
 *  servers and no other) or `mcp_exclude`, and `tools_only` (the only tools
 *  besides the servers). */
export interface ToolAccess {
  mcp_only?: string[];
  mcp_exclude?: string[];
  tools_only?: string[];
  /** Single tools of MCP servers that the chat cannot use, by server. */
  mcp_tools_exclude?: Record<string, string[]>;
}

export interface Session {
  id: string;
  title: string;
  source: string;
  trigger?: SessionTrigger;
  /** One short sentence, for example "Started from Slack #general". */
  origin_label?: string;
  origin_detail?: SessionOriginDetail;
  /** Who created this session: an actor id to resolve against
      GET /api/actors. Null for legacy sessions and unidentified external
      people. This is an actor id, not an account id. */
  created_by_actor_id?: string | null;
  updated_at: string;
  // V3 lifecycle fields
  status?: string;
  sdk_session_id?: string;
  parent_session_id?: string;
  /** Set on message-anchored forks: the source-session message id the
      fork branched at (whole-chat forks leave it null). */
  forked_from_message?: string | null;
  connected_at?: string;
  message_count?: number;
  total_cost_usd?: number;
  model?: string;
  /** Reasoning effort picked for this chat (`low` … `max`); null/absent =
      the server's default. Subagents the chat spawns inherit it. */
  effort?: string | null;
  /** The context window picked for this chat, in tokens; null/absent = the
      default. Only a chat on a backend that takes a size carries one. */
  context_window?: number | null;
  /** The MCP servers and tools the chat is limited to, by a person or its
      cron job; null/absent = no limit. */
  tool_access?: ToolAccess | null;
  backend?: string;
  cwd?: string;
  /** The Daybreak switch of a Codex chat (the composer's toggle sets it).
      Only Codex sessions carry it; absent is off. */
  codex_daybreak?: boolean;
  /** The Langfuse tracing switch (`langfuse.sessions: opt_in`). Codex
      sessions do not carry it: Langfuse traces Claude sessions only. */
  langfuse_trace?: boolean;
  // Real-time running status (set by backend + WS updates)
  is_running?: boolean;
  // Paused mid-turn waiting for user input (AskUserQuestion / plan mode).
  // Drives the sidebar "waiting" indicator. Set by backend + WS updates.
  awaiting_input?: boolean;
  // Pending work with no turn in flight — the session is parked, not idle,
  // and keeps its place in the sidebar's "Running" group with a violet dot.
  // `pending_wakeup_at` is the ISO fire time of the scheduled wake-up (at
  // most one per session); `has_background_tasks` covers run_in_background
  // Bash/Agent work still live inside the session's CLI.
  pending_wakeup_at?: string | null;
  // Who scheduled the pending wake-up (a person, or the system actor when
  // the agent did) and on whose behalf it runs. Null when not recorded.
  pending_wakeup_created_by_actor_id?: string | null;
  pending_wakeup_caused_by_actor_id?: string | null;
  has_background_tasks?: boolean;
  // Live (non-ambient) agent records in the session: the sidebar shows the
  // number next to the parked dot. Kept fresh by session_running and the
  // global session_agents event.
  background_count?: number;
  starred?: boolean;
  // Live review-loop state for this observer session (rehydrated from
  // GET /api/sessions, kept fresh by the global review_loop_update event;
  // drives the sidebar icon, header chip, and the in-chat loop card).
  review_loop?: {
    id: string;
    status: string;
    iteration: number;
    max_iterations: number;
    failure_reason?: string | null;
    budget_usd?: number;
    spent_usd?: number;
    updated_at?: string;
  };
  /** What waits for the user in this session (GET /api/sessions). */
  attention?: SessionAttention;
}

/** The pending items of a session that need the user. The two booleans
    are true at fetch time; the live `awaiting_input` and
    `review_loop.status` of the session take precedence over them. */
export interface SessionAttention {
  /** Pending ask_user questions. */
  questions: number;
  /** Pending approvals (propose_action). */
  approvals: number;
  /** Pending plans that this session proposed. */
  plans: number;
  /** A question inside a running turn. */
  awaiting_input: boolean;
  /** The newest review loop waits for a decision. */
  review: boolean;
}

export type AgentStatus =
  | { state: 'idle' }
  | { state: 'thinking' }
  | { state: 'tool'; toolName: string }
  | { state: 'writing' };

export interface PanelTab {
  id: string;              // toolUseId; 'agents-panel'; 'tasks-panel'; `agent:<agentId>`; `preview:<path>`
  /** 'agents' is the singleton Agents roster; 'agent' is one agent's live
   *  transcript; 'tasks' is the singleton list of the session's tasks;
   *  'subagent' stays for the legacy result-only tab of old history (no
   *  agent record). */
  type: 'plan' | 'subagent' | 'files' | 'workflow' | 'agents' | 'agent' | 'tasks' | 'preview';
  label: string;           // "Plan", "Explore", "Agent", "Files", "Workflow", "Tasks"
  subagentType: string;    // "Plan", "Explore", "general-purpose", "Workflow"
  description: string;
  model?: string;
  content: string | null;
  prompt: string;
  streaming: boolean;
  status: 'running' | 'complete' | 'error';
  startedAt: number;       // Date.now()
  completedAt?: number;
  isError?: boolean;
  blocks: MessageBlock[];  // live sub-agent activity (same types as main chat)
  /** For type==='workflow': the live phase/agent progress tree. */
  workflow?: WorkflowSnapshot;
  /** For type==='agent': the agent record whose transcript the tab shows. */
  agentId?: string;
  /** For type==='preview': the workspace path whose bundle the tab shows. */
  previewPath?: string;
  /**
   * A plan opened from a decided card, to read: no decision footer, and plan
   * updates leave it alone (they go to the live plan tab).
   */
  readOnly?: boolean;
}

/** The short summary of a plan waiting for a decision (`plan_summary`). */
export interface PlanSummary {
  bullets: string[];
  /** `unavailable`: no summary could be made (no credential, a failure, a timeout). */
  status: 'ok' | 'unavailable';
}

// --- Session modified files & diff types ---

/** Mirrors MAX_DIFF_LINES in nerve/gateway/diff.py — diffs are truncated past this. */
export const MAX_DIFF_LINES = 2000;

export interface DiffLine {
  type: 'addition' | 'deletion' | 'context' | 'info';
  content: string;
  old_line?: number;
  new_line?: number;
}

export interface DiffHunk {
  old_start: number;
  old_count: number;
  new_start: number;
  new_count: number;
  header: string;
  lines: DiffLine[];
}

export interface FileDiff {
  path: string;
  short_path: string;
  status: 'created' | 'modified' | 'deleted' | 'unchanged';
  binary: boolean;
  stats: { additions: number; deletions: number };
  hunks: DiffHunk[];
  /** Raw git-style unified-diff string for the @pierre/diffs renderer. */
  patch: string;
  truncated: boolean;
  /** Markdown files only: post-change file content (original for deleted
   *  files) for the rendered-preview toggle. Null for non-markdown files. */
  markdown_content?: string | null;
  /** True when markdown_content was cut at MAX_DIFF_LINES. */
  markdown_truncated?: boolean;
}

export interface ModifiedFileSummary {
  path: string;
  short_path: string;
  status: 'created' | 'modified' | 'deleted';
  stats: { additions: number; deletions: number };
  created_at: string;
}

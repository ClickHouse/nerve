import { create } from 'zustand';
import { api, apiErrorCode, apiErrorSentence, type SessionTask, type SessionWakeup } from '../api/client';
import { setBeforeReenter } from '../api/hosted';
import { ws } from '../api/websocket';
import type { SendMode, WSMessage } from '../api/websocket';
import type { ChatMessage, MessageBlock, Session, AgentStatus, PanelTab, ModifiedFileSummary, PlanSummary } from '../types/chat';
import type { InteractionAgentRef } from '../types/agents';
import { hydrateMessage } from '../utils/hydrateMessage';
import { isMobileViewport } from '../hooks/useMediaQuery';
import { randomUUID } from '../utils/uuid';
import { errorDetail } from './accountStore';
import { bindSender, selfActorId } from './authStore';
import { useCronBoardStore } from './cronBoardStore';
import { useAgentStore } from './agentStore';
// Helpers
import { MAX_COMPLETED_TABS } from './helpers/blockHelpers';
import { extractTodosFromMessages, extractCCTasksFromMessages } from './helpers/bufferReplay';
import { mergeCatchUp, rowsBeforePage, sameRows } from './helpers/catchUp';
import { loadDrafts, persistDraft, removeDraft, pruneDrafts, loadQuoteDrafts, persistQuoteDraft } from './helpers/draftStorage';
import type { QuoteAction, QuoteEntry } from './helpers/draftStorage';
import { loadReads, persistRead, removeRead, loadBaseline } from './helpers/readStorage';
import { removeSeen } from './helpers/agentSeen';
import { loadVirtualSession, persistVirtualSession, clearVirtualSession } from './helpers/virtualSessionStorage';
import { onViewerStorageChange } from './helpers/viewerStorage';
import { registerSessionsLoader, reloadSessionsSoon } from './helpers/sessionsReload';
// Handlers
import { withLiveContext } from '../components/Chat/contextUsage';
import { discardStreamDeltas, flushStreamDeltas, handleThinking, handleToken, handleToolUse, handleToolResult, handleToolOutput, handleSteerDelivered, handleContextUsage, handleDone, turnEndCount, handleStopped, handleError, handleWakeup, handleAutoTurn, handleModelChanged } from './handlers/streamingHandlers';
import { handleSessionUpdated, handleSessionStatus, handleSessionSwitched, handleSessionNotFound, handleSessionForked, handleSessionResumed, handleSessionArchived, handleSessionRunning, handleSessionAwaitingInput, handleWakeupChanged, handleAnswerInjected, handleUserMessage, handleLibraryDecision, handleReviewLoopUpdate, emptyChatView, exitStreaming } from './handlers/sessionHandlers';
import { handlePlanUpdate, handleWorkflowProgress } from './handlers/panelHandlers';
import { handleInteraction, handleInteractionResolved, handlePlanSummary, handleFileChanged, handleNotification, handleNotificationAnswered, handleNotificationExpired, handleNotificationDismissed } from './handlers/auxiliaryHandlers';

export interface TodoItem {
  content: string;
  status: 'pending' | 'in_progress' | 'completed';
  activeForm: string;
}

/**
 * Claude Code 2.1.x task (from TaskCreate / TaskUpdate / TaskList / TaskGet).
 * Stored per-session in ~/.claude/tasks/<id>/ on the CLI side; tracked here
 * so the in-chat "Tasks" panel reflects what the model is planning during the
 * turn. Replaces the older TodoWrite todo list.
 */
export interface CCTask {
  id: string;             // numeric string assigned by the CLI ("1", "2", ...)
  subject: string;        // brief title
  activeForm?: string;    // present continuous, shown while in_progress
  status: 'pending' | 'in_progress' | 'completed';
  owner?: string;
  blockedBy?: string[];
}

/**
 * Review-loop config drafted in the new-chat composer panel. Form-shaped
 * (strings for numeric fields); converted to the wire payload at session
 * materialization (ensureRealSession). Must live in the store — not in
 * ChatInput state — because ensureRealSession has TWO call sites
 * (sendMessage and the pre-message file-upload path).
 */
export interface NewChatReviewLoop {
  goal: string;
  verifier: string;
  budget: string;                 // '' = config default
  adoption: 'no' | 'ask' | 'auto';
  implementerEngine: string;      // '' = config default
  implementerModel: string;
  verifierEngine: string;
  verifierModel: string;
  maxIterations: string;          // '' = config default
  cwd: string;                    // '' = global workspace; created if missing
}

export const EMPTY_REVIEW_LOOP: NewChatReviewLoop = {
  goal: '', verifier: '', budget: '', adoption: 'no',
  implementerEngine: '', implementerModel: '',
  verifierEngine: '', verifierModel: '', maxIterations: '', cwd: '',
};

export type { QuoteAction, QuoteEntry };

const QUOTE_DEFAULTS: Record<QuoteAction, string> = {
  add: '',
  remove: 'Remove this',
  improve: 'Improve this',
  question: '',
  note: '',
};

/**
 * `all` with the quote cards of one session replaced, written to storage
 * too. A session with no cards has no entry.
 */
function putQuotes(
  all: Record<string, QuoteEntry[]>, sessionId: string, quotes: QuoteEntry[],
): Record<string, QuoteEntry[]> {
  persistQuoteDraft(sessionId, quotes);
  const next = { ...all };
  if (quotes.length) next[sessionId] = quotes;
  else delete next[sessionId];
  return next;
}

/** Whether a chat has an unsent draft: text, quote cards or both. */
export function hasUnsentDraft(
  state: { drafts: Record<string, string>; quoteDrafts: Record<string, QuoteEntry[]> },
  sessionId: string,
): boolean {
  return !!(state.drafts[sessionId] || '').trim() || !!state.quoteDrafts[sessionId]?.length;
}

/** The catch-up read that runs (see `catchUp`); `again` asks it to read again. */
let catchUpRun: { session: string; again: boolean } | null = null;

/** The read of earlier messages that runs (see `loadEarlierMessages`). */
let earlierRun: object | null = null;

/**
 * The rows for the todo and task panels: one assistant row with the
 * TodoWrite and task tool calls of the older stored messages, which the
 * page did not load (`history_calls`), then the loaded rows.
 */
function withHistoryCalls(rows: ChatMessage[], calls: unknown[] | undefined): ChatMessage[] {
  if (!calls?.length) return rows;
  return [hydrateMessage({ role: 'assistant', blocks: calls }), ...rows];
}

type LastUsage = NonNullable<Awaited<ReturnType<typeof api.getMessages>>['last_usage']>;

/** The context bar's numbers from the usage of the last stored turn. */
function contextUsageFrom(usage: LastUsage): NonNullable<ChatState['contextUsage']> {
  const cc = usage.cache_creation as
    | { ephemeral_5m_input_tokens?: number; ephemeral_1h_input_tokens?: number }
    | undefined;
  return {
    input_tokens: usage.input_tokens || 0,
    output_tokens: usage.output_tokens || 0,
    cache_creation_input_tokens: usage.cache_creation_input_tokens || 0,
    cache_read_input_tokens: usage.cache_read_input_tokens || 0,
    cache_creation_5m_input_tokens: cc?.ephemeral_5m_input_tokens ?? 0,
    cache_creation_1h_input_tokens: cc?.ephemeral_1h_input_tokens ?? 0,
    max_context_tokens: usage.max_context_tokens || 200_000,
    num_turns: usage.num_turns || 1,
    context_tokens: usage.context_tokens,
  };
}

/**
 * Model id → Daybreak program, for the Codex models that the signed-in Codex
 * account may run with Daybreak (GET /api/models). Empty when the account
 * has none: the composer then shows no Daybreak switch.
 */
export function daybreakPrograms(options: ChatState['backendOptions']): Record<string, string> {
  return options.find(o => o.id === 'codex')?.daybreak_programs ?? {};
}

/** Whether the signed-in Codex account may run this model with Daybreak. */
export function offersDaybreak(options: ChatState['backendOptions'], model: string | null | undefined): boolean {
  return !!model && typeof daybreakPrograms(options)[model] === 'string';
}

/**
 * The effort that asks for Persistent mode: one turn stays open for hours,
 * and the model waits and reports inside it. Not one of the levels: only a
 * chat that `offersPersistent` can pick it.
 */
export const PERSISTENT_EFFORT = 'persistent';

/**
 * Whether a chat can pick Persistent mode: a Codex chat of the web UI, on a
 * model that the signed-in Codex account may run in it (`persistent_models`
 * of the Codex option in GET /api/models). The server refuses the others:
 * only a message of the web chat reaches a turn that is open for hours.
 */
export function offersPersistent(
  options: ChatState['backendOptions'],
  backend: string | null | undefined,
  model: string | null | undefined,
  source: string = 'web',
): boolean {
  return backend === 'codex' && !!model && source === 'web'
    && (options.find(o => o.id === 'codex')?.persistent_models ?? []).includes(model);
}

/**
 * The effort that a new chat on this backend and model is created with: the
 * person's pick, without a Persistent pick that this chat cannot run.
 */
function newChatEffortFor(state: ChatState, backend: string | null, model: string | null | undefined): string | null {
  if (state.newChatEffort !== PERSISTENT_EFFORT) return state.newChatEffort;
  const effBackend = backend ?? state.backendDefault ?? 'claude';
  return offersPersistent(state.backendOptions, effBackend, model ?? state.modelDefaults[effBackend])
    ? PERSISTENT_EFFORT
    : null;
}

/**
 * Whether a chat on this backend can be forked (`fork` of its option in
 * GET /api/models). True until the options load.
 */
export function backendCanFork(options: ChatState['backendOptions'], backend: string | null | undefined): boolean {
  return options.find(o => o.id === (backend || 'claude'))?.fork !== false;
}

/**
 * Whether a chat on this backend can be compacted on request (`compact` of
 * its option in GET /api/models). False until the options load, and with a
 * server that does not say.
 */
export function backendCanCompact(options: ChatState['backendOptions'], backend: string | null | undefined): boolean {
  return options.find(o => o.id === (backend || 'claude'))?.compact === true;
}

/** Whether a chat on this backend takes `/btw` (`side_question` of its
 *  option). False until the options load, as for `backendCanCompact`. */
export function backendTakesSideQuestions(options: ChatState['backendOptions'], backend: string | null | undefined): boolean {
  return options.find(o => o.id === (backend || 'claude'))?.side_question === true;
}

/**
 * Whether a chat on this backend can get its own context window
 * (`context_window` of its option in GET /api/models). False until the
 * options load, and with a server that does not have the setting.
 */
export function takesContextWindow(options: ChatState['backendOptions'], backend: string | null | undefined): boolean {
  return options.find(o => o.id === (backend || 'claude'))?.context_window === true;
}

/**
 * The context window that goes with a new chat, in tokens: its pick, on a
 * backend that takes one. A pick made before the model moved to another
 * backend stays behind: the server refuses a size there.
 */
function newChatContextWindowFor(state: ChatState, backend: string | null): number | null {
  const effBackend = backend ?? state.backendDefault ?? 'claude';
  return takesContextWindow(state.backendOptions, effBackend) ? state.newChatContextWindow : null;
}

/**
 * Whether a new chat on this backend and model is created with Daybreak: the
 * person turned it on, and that model still offers it.
 */
function newChatHasDaybreak(state: ChatState, backend: string | null, model: string | null | undefined): boolean {
  const effBackend = backend ?? state.backendDefault ?? 'claude';
  return state.newChatDaybreak && effBackend === 'codex'
    && offersDaybreak(state.backendOptions, model ?? state.modelDefaults[effBackend]);
}

/** Patch one session row where the composer finds it: the feed or a lazy group. */
function patchSessionRow(state: ChatState, id: string, patch: Partial<Session>): Partial<ChatState> {
  const apply = (rows: Session[]) => rows.map(s => (s.id === id ? { ...s, ...patch } : s));
  return {
    sessions: apply(state.sessions),
    archivedSessions: state.archivedSessions && apply(state.archivedSessions),
    systemSessions: state.systemSessions && apply(state.systemSessions),
  };
}

/** A line that Nerve writes into the open chat itself. Not stored: gone on reload. */
function chatNote(state: ChatState, sessionId: string, text: string): Partial<ChatState> {
  if (state.activeSession !== sessionId) return {};
  return {
    messages: [...state.messages, { role: 'assistant' as const, blocks: [{ type: 'text', content: text }] }],
  };
}

// WS event types that mutate the *active* chat view — stream tokens, panels,
// interaction prompts, file changes. They're dropped when their session_id
// doesn't match the active session: a reconnect binds the socket to the
// channel's last real session (server.py get_last_session), which — while a
// not-yet-sent "new chat" is on screen — differs from it, and the replayed
// buffer would otherwise hijack the view with a phantom "Thinking…" and a
// disabled composer. Sidebar/list events (session_running, session_updated,
// session_agents, …) stay unguarded so background sessions keep updating their row.
const VIEW_SCOPED_EVENTS = new Set<WSMessage['type']>([
  'thinking', 'token', 'tool_use', 'tool_result', 'tool_output', 'steer_delivered', 'done', 'stopped', 'error',
  'wakeup', 'auto_turn', 'model_changed', 'session_status', 'session_not_found', 'plan_update', 'plan_summary',
  'backend_status', 'workflow_progress', 'context_usage',
  'agent_update', 'agent_event', 'agent_foreground', 'queue_update', 'interaction',
  'interaction_resolved', 'file_changed',
]);

/** History reads (a chat's first read and the catch-ups): an answer older
 *  than the one on screen for the same chat is not shown. */
let historyReads = 0;
let historyShown: { session: string; read: number } | null = null;

/** Whether the answer of history read `read` of `session` may be shown:
 *  then it is the newest shown one. */
function takeHistoryRead(session: string, read: number): boolean {
  if (historyShown?.session === session && read < historyShown.read) return false;
  historyShown = { session, read };
  return true;
}

/** Bind the agent store to a session that the view moved to without
 *  switchSession (a chat that its first message creates, a Run Later chat).
 *  The socket sends no session_status for it, so its snapshot (capabilities
 *  such as steering) comes over REST. */
function adoptAgentSession(id: string): void {
  useAgentStore.getState().reset(id);
  void useAgentStore.getState().loadCapabilities(id);
}

/** The singleton Agents roster tab. */
export const AGENTS_PANEL_ID = 'agents-panel';
/** The singleton tab of the open session's tasks. */
export const TASKS_PANEL_ID = 'tasks-panel';
/**
 * The `task_updated` events that can change the session's task list. The
 * event does not name the session that made the change, so each of these
 * reads the list again.
 */
const SESSION_TASK_EVENTS = new Set(['created', 'updated', 'moved', 'done']);
/** The newest read of the session's tasks; an older answer is dropped. */
let sessionTasksRequest = 0;
/** The newest read or change of the session's wakeup; an older answer is dropped. */
let wakeupRequest = 0;
/** The tab of one agent's transcript. */
export const agentTabId = (agentId: string) => `agent:${agentId}`;
/** At most this many agent tabs stay open (the least recently focused closes). */
export const MAX_AGENT_TABS = 8;
/** The archive skip reason the server gives while agents run in a session. */
const AGENTS_RUNNING_REASON = 'background agents running';
/** The `error` the server answers a refused `agent_subscribe` with (docs/api.md). */
const AGENT_NOT_FOUND = 'agent_not_found';

// When each panel tab was last opened or focused (a counter, not a clock), so
// the agent-tab cap closes the least recently focused one.
const tabFocus = new Map<string, number>();
let focusTick = 0;
const touchTab = (tabId: string) => { tabFocus.set(tabId, ++focusTick); };

interface ChatState {
  sessions: Session[];
  activeSession: string;
  // Not-yet-persisted "new chat" from the + button. Materializes in the API
  // on the first sent message; rendered pinned at the top of the sidebar.
  virtualSession: Session | null;
  // The last new chat that the server created: the temporary id it had here
  // and the id the server gave it. The chat page reads it to put the real id
  // in the address, where the temporary one opens nothing once the chat exists.
  adoptedSession: { temporary: string; real: string } | null;
  // The session on screen when the server does not have it: a link that
  // outlived its session, or a session deleted in another tab. The chat page
  // says so in place of the messages and the composer. It counts only while
  // it equals activeSession, and a session_status for it clears it.
  missingSession: string | null;
  // Per-session unsent input text, keyed by session id (incl. the virtual one).
  drafts: Record<string, string>;
  // Per-session "last seen" moment (ms) + a one-time baseline. A session is
  // "unread" when its updated_at is newer than max(reads[id], readsBaseline).
  reads: Record<string, number>;
  readsBaseline: number;
  messages: ChatMessage[];
  // The server has stored messages before the first loaded row.
  messagesHasMore: boolean;
  // A read of earlier messages runs (see loadEarlierMessages).
  loadingEarlier: boolean;
  // Streaming state — blocks built incrementally
  streamingBlocks: MessageBlock[];
  isStreaming: boolean;
  loading: boolean;
  // Agent activity status
  agentStatus: AgentStatus;
  // Context window usage from last agent turn
  contextUsage: {
    input_tokens: number;
    output_tokens: number;
    cache_creation_input_tokens: number;
    cache_read_input_tokens: number;
    cache_creation_5m_input_tokens?: number;
    cache_creation_1h_input_tokens?: number;
    max_context_tokens: number;
    num_turns: number;
    // Measured after a compact, or the input of the last model call (Codex);
    // the bar shows it instead of its estimate.
    context_tokens?: number;
  } | null;
  backendStatus:{ subtype: string; data: Record<string, unknown> } | null;
  // The model that answers the open chat in place of its own (the provider
  // switched it: a "Model downgraded" marker in the chat), or null while its
  // own model answers. The header's model badge names it. From the session's
  // status on every bind, then kept by `model_changed`.
  servingModel: string | null;
  // The agent no longer has the open chat's earlier messages. From the
  // session's status on every bind.
  historyExpired: boolean;
  // TodoWrite panel state (legacy Claude Code todos)
  currentTodos: TodoItem[];
  // Claude Code 2.1+ task panel state (TaskCreate / TaskUpdate / TaskList)
  currentCCTasks: CCTask[];
  // Per-session quote cards of the composer (selected text and what to do
  // with it), keyed by session id like `drafts`: they are part of a chat's
  // draft and stay with the chat they were made in.
  quoteDrafts: Record<string, QuoteEntry[]>;

  // Side panel — generic tabbed panel for sub-agents, plans, etc.
  panels: PanelTab[];
  activePanelId: string | null;
  panelVisible: boolean;
  panelWidth: number;
  // Conversation reading-column width in px (drag-resizable, persisted to
  // localStorage 'nerve_chat_width'). Default 768 = the previous fixed cap.
  chatWidth: number;
  // Session list (left sidebar) width in px (drag-resizable, persisted to
  // localStorage 'nerve_sidebar_width'). Default 240 = the previous w-60.
  sidebarWidth: number;

  // Pending interactive tool (AskUserQuestion, ask_form, ExitPlanMode, etc.)
  pendingInteraction: {
    interactionId: string;
    interactionType: 'question' | 'form' | 'library_install' | 'plan_exit' | 'plan_enter' | 'command_approval' | 'file_approval' | 'permission_approval';
    toolName: string;
    toolInput: Record<string, unknown>;
    /** The subagent that asked; null (or absent) for the orchestrator. */
    agent?: InteractionAgentRef | null;
  } | null;
  /**
   * Short summaries of plans waiting for a decision, by interaction id: the
   * server writes them with a small model when an `ExitPlanMode` pause
   * starts (`plan_summary`). Live only; history shows the outcome instead.
   */
  planSummaries: Record<string, PlanSummary>;
  /**
   * The plan decision whose Edit was asked for from the chat card: the plan
   * panel's footer opens its editor for it, once (`requestPlanEdit`).
   */
  planEditRequest: string | null;

  // Sidebar collapse (desktop column — persisted)
  sidebarCollapsed: boolean;
  /**
   * Whether the phone-sized off-canvas session drawer is showing. Deliberately
   * separate from `sidebarCollapsed`: that one is a persisted *desktop*
   * preference, so driving the drawer with it would both pop the drawer open on
   * first load and let a phone overwrite the desktop layout. Lives in the store
   * rather than in ChatPage so the global Cmd+K shortcut can open it.
   */
  mobileSidebarOpen: boolean;

  // Modified files tracking
  modifiedFiles: ModifiedFileSummary[];
  modifiedFilesCount: number;
  /** The tasks that the open session created, implemented or updated; null until they load. */
  sessionTasks: SessionTask[] | null;
  /** The last read of `sessionTasks` failed. */
  sessionTasksFailed: boolean;
  /** The turn that the open session has scheduled, or null. */
  sessionWakeup: SessionWakeup | null;

  // Feed pagination: the server sends one page of conversations (page size = sessions.sidebar_page_size, 0 = unlimited) plus every starred session.
  sessionsHasMore: boolean;
  sessionsNextOffset: number;
  // Archived sessions — lazily loaded: fetched when the Archived group expands, dropped on collapse (null = not loaded); archivedCount rides on every GET /api/sessions for the badge.
  archivedSessions: Session[] | null;
  archivedCount: number;
  archivedLoading: boolean;
  archivedHasMore: boolean;
  archivedNextOffset: number;
  // System sessions (cron/hook) — lazily loaded, mirror of archived; kept out of the feed so cron traffic can never crowd the conversation list.
  systemSessions: Session[] | null;
  systemCount: number;
  systemLoading: boolean;
  systemHasMore: boolean;
  systemNextOffset: number;

  // Session search
  searchQuery: string;
  searchResults: Session[] | null;  // null = not searching
  searchLoading: boolean;
  /** Bumped whenever something wants the sidebar search input focused (e.g. Cmd+K).
   *  The sidebar sets it back to 0 when it did that. */
  searchFocusNonce: number;
  // Composer model picker: options from GET /api/models (Anthropic default +
  // locally-installed Ollama models), the server's default id, and the user's
  // current pick (null = use the server default).
  availableModels: { id: string; provider: string; backend: string }[];
  modelDefaults: Record<string, string>;
  // Agent backends for the new-chat selector (claude / codex / antigravity). Codex also
  // lists the Daybreak program of each model that has one (daybreakPrograms)
  // and the models that take Persistent mode (offersPersistent).
  // `fork` is false for a backend whose chats cannot fork (backendCanFork).
  // `compact` is true for a backend whose chats can be compacted on request
  // (backendCanCompact).
  // `side_question` is true for a backend whose chats take `/btw`
  // (backendTakesSideQuestions).
  // `context_window` is true for a backend whose chats can get their own
  // context window (takesContextWindow).
  backendOptions: { id: string; label: string; model: string; models?: string[]; available?: boolean; reason?: string; fork?: boolean; compact?: boolean; side_question?: boolean; context_window?: boolean; daybreak_programs?: Record<string, string>; persistent_models?: string[] }[];
  backendDefault: string | null;
  // Backend picked for the CURRENT virtual (unsent) chat; null = default.
  // Bound at session materialization (ensureRealSession) and reset after.
  newChatBackend: string | null;
  // Review-loop config for the CURRENT virtual chat; null = panel closed.
  // Bound at session materialization (like newChatBackend) and reset after.
  newChatReviewLoop: NewChatReviewLoop | null;
  // Model picked for the CURRENT virtual (unsent) chat, keyed by backend so
  // a Claude pick can't leak into Codex when the backend toggle moves
  // (null/absent = backend default). Bound at session materialization and
  // reset after. Real sessions don't use this — their model lives on the
  // session row (sessions[].model) and is changed via setSessionModel, so
  // a pick in one chat never affects any other chat.
  newChatModels: Record<string, string | null>;
  // The Daybreak switch of the CURRENT virtual (unsent) Codex chat. Bound at
  // session materialization (like newChatBackend) and reset after. A real
  // session's switch lives on its row (sessions[].codex_daybreak) and is
  // changed via setSessionDaybreak.
  newChatDaybreak: boolean;
  // Composer effort picker: the server's interactive default effort and the
  // levels each model accepts, from GET /api/models (`[]` = effort doesn't
  // apply to that model; a model absent from the map takes all levels).
  effortDefault: string | null;
  effortLevels: Record<string, string[]>;
  // Effort picked for the CURRENT virtual (unsent) chat; null = the server's
  // default. Bound at session materialization and reset after, like
  // newChatModels. Real sessions keep theirs on the row (sessions[].effort),
  // changed via setSessionEffort.
  newChatEffort: string | null;
  // The configured context window (agent.context_window), in tokens, from
  // GET /api/models: what a chat left on Default gets. null = the runtime
  // decides.
  contextWindowDefault: number | null;
  // Context window picked for the CURRENT virtual (unsent) chat, in tokens;
  // null = the default. Bound at session materialization and reset after,
  // like newChatEffort. Real sessions keep theirs on the row
  // (sessions[].context_window), changed via setSessionContextWindow.
  newChatContextWindow: number | null;

  loadSessions: () => Promise<void>;
  switchSession: (id: string) => Promise<void>;
  /**
   * Load the messages and the tasks of the open chat again after the socket
   * was down, so that the view shows what happened meanwhile. A call while
   * one runs makes that one read the messages again.
   */
  catchUp: () => Promise<void>;
  /**
   * Read the page of stored messages before the first loaded row of the
   * open chat and put it before the loaded rows. One read at a time.
   * Resolves true when rows were added.
   */
  loadEarlierMessages: () => Promise<boolean>;
  /**
   * Open the unsent new chat, or make one. When the session on screen does
   * not exist (`missingSession`), what was typed for it moves into the new
   * chat, after the text that the unsent chat holds already. `text` goes
   * into the message box in the same way, and is not sent.
   */
  createSession: (text?: string) => Promise<void>;
  /**
   * Materialize the virtual "new chat" in the API and adopt the server-minted
   * id, returning it. No-op (returns the active id unchanged) once the chat is
   * already a real, persisted session. Pass `running: true` when a message is
   * being sent at the same time so the sidebar row shows the spinner instantly.
   */
  ensureRealSession: (running?: boolean) => Promise<string>;
  discardVirtualSession: () => void;
  setDraft: (sessionId: string, text: string) => void;
  /**
   * Write all unsent text to the drafts at once: the composer text, and the
   * messages that wait in the WebSocket queue. Re-entry calls this before the
   * page leaves for the gateway login. Attachments are in memory and are lost.
   */
  keepUnsentWork: () => void;
  markSeen: (sessionId: string) => void;
  /** False when the server did not delete it. */
  deleteSession: (id: string) => Promise<boolean>;
  archiveSession: (id: string) => Promise<void>;
  unarchiveSession: (id: string) => Promise<void>;
  /** Append the next page of conversations to the feed (the '...' row). */
  loadMoreSessions: () => Promise<void>;
  /** Fetch archived sessions: first page when the group opens, next page on '...'. */
  loadArchivedSessions: (more?: boolean) => Promise<void>;
  /** Fetch system sessions: first page when the group opens, next page on '...'. */
  loadSystemSessions: (more?: boolean) => Promise<void>;
  /** Forget a collapsed group's rows so reopening refetches from page 1. */
  clearArchivedSessions: () => void;
  clearSystemSessions: () => void;
  /** Star an archived session: unarchive + star in one PATCH (hook fires). */
  starArchivedSession: (id: string) => Promise<void>;
  renameSession: (id: string, title: string) => Promise<void>;
  /** Retitle a session from what it did (the server's title model). */
  regenerateSessionTitle: (id: string) => Promise<void>;
  toggleStar: (id: string) => Promise<void>;
  /** Re-parent a session (drag onto another) or clear it (null → top-level). */
  setSessionParent: (childId: string, parentId: string | null) => Promise<void>;
  searchSessions: (query: string) => Promise<void>;
  clearSearch: () => void;
  /** Trigger the sidebar to mount + focus the search input (used by Cmd+K). */
  requestSearchFocus: () => void;
  /** Send a message. While a turn streams it goes into that turn where the
   *  runtime can take it, else it is queued on the server; with
   *  `{ queue: true }` it is always queued. `skill` is the id of a skill that
   *  it starts. The agent store tracks it as a pending send meanwhile. Resolves to the id of the session that got the
   *  message, or null when the message could not be sent. */
  sendMessage: (
    content: string,
    fileIds?: string[],
    imageBlocks?: Array<{ url: string; filename: string; media_type: string }>,
    opts?: { queue?: boolean; skill?: string },
  ) => Promise<string | null>;
  /** Start a new chat with the default backend and model, open it and send
   *  `content` to it. The unsent new chat, its draft and its settings stay
   *  as they are. `retryId` is the chat that an earlier call created but
   *  could not send to: while it is in the session list, the call sends to
   *  it and creates no chat. Resolves to the chat and whether the message
   *  was sent, or null when the chat could not be created. */
  startChat: (content: string, retryId?: string) => Promise<{ sessionId: string; sent: boolean } | null>;
  /** Defer a composed prompt into a new session without running the model
   *  now. ``delay`` is one of "30m" | "1h" | "24h" | "none". */
  runLater: (
    content: string,
    delay: string,
    fileIds?: string[],
    imageBlocks?: Array<{ url: string; filename: string; media_type: string }>,
  ) => Promise<void>;
  /** Fetch selectable models for the composer picker (GET /api/models). */
  loadModels: () => Promise<void>;
  setNewChatBackend: (backend: string | null) => void;
  /** Patch (or close with null) the new-chat review-loop panel state. */
  setNewChatReviewLoop: (patch: Partial<NewChatReviewLoop> | null) => void;
  /** Set the model for the current virtual chat (null → server default). */
  setNewChatModel: (backend: string, model: string | null) => void;
  /** Re-point ONE existing session's model (persisted on its row). */
  setSessionModel: (sessionId: string, model: string) => Promise<void>;
  /** Turn Daybreak on or off for the current virtual chat. */
  setNewChatDaybreak: (enabled: boolean) => void;
  /** Turn Daybreak on or off for ONE existing Codex session. The row takes
   *  the server's answer; a refusal shows as an error line in the chat. */
  setSessionDaybreak: (sessionId: string, enabled: boolean) => Promise<void>;
  /** Set the effort for the current virtual chat (null → server default). */
  setNewChatEffort: (effort: string | null) => void;
  /** Re-point ONE existing session's effort (null → server default). */
  setSessionEffort: (sessionId: string, effort: string | null) => Promise<void>;
  /** Set the context window of the current virtual chat, in tokens (null →
   *  the default). */
  setNewChatContextWindow: (tokens: number | null) => void;
  /** Set the context window of ONE existing session, in tokens (null → the
   *  default). The rows take the server's answer. Resolves to null, or to
   *  the reason of a refusal. The reason also shows as an error line in the
   *  chat, unless `quiet`: the caller shows it then. */
  setSessionContextWindow: (sessionId: string, tokens: number | null, quiet?: boolean) => Promise<string | null>;
  /** Turn Langfuse tracing on or off for ONE session. The rows take the
   *  server's answer; a refusal shows as an error line in the chat. Resolves
   *  to whether the server stored the change. */
  setSessionLangfuseTrace: (sessionId: string, enabled: boolean) => Promise<boolean>;
  /** Stop the turn (agents keep running where the runtime allows it). */
  stopSession: () => Promise<void>;
  handleWSMessage: (msg: WSMessage) => void;
  /** Add a quote card to the draft of the chat on screen. */
  addQuote: (text: string, action: QuoteAction) => void;
  /** Remove a quote card from the draft of the chat on screen. */
  removeQuote: (id: string) => void;
  /** Change the instruction of a quote card of the chat on screen. */
  updateQuoteInstruction: (id: string, instruction: string) => void;
  /** Drop the quote cards of one chat (they were sent). */
  clearQuotes: (sessionId: string) => void;
  // Side panel actions
  openPanelTab: (tab: PanelTab) => void;
  closePanelTab: (tabId: string) => void;
  focusPanelTab: (tabId: string) => void;
  updatePanelTab: (tabId: string, updates: Partial<PanelTab>) => void;
  togglePanel: () => void;
  setPanelWidth: (width: number) => void;
  setChatWidth: (width: number) => void;
  setSidebarWidth: (width: number) => void;
  pruneCompletedTabs: () => void;
  /** Open (or focus) the Agents roster tab; `focus` also focuses its list. */
  openAgentsPanel: (focus?: boolean) => void;
  /** Hide the panel when the Agents tab is showing, else open it focused. */
  toggleAgentsPanel: () => void;
  /** Open (or focus) one agent's transcript tab and start streaming it. */
  openAgentTab: (agentId: string) => void;
  // Interactions
  /**
   * Answer the pending interaction: AskUserQuestion's `{question: "labels"}`,
   * ask_form's `{answers: {id: string | string[]}}`, null to just continue.
   */
  answerInteraction: (result: Record<string, unknown> | null) => void;
  denyInteraction: (message?: string) => void;
  /** Ask the plan panel's footer to open its editor for this plan decision. */
  requestPlanEdit: (interactionId: string) => void;
  /** The footer took the edit request (or it no longer applies). */
  clearPlanEditRequest: () => void;
  toggleSidebar: () => void;
  setMobileSidebarOpen: (open: boolean) => void;
  /** Show/hide the session list, whichever form it takes on this viewport. */
  toggleSessionList: () => void;
  /** Make sure the session list is on screen (Cmd+K, before focusing search). */
  revealSessionList: () => void;
  // Modified files
  fetchModifiedFiles: (sessionId: string) => Promise<void>;
  openFilesPanel: () => void;
  // Tasks of the session
  fetchSessionTasks: (sessionId: string) => Promise<void>;
  /** Open (or focus) the Tasks tab, and read the list again. */
  openTasksPanel: () => void;
  /**
   * Read the scheduled turn of the open session. With `pending` false the
   * server said that there is none, and nothing is read.
   */
  loadWakeup: (sessionId: string, pending?: boolean) => Promise<void>;
  /** Cancel the scheduled turn on screen. Resolves false when that failed. */
  cancelWakeup: () => Promise<boolean>;
}

/**
 * Rebuild the unsent chat from its persisted id, if there is one. Dropped
 * unless it still has a draft (text or quote cards) — a restored empty
 * "New chat" is just noise in the sidebar, and the whole point of restoring
 * is the unsent draft.
 */
function restoreVirtualSession(): Session | null {
  const stored = loadVirtualSession();
  if (!stored) return null;
  if (!hasUnsentDraft({ drafts: loadDrafts(), quoteDrafts: loadQuoteDrafts() }, stored.id)) {
    clearVirtualSession();
    return null;
  }
  return {
    id: stored.id, title: '', source: 'web', status: 'created',
    updated_at: stored.created, is_running: false,
  };
}

export const useChatStore = create<ChatState>((set, get) => ({
  sessions: [],
  sessionsHasMore: false,
  sessionsNextOffset: 0,
  archivedSessions: null,
  archivedCount: 0,
  archivedLoading: false,
  archivedHasMore: false,
  archivedNextOffset: 0,
  systemSessions: null,
  systemCount: 0,
  systemLoading: false,
  systemHasMore: false,
  systemNextOffset: 0,
  activeSession: '',
  // Rehydrated too: an unsent chat's id is the key its draft is stored under,
  // so losing the id on reload orphaned the draft. Restoring it brings the
  // half-written prompt back with the chat.
  virtualSession: restoreVirtualSession(),
  adoptedSession: null,
  missingSession: null,
  // Rehydrated from localStorage so unsent composer text survives a reload.
  drafts: loadDrafts(),
  // Read/unread tracking (client-only): per-session last-seen stamps + the
  // first-run baseline that keeps pre-existing sessions from all showing unread.
  reads: loadReads(),
  readsBaseline: loadBaseline(),
  messages: [],
  messagesHasMore: false,
  loadingEarlier: false,
  streamingBlocks: [],
  isStreaming: false,
  loading: false,
  agentStatus: { state: 'idle' },
  contextUsage: null,
  backendStatus: null,
  servingModel: null,
  historyExpired: false,
  currentTodos: [],
  currentCCTasks: [],
  // Rehydrated from localStorage with the drafts they belong to.
  quoteDrafts: loadQuoteDrafts(),
  panels: [],
  activePanelId: null,
  panelVisible: false,
  panelWidth: parseFloat(localStorage.getItem('nerve_panel_width') || '45'),
  chatWidth: parseFloat(localStorage.getItem('nerve_chat_width') || '768'),
  sidebarWidth: parseFloat(localStorage.getItem('nerve_sidebar_width') || '240'),
  pendingInteraction: null,
  planSummaries: {},
  planEditRequest: null,
  sidebarCollapsed: localStorage.getItem('nerve_sidebar_collapsed') === 'true',
  mobileSidebarOpen: false,
  modifiedFiles: [],
  modifiedFilesCount: 0,
  sessionTasks: null,
  sessionTasksFailed: false,
  sessionWakeup: null,
  searchQuery: '',
  searchResults: null,
  searchLoading: false,
  searchFocusNonce: 0,
  availableModels: [],
  modelDefaults: {},
  backendOptions: [],
  backendDefault: null,
  newChatBackend: null,
  newChatReviewLoop: null,
  newChatModels: {},
  newChatDaybreak: false,
  effortDefault: null,
  effortLevels: {},
  newChatEffort: null,
  contextWindowDefault: null,
  newChatContextWindow: null,

  addQuote: (text: string, action: QuoteAction) => {
    const sessionId = get().activeSession;
    if (!sessionId) return;
    // A random id: the cards of a reload must not share one with a new card.
    const quote = { id: randomUUID(), text, action, instruction: QUOTE_DEFAULTS[action] };
    set(s => ({ quoteDrafts: putQuotes(s.quoteDrafts, sessionId, [...(s.quoteDrafts[sessionId] ?? []), quote]) }));
  },
  removeQuote: (id: string) => set(s => ({
    quoteDrafts: putQuotes(s.quoteDrafts, s.activeSession, (s.quoteDrafts[s.activeSession] ?? []).filter(q => q.id !== id)),
  })),
  updateQuoteInstruction: (id: string, instruction: string) => set(s => ({
    quoteDrafts: putQuotes(s.quoteDrafts, s.activeSession,
      (s.quoteDrafts[s.activeSession] ?? []).map(q => q.id === id ? { ...q, instruction } : q)),
  })),
  clearQuotes: (sessionId: string) => set(s => ({ quoteDrafts: putQuotes(s.quoteDrafts, sessionId, []) })),

  // ------------------------------------------------------------------ //
  //  Side panel actions                                                  //
  // ------------------------------------------------------------------ //

  openPanelTab: (tab: PanelTab) => {
    const s = get();
    const existing = s.panels.find(p => p.id === tab.id);
    touchTab(tab.id);
    if (existing) {
      // Tab already exists — just focus it
      set({ activePanelId: tab.id, panelVisible: true });
    } else {
      set({
        panels: [...s.panels, tab],
        activePanelId: tab.id,
        panelVisible: true,
      });
      // Auto-prune after adding
      get().pruneCompletedTabs();
    }
  },

  closePanelTab: (tabId: string) => {
    tabFocus.delete(tabId);
    const closing = get().panels.find(p => p.id === tabId);
    if (closing?.type === 'agent' && closing.agentId) {
      useAgentStore.getState().closeTranscript(closing.agentId);
    }
    set(s => {
      const remaining = s.panels.filter(p => p.id !== tabId);
      let nextActive = s.activePanelId;
      if (s.activePanelId === tabId) {
        const idx = s.panels.findIndex(p => p.id === tabId);
        nextActive = remaining[Math.min(idx, remaining.length - 1)]?.id || null;
      }
      return {
        panels: remaining,
        activePanelId: nextActive,
        panelVisible: remaining.length > 0 ? s.panelVisible : false,
      };
    });
  },

  focusPanelTab: (tabId: string) => {
    touchTab(tabId);
    set({ activePanelId: tabId, panelVisible: true });
  },

  updatePanelTab: (tabId: string, updates: Partial<PanelTab>) => {
    set(s => ({
      panels: s.panels.map(p => p.id === tabId ? { ...p, ...updates } : p),
    }));
  },

  togglePanel: () => {
    set(s => ({ panelVisible: !s.panelVisible }));
  },

  setPanelWidth: (width: number) => {
    const clamped = Math.max(20, Math.min(65, width));
    localStorage.setItem('nerve_panel_width', String(clamped));
    set({ panelWidth: clamped });
  },

  setChatWidth: (width: number) => {
    // Clamp to a readable band (~60 chars min, very wide max). Mirrors the
    // setPanelWidth persistence pattern above.
    const clamped = Math.max(480, Math.min(2000, width));
    localStorage.setItem('nerve_chat_width', String(clamped));
    set({ chatWidth: clamped });
  },

  setSidebarWidth: (width: number) => {
    const clamped = Math.max(180, Math.min(480, width));
    localStorage.setItem('nerve_sidebar_width', String(clamped));
    set({ sidebarWidth: clamped });
  },

  pruneCompletedTabs: () => {
    // Only result tabs of old history (subagent) and plans are pruned; the
    // Agents, agent, workflow and files tabs stay until closed.
    set(s => {
      const completed = s.panels.filter(p =>
        (p.type === 'subagent' || p.type === 'plan') && (p.status === 'complete' || p.status === 'error'));
      if (completed.length <= MAX_COMPLETED_TABS) return {};
      // Keep the most recent completed tabs
      const sorted = [...completed].sort((a, b) => (b.completedAt || 0) - (a.completedAt || 0));
      const drop = new Set(sorted.slice(MAX_COMPLETED_TABS).map(p => p.id));
      // Never prune the focused tab
      if (s.activePanelId) drop.delete(s.activePanelId);
      return { panels: s.panels.filter(p => !drop.has(p.id)) };
    });
  },

  openAgentsPanel: (focus = false) => {
    get().openPanelTab({
      id: AGENTS_PANEL_ID,
      type: 'agents',
      label: 'Agents',
      subagentType: 'agents',
      description: '',
      content: null,
      prompt: '',
      streaming: false,
      status: 'running',
      startedAt: Date.now(),
      blocks: [],
    });
    if (focus) useAgentStore.getState().requestFocus();
  },

  toggleAgentsPanel: () => {
    const s = get();
    if (s.panelVisible && s.activePanelId === AGENTS_PANEL_ID) set({ panelVisible: false });
    else get().openAgentsPanel(true);
  },

  openAgentTab: (agentId: string) => {
    const tabId = agentTabId(agentId);
    if (get().panels.some(p => p.id === tabId)) {
      get().focusPanelTab(tabId);
    } else {
      const view = useAgentStore.getState().agents[agentId];
      get().openPanelTab({
        id: tabId,
        type: 'agent',
        agentId,
        label: view?.label ?? agentId,
        subagentType: view?.agent_type ?? view?.kind ?? 'agent',
        description: view?.description ?? '',
        model: view?.model ?? undefined,
        content: null,
        prompt: '',
        streaming: false,
        status: 'running',
        startedAt: Date.now(),
        blocks: [],
      });
      // Close the least recently focused agent tabs past the cap (never the
      // one just opened, which is the active tab).
      const s = get();
      const agentTabs = s.panels.filter(p => p.type === 'agent');
      if (agentTabs.length > MAX_AGENT_TABS) {
        const victims = agentTabs
          .filter(p => p.id !== s.activePanelId)
          .sort((a, b) => (tabFocus.get(a.id) ?? 0) - (tabFocus.get(b.id) ?? 0))
          .slice(0, agentTabs.length - MAX_AGENT_TABS);
        for (const victim of victims) get().closePanelTab(victim.id);
      }
    }
    void useAgentStore.getState().openTranscript(agentId);
  },

  // ------------------------------------------------------------------ //
  //  Interactions                                                        //
  // ------------------------------------------------------------------ //

  answerInteraction: (result: Record<string, unknown> | null) => {
    const pending = get().pendingInteraction;
    if (!pending) return;
    ws.answerInteraction(get().activeSession, pending.interactionId, result);
    set({ pendingInteraction: null });
    // Panel cleanup is handled by the SidePanel component (closePanelTab on approve)
  },

  denyInteraction: (message?: string) => {
    const pending = get().pendingInteraction;
    if (!pending) return;
    ws.answerInteraction(get().activeSession, pending.interactionId, null, true, message || '');
    set({ pendingInteraction: null });
  },

  requestPlanEdit: (interactionId: string) => set({ planEditRequest: interactionId }),

  clearPlanEditRequest: () => set({ planEditRequest: null }),

  toggleSidebar: () => {
    const next = !get().sidebarCollapsed;
    localStorage.setItem('nerve_sidebar_collapsed', String(next));
    set({ sidebarCollapsed: next });
  },

  setMobileSidebarOpen: (open: boolean) => set({ mobileSidebarOpen: open }),

  // Both entry points below branch on the viewport so that the header button
  // and the keyboard shortcuts stay in agreement — and so neither writes the
  // persisted desktop preference from a phone.
  toggleSessionList: () => {
    if (isMobileViewport()) set({ mobileSidebarOpen: !get().mobileSidebarOpen });
    else get().toggleSidebar();
  },

  revealSessionList: () => {
    if (isMobileViewport()) set({ mobileSidebarOpen: true });
    else if (get().sidebarCollapsed) get().toggleSidebar();
  },

  // ------------------------------------------------------------------ //
  //  Modified files                                                       //
  // ------------------------------------------------------------------ //

  fetchModifiedFiles: async (sessionId: string) => {
    try {
      const data = await api.getModifiedFiles(sessionId);
      set({
        modifiedFiles: data.files,
        modifiedFilesCount: data.files.length,
      });
    } catch {
      // Silently fail — modified files is non-critical
    }
  },

  openFilesPanel: () => {
    const s = get();
    const existing = s.panels.find(p => p.id === 'files-panel');
    if (existing) {
      set({ activePanelId: 'files-panel', panelVisible: true });
    } else {
      get().openPanelTab({
        id: 'files-panel',
        type: 'files',
        label: 'Files',
        subagentType: 'files',
        description: '',
        content: null,
        prompt: '',
        streaming: false,
        status: 'complete',
        startedAt: Date.now(),
        blocks: [],
      });
    }
  },

  // ------------------------------------------------------------------ //
  //  Tasks of the session                                                //
  // ------------------------------------------------------------------ //

  fetchSessionTasks: async (sessionId: string) => {
    // A new chat is not on the server until its first message.
    if (!sessionId || sessionId === get().virtualSession?.id) return;
    const request = ++sessionTasksRequest;
    const current = () => request === sessionTasksRequest && get().activeSession === sessionId;
    try {
      const { tasks } = await api.getSessionTasks(sessionId);
      if (current()) set({ sessionTasks: tasks, sessionTasksFailed: false });
    } catch {
      if (current()) set({ sessionTasksFailed: true });
    }
  },

  openTasksPanel: () => {
    get().openPanelTab({
      id: TASKS_PANEL_ID,
      type: 'tasks',
      label: 'Tasks',
      subagentType: 'tasks',
      description: '',
      content: null,
      prompt: '',
      streaming: false,
      status: 'complete',
      startedAt: Date.now(),
      blocks: [],
    });
    void get().fetchSessionTasks(get().activeSession);
  },

  // ------------------------------------------------------------------ //
  //  Scheduled turn of the session                                       //
  // ------------------------------------------------------------------ //

  loadWakeup: async (sessionId, pending = true) => {
    // A new chat is not on the server until its first message.
    if (!sessionId || sessionId === get().virtualSession?.id) return;
    const request = ++wakeupRequest;
    if (!pending) {
      set({ sessionWakeup: null });
      return;
    }
    try {
      const { wakeup } = await api.getWakeup(sessionId);
      if (request === wakeupRequest && get().activeSession === sessionId) {
        set({ sessionWakeup: wakeup ?? null });
      }
    } catch (e) {
      console.error('Failed to read the scheduled turn:', e);
    }
  },

  cancelWakeup: async () => {
    const { activeSession: sessionId, sessionWakeup: wakeup } = get();
    if (!wakeup) return true;
    try {
      await api.cancelWakeup(sessionId, wakeup.id);
    } catch (e) {
      if (apiErrorCode(e) !== 'wakeup_not_pending') {
        console.error('Failed to cancel the scheduled turn:', e);
        return false;
      }
      // It fired, or another one took its place: show what is scheduled now.
      if (get().activeSession === sessionId) await get().loadWakeup(sessionId);
      return true;
    }
    if (get().sessionWakeup?.id === wakeup.id) {
      wakeupRequest++;
      set({ sessionWakeup: null });
    }
    return true;
  },

  // ------------------------------------------------------------------ //
  //  Session management                                                  //
  // ------------------------------------------------------------------ //

  loadSessions: async () => {
    try {
      // Prior paged-in conversation depth (excludes starred, which arrive in full on page 1).
      const prevDepth = get().sessionsNextOffset;
      const { sessions, archived_count, system_count, has_more, next_offset } = await api.listSessions();
      set({
        sessions,
        archivedCount: archived_count ?? 0,
        systemCount: system_count ?? 0,
        sessionsHasMore: !!has_more,
        sessionsNextOffset: next_offset ?? sessions.length,
      });
      // Restore the depth the user had paged to, so a refresh never collapses the feed to page 1.
      while (get().sessionsHasMore && get().sessionsNextOffset < prevDepth) {
        await get().loadMoreSessions();
      }
      // Keep an OPEN lazy group fresh by refetching its first page; a collapsed group stays unfetched.
      if (get().archivedSessions !== null) {
        get().loadArchivedSessions();
      }
      if (get().systemSessions !== null) {
        get().loadSystemSessions();
      }
      // Reclaim drafts whose session is gone — but never the active chat or an unsent one.
      const keep = new Set(get().sessions.map(s => s.id));
      const { activeSession, virtualSession } = get();
      if (activeSession) keep.add(activeSession);
      if (virtualSession) keep.add(virtualSession.id);
      pruneDrafts(keep);
    } catch (e) {
      console.error('Failed to load sessions:', e);
    }
  },

  switchSession: async (id: string) => {
    // The composer writes its text to the draft a moment after the last
    // keystroke. A write that still waits is done before the chat changes:
    // a new chat with text typed a moment ago is not an untouched one, which
    // the code below would discard.
    writeDelayedDraft?.();
    // Opening a session marks whatever you're leaving as read — you've now seen
    // its latest content (the incoming session is marked on the real path below).
    const leaving = get().activeSession;
    if (leaving && leaving !== id) get().markSeen(leaving);
    // Leaving an untouched (empty-draft) virtual chat discards it, so the
    // sidebar never accumulates empty "New chat" entries. A filled
    // review-loop form counts as touched — don't silently drop it.
    const vs = get().virtualSession;
    const rl = get().newChatReviewLoop;
    const rlDirty = !!(rl && (rl.goal.trim() || rl.verifier.trim()));
    if (vs && get().activeSession === vs.id && id !== vs.id
        && !hasUnsentDraft(get(), vs.id) && !rlDirty) {
      clearVirtualSession();
      set((s) => {
        const drafts = { ...s.drafts };
        delete drafts[vs.id];
        // The next new chat starts with Daybreak off.
        return { virtualSession: null, newChatDaybreak: false, drafts };
      });
    }
    if (id === get().activeSession && get().messages.length > 0) return;
    discardStreamDeltas();
    tabFocus.clear();
    set({ ...emptyChatView(), activeSession: id, missingSession: null, loading: true });
    // The agent roster follows the view (it unsubscribes the old transcripts).
    useAgentStore.getState().reset(id);
    // A virtual chat isn't known to the server (it's created on first send),
    // so don't announce a switch to it — that would raise "Session not found"
    // and drop the socket. The active-session event guard isolates the view
    // from the previously-bound session, and there's nothing to fetch.
    if (id === get().virtualSession?.id) {
      set({ loading: false });
      return;
    }
    // Real session opened → mark it read (R1: auto-clear its unread marker).
    get().markSeen(id);
    ws.switchSession(id);
    // The roster also rides on session_status; the REST snapshot covers a
    // socket that is still connecting (the rev merge makes the order moot).
    void useAgentStore.getState().loadSnapshot(id);
    void get().loadWakeup(id);
    // Note: opening a chat deliberately does NOT touch updated_at (locally or
    // server-side) — updated_at means "last message activity", so browsing
    // never reorders the session list.
    const endsBefore = turnEndCount();
    const read = ++historyReads;
    try {
      const data = await api.getMessages(id);
      // The person opened another chat while this one's history was on its
      // way: the answer is not that chat's, and must not take its place.
      if (get().activeSession !== id) return;
      // A catch-up that started later showed a newer history already.
      if (!takeHistoryRead(id, read)) {
        set({ loading: false });
        return;
      }
      const hydrated = data.messages.map(hydrateMessage);
      const update: Record<string, unknown> = {
        // The rows that steered messages made in the running turn are stored
        // at its end: the replay may have made them before this read.
        messages: [...hydrated, ...get().messages.filter(m => m.livePart)],
        messagesHasMore: !!data.has_more,
        loading: false,
      };
      // Restore context usage from last turn (for context bar). The replay of
      // the running turn can have set a newer context use: it stays.
      if (data.last_usage) {
        const stored = contextUsageFrom(data.last_usage);
        const live = get().isStreaming ? get().contextUsage : null;
        update.contextUsage = live?.context_tokens != null
          ? withLiveContext(stored, live.context_tokens, live.max_context_tokens)
          : stored;
      }
      const history = withHistoryCalls(hydrated, data.history_calls);
      // Restore todos from last TodoWrite call in history (legacy)
      update.currentTodos = extractTodosFromMessages(history);
      // Restore Claude Code 2.1+ task panel from history
      update.currentCCTasks = extractCCTasksFromMessages(history);
      set(update);
      // A turn ended during the read: its rows are newer than the read.
      if (turnEndCount() !== endsBefore) void get().catchUp();
      // Fetch the modified files and the tasks of this session (non-blocking)
      get().fetchModifiedFiles(id);
      void get().fetchSessionTasks(id);
    } catch {
      if (get().activeSession === id) set({ loading: false });
    }
  },

  catchUp: async () => {
    const session = get().activeSession;
    if (!session || session === get().virtualSession?.id) return;
    if (catchUpRun?.session === session) {
      catchUpRun.again = true;
      return;
    }
    const run = { session, again: false };
    catchUpRun = run;
    // The task events sent while the socket was down are lost too.
    void get().fetchSessionTasks(session);
    void get().loadWakeup(session);
    try {
      // Live events can change the rows during the read. Then the read can
      // be older than the rows on screen, so read again.
      for (let attempt = 0; attempt < 3; attempt++) {
        run.again = false;
        const before = get().messages;
        const read = ++historyReads;
        let data: Awaited<ReturnType<typeof api.getMessages>>;
        try {
          data = await api.getMessages(session);
        } catch (e) {
          console.error('Failed to load messages:', e);
          return;
        }
        if (get().activeSession !== session) return;
        if (run.again || get().messages !== before) continue;
        // The read is the newest page. When it starts at a loaded row, the
        // loaded rows before it are read again too; else the page replaces
        // them all.
        const page = data.messages.map(hydrateMessage);
        const older = rowsBeforePage(page, before);
        if (sameRows([...(older ?? []), ...mergeCatchUp(page, before, get().isStreaming)], before)) return;
        // The server can change a stored row later (a late tool result, a
        // workflow snapshot), so read the pages before the newest page back
        // to the first loaded stored row.
        const first = older?.[0]?.id;
        let stored = page;
        let hasMore = !!data.has_more;
        let changed = false;
        let failed = false;
        while (first != null && hasMore && !stored.some(m => m.id === first)) {
          const cursor = stored[0]?.id;
          if (cursor == null) break;
          let earlier: Awaited<ReturnType<typeof api.getMessages>> | null = null;
          try {
            earlier = await api.getMessages(session, cursor);
          } catch (e) {
            console.error('Failed to load messages:', e);
          }
          if (get().activeSession !== session) return;
          if (run.again || get().messages !== before) {
            changed = true;
            break;
          }
          if (!earlier) {
            failed = true;
            break;
          }
          stored = [...earlier.messages.map(hydrateMessage), ...stored];
          hasMore = !!earlier.has_more;
        }
        if (changed) continue;
        let update: Partial<ChatState>;
        if (failed) {
          // Without the earlier pages, the loaded rows before the newest
          // page stay as they are.
          update = { messages: [...(older ?? []), ...mergeCatchUp(page, before, get().isStreaming)] };
        } else {
          // The rows before the first loaded row stay out of the view.
          const start = first == null ? -1 : stored.findIndex(m => m.id === first);
          const merged = mergeCatchUp(start > 0 ? stored.slice(start) : stored, before, get().isStreaming);
          update = { messages: merged, messagesHasMore: start > 0 || hasMore };
        }
        // While a turn runs, its replayed events own the todos and the usage.
        if (!get().isStreaming) {
          if (data.last_usage) update.contextUsage = contextUsageFrom(data.last_usage);
          const history = withHistoryCalls(page, data.history_calls);
          update.currentTodos = extractTodosFromMessages(history);
          update.currentCCTasks = extractCCTasksFromMessages(history);
        }
        if (!takeHistoryRead(session, read)) return;
        set(update);
        get().fetchModifiedFiles(session);
        return;
      }
    } finally {
      if (catchUpRun === run) catchUpRun = null;
    }
  },

  loadEarlierMessages: async () => {
    const { activeSession: session, messagesHasMore, loadingEarlier, messages } = get();
    const before = messages.find(m => m.id != null)?.id;
    if (!session || !messagesHasMore || loadingEarlier || before == null) return false;
    const run = {};
    earlierRun = run;
    set({ loadingEarlier: true });
    try {
      const data = await api.getMessages(session, before);
      // Another chat opened, or a catch-up replaced the rows meanwhile.
      const current = get().messages;
      if (get().activeSession !== session || current.find(m => m.id != null)?.id !== before) return false;
      const loaded = new Set(current.map(m => m.id));
      const older = data.messages.map(hydrateMessage).filter(m => !loaded.has(m.id));
      set({ messages: [...older, ...current], messagesHasMore: !!data.has_more });
      return older.length > 0;
    } catch (e) {
      console.error('Failed to load earlier messages:', e);
      return false;
    } finally {
      if (earlierRun === run) {
        earlierRun = null;
        if (get().activeSession === session) set({ loadingEarlier: false });
      }
    }
  },

  createSession: async (text = '') => {
    // The + button no longer hits the API: it mints a local "virtual" chat
    // that's created server-side (POST) only on its first message, then adopts
    // the server id. Reuse an existing unsent one rather than stacking empty
    // chats. The temp id is a full UUID so it never collides with a real
    // server id (uuid4()[:8]) and is never sent to the backend.
    //
    // What was typed for a session that does not exist has no chat to wait
    // in: it moves into the new chat, and so do the quote cards. The composer
    // reads a chat's draft when the chat opens, so the text goes into the
    // draft before the switch.
    const from = get().activeSession;
    const missing = !!from && get().missingSession === from;
    const typed = missing ? (get().drafts[from] ?? '') : '';
    const quoted = missing ? (get().quoteDrafts[from] ?? []) : [];
    const addToDraft = (to: string, more: string) => {
      if (!more.trim()) return;
      const own = get().drafts[to] ?? '';
      get().setDraft(to, own.trim() ? `${own}\n\n${more}` : more);
    };
    const moveTyped = (to: string) => {
      if (to === from) return;
      if (typed.trim()) {
        addToDraft(to, typed);
        get().setDraft(from, '');
      }
      if (quoted.length) {
        set(s => ({
          quoteDrafts: putQuotes(
            putQuotes(s.quoteDrafts, to, [...(s.quoteDrafts[to] ?? []), ...quoted]), from, [],
          ),
        }));
      }
    };
    const existing = get().virtualSession;
    if (existing) {
      moveTyped(existing.id);
      if (get().activeSession !== existing.id) {
        addToDraft(existing.id, text);
        await get().switchSession(existing.id);
      } else if (text) {
        // The composer reads the draft of a chat only when the chat opens.
        useAgentStore.getState().prefillComposer(text);
      }
      return;
    }
    const id = randomUUID();
    const now = new Date().toISOString();
    const virtual: Session = {
      id, title: '', source: 'web', status: 'created',
      updated_at: now, is_running: false,
    };
    // Persist the id: it's the key this chat's draft is written under, and
    // without it on disk a reload strands the draft under an id nothing
    // remembers.
    persistVirtualSession(id, now);
    set({ virtualSession: virtual });
    moveTyped(id);
    addToDraft(id, text);
    await get().switchSession(id);
  },

  ensureRealSession: async (running = false) => {
    const session = get().activeSession;
    const vs = get().virtualSession;
    // Already a real, persisted session (or no virtual chat) — nothing to do.
    if (!vs || vs.id !== session) return session;
    // Create it server-side (deferred from the + click) and adopt the
    // server-minted id, so anything needing a persisted session — the first
    // message OR a file upload before it — targets a real row, not the
    // client-only temp id (which the backend has never seen → 404).
    const rl = get().newChatReviewLoop;
    const rlPayload = rl && rl.goal.trim() && rl.verifier.trim()
      ? {
          goal: rl.goal.trim(),
          verifier: rl.verifier.trim(),
          ...(rl.budget.trim() && !isNaN(parseFloat(rl.budget)) ? { budget_usd: parseFloat(rl.budget) } : {}),
          ...(rl.maxIterations.trim() && !isNaN(parseInt(rl.maxIterations, 10)) ? { max_iterations: parseInt(rl.maxIterations, 10) } : {}),
          // Always sent: an explicit UI "no" must override an operator-
          // configured ask/auto default.
          criteria_adoption: rl.adoption,
          ...(rl.implementerEngine || rl.implementerModel ? {
            implementer: {
              ...(rl.implementerEngine ? { engine: rl.implementerEngine } : {}),
              ...(rl.implementerModel ? { model: rl.implementerModel } : {}),
            },
          } : {}),
          ...(rl.verifierEngine || rl.verifierModel ? {
            verifier_leg: {
              ...(rl.verifierEngine ? { engine: rl.verifierEngine } : {}),
              ...(rl.verifierModel ? { model: rl.verifierModel } : {}),
            },
          } : {}),
        }
      : null;
    // The loop's workdir rides the session-level cwd (the loop inherits the
    // observer session's cwd server-side); only sent when a loop is bound.
    const rlCwd = rlPayload && rl ? rl.cwd.trim() || undefined : undefined;
    // Composer's model pick for the chosen backend — sent at creation so
    // the session row (and the header badge) carries it from the start,
    // instead of the backend default until the first turn resolves it.
    const effBackend = get().newChatBackend ?? get().backendDefault ?? 'claude';
    const pickedModel = get().newChatModels[effBackend] ?? undefined;
    // The composer's Daybreak switch, dropped when the model has no program.
    const daybreak = newChatHasDaybreak(get(), get().newChatBackend, pickedModel);
    // Same for the effort pick: the session row carries it from creation.
    // A Persistent pick goes only with a backend and a model that offer it.
    const pickedEffort = newChatEffortFor(get(), get().newChatBackend, pickedModel) ?? undefined;
    // And for the context window: the first turn already runs with it.
    const pickedWindow = newChatContextWindowFor(get(), get().newChatBackend);
    const real: Session = await api.createSession(
      undefined, get().newChatBackend, rlCwd, rlPayload, pickedModel, daybreak, pickedEffort,
      pickedWindow,
    );
    // The composer writes its text to the draft a moment after the last
    // keystroke, so the draft can be older than the composer: text typed
    // right before a pasted file, or while the server created the chat. The
    // draft is carried to the real id below and the composer reloads from
    // it, so a write that still waits is done first. Left to its timer, it
    // would also land under the temporary id, which nothing shows any more.
    writeDelayedDraft?.();
    set((state) => {
      const drafts = { ...state.drafts };
      // Carry any unsent draft text across to the real id so the composer,
      // which reloads from drafts[activeSession] on id change, doesn't blank.
      const carried = drafts[vs.id];
      delete drafts[vs.id];
      if (carried !== undefined) drafts[real.id] = carried;
      // Mirror the carry in storage: the temp id's key is dead; the real id
      // now owns the draft.
      removeDraft(vs.id);
      if (carried) persistDraft(real.id, carried);
      // The quote cards of the draft go to the real id with its text.
      const quoteDrafts = { ...state.quoteDrafts };
      const carriedQuotes = quoteDrafts[vs.id];
      delete quoteDrafts[vs.id];
      if (carriedQuotes) {
        quoteDrafts[real.id] = carriedQuotes;
        persistQuoteDraft(real.id, carriedQuotes);
      }
      // The chat is real now — nothing left to restore on reload.
      clearVirtualSession();
      return {
        // Don't yank the view if the user navigated away during the POST.
        ...(state.activeSession === vs.id ? { activeSession: real.id } : {}),
        virtualSession: null,
        adoptedSession: { temporary: vs.id, real: real.id },
        newChatBackend: null,  // bound into the created session; reset for the next chat
        newChatModels: {},     // ditto — the pick now lives on the session row
        newChatDaybreak: false,   // ditto — the switch now lives on the session row
        newChatEffort: null,   // ditto
        newChatContextWindow: null,  // ditto
        newChatReviewLoop: null,  // ditto — the loop (if any) is now running server-side
        drafts,
        quoteDrafts,
        // POST /api/sessions returns a partial row (no updated_at); fill the
        // fields the sidebar needs so date-grouping doesn't choke.
        sessions: [
          { ...real, title: 'New chat', is_running: running, updated_at: new Date().toISOString() },
          ...state.sessions,
        ],
      };
    });
    // The agent roster now belongs to the server's id.
    if (get().activeSession === real.id) adoptAgentSession(real.id);
    return real.id;
  },

  discardVirtualSession: () => {
    const vs = get().virtualSession;
    if (!vs) return;
    set({
      newChatBackend: null, newChatModels: {}, newChatDaybreak: false, newChatEffort: null,
      newChatContextWindow: null, newChatReviewLoop: null,
    });
    removeDraft(vs.id);
    clearVirtualSession();
    set((s) => {
      const drafts = { ...s.drafts };
      delete drafts[vs.id];
      return { virtualSession: null, drafts, quoteDrafts: putQuotes(s.quoteDrafts, vs.id, []) };
    });
    // If it was the active chat, fall back to the most recent real session.
    if (get().activeSession === vs.id) {
      const remaining = get().sessions;
      if (remaining.length > 0) get().switchSession(remaining[0].id);
      else {
        set({ activeSession: '', messages: [] });
        useAgentStore.getState().reset(null);
      }
    }
  },

  setDraft: (sessionId: string, text: string) =>
    set((s) => {
      persistDraft(sessionId, text);
      return { drafts: { ...s.drafts, [sessionId]: text } };
    }),

  keepUnsentWork: () => {
    flushComposer?.();
    const queued = ws.takePendingMessages();
    if (queued.length === 0) return;
    const drafts = { ...get().drafts };
    const bySession = new Map<string, string[]>();
    for (const { session_id, content } of queued) {
      if (!content.trim()) continue;
      bySession.set(session_id, [...(bySession.get(session_id) ?? []), content]);
    }
    for (const [sessionId, texts] of bySession) {
      // The queued messages are older than the text in the composer, so they
      // come first.
      const current = drafts[sessionId];
      const text = [...texts, ...(current?.trim() ? [current] : [])].join('\n\n');
      drafts[sessionId] = text;
      persistDraft(sessionId, text);
    }
    set({ drafts });
  },

  markSeen: (sessionId: string) => {
    if (!sessionId) return;
    const now = Date.now();
    persistRead(sessionId, now);
    set((s) => ({ reads: { ...s.reads, [sessionId]: now } }));
  },

  deleteSession: async (id: string) => {
    try {
      await api.deleteSession(id);
      removeDraft(id);
      removeRead(id);
      removeSeen(id);
      set(s => {
        const drafts = { ...s.drafts };
        delete drafts[id];
        return { drafts, quoteDrafts: putQuotes(s.quoteDrafts, id, []) };
      });
      await get().loadSessions();
      if (get().activeSession === id) {
        // Switch to most recent remaining session
        const remaining = get().sessions.filter(s => s.id !== id);
        if (remaining.length > 0) {
          await get().switchSession(remaining[0].id);
        }
      }
      return true;
    } catch (e) {
      console.error('Failed to delete session:', e);
      // 409: a turn of the session runs or waits in its queue.
      if (e instanceof Error && e.message.startsWith('409:')) {
        window.alert('Could not delete this chat: it is running or has queued messages. Stop it, then delete it.');
      }
      return false;
    }
  },

  archiveSession: async (id: string) => {
    try {
      let res = await api.archiveSession(id);
      // Archiving stops the agents of a session, so the server skips one where
      // agents run (and every ancestor of it) unless asked again with force.
      if (res?.skipped?.some(s => s.reason === AGENTS_RUNNING_REASON)
          && window.confirm('Agents are still running in this session. Archiving stops them. Archive anyway?')) {
        res = await api.archiveSession(id, { force: true });
      }
      // Keep the draft of a session that stayed (declined, or still running).
      const archived = !Array.isArray(res?.archived_ids) || res.archived_ids.includes(id);
      if (archived) {
        removeDraft(id);
        set(s => {
          const drafts = { ...s.drafts };
          delete drafts[id];
          return { drafts, quoteDrafts: putQuotes(s.quoteDrafts, id, []) };
        });
      }
      // Archiving cascades to the whole descendant subtree server-side, so
      // loadSessions() drops the parent AND its children from the active feed.
      await get().loadSessions();
      // The active chat may have been the target OR a now-archived descendant;
      // switch away whenever it's no longer in the active list.
      const active = get().activeSession;
      const stillActive = get().sessions.some(s => s.id === active);
      if (active && !stillActive) {
        const remaining = get().sessions;
        if (remaining.length > 0) {
          await get().switchSession(remaining[0].id);
        }
      }
    } catch (e) {
      console.error('Failed to archive session:', e);
    }
  },

  renameSession: async (id: string, title: string) => {
    try {
      await api.updateSession(id, { title });
      set(s => ({
        sessions: s.sessions.map(sess =>
          sess.id === id ? { ...sess, title } : sess
        ),
      }));
    } catch (e) {
      console.error('Failed to rename session:', e);
    }
  },

  regenerateSessionTitle: async (id: string) => {
    try {
      const { title } = await api.regenerateSessionTitle(id);
      set(s => ({
        sessions: s.sessions.map(sess =>
          sess.id === id ? { ...sess, title } : sess
        ),
      }));
    } catch (e) {
      console.error('Failed to regenerate session title:', e);
      window.alert('Could not regenerate the name: no title could be made (a model API key, Bedrock or the proxy is needed).');
    }
  },

  toggleStar: async (id: string) => {
    const session = get().sessions.find(s => s.id === id);
    if (!session) return;
    const starred = !session.starred;
    try {
      await api.updateSession(id, { starred });
      set(s => ({
        sessions: s.sessions.map(sess =>
          sess.id === id ? { ...sess, starred } : sess
        ),
      }));
    } catch (e) {
      console.error('Failed to toggle star:', e);
    }
  },

  setSessionParent: async (childId: string, parentId: string | null) => {
    const child = get().sessions.find(s => s.id === childId);
    if (!child || childId === parentId) return;
    const prev = child.parent_session_id;
    // Optimistic: move the child immediately so the drop feels instant; revert
    // if the server rejects it (e.g. a cycle) so the tree stays truthful.
    set(s => ({
      sessions: s.sessions.map(sess =>
        sess.id === childId ? { ...sess, parent_session_id: parentId ?? undefined } : sess
      ),
    }));
    try {
      await api.updateSession(childId, { parent_session_id: parentId });
    } catch (e) {
      console.error('Failed to set session parent:', e);
      set(s => ({
        sessions: s.sessions.map(sess =>
          sess.id === childId ? { ...sess, parent_session_id: prev } : sess
        ),
      }));
    }
  },

  loadMoreSessions: async () => {
    // Feed '...': append the next page of conversations (starred already arrived in full on page 1).
    try {
      const { sessions, has_more, next_offset } = await api.listSessions(get().sessionsNextOffset);
      set(s => {
        // Page 1 also holds the sessions that need you, so a later page
        // can repeat one of them.
        const listed = new Set(s.sessions.map(x => x.id));
        return {
          sessions: [...s.sessions, ...sessions.filter(x => !listed.has(x.id))],
          sessionsHasMore: !!has_more,
          sessionsNextOffset: next_offset ?? s.sessionsNextOffset + sessions.length,
        };
      });
    } catch (e) {
      console.error('Failed to load more sessions:', e);
    }
  },

  loadArchivedSessions: async (more = false) => {
    // more=false → (re)load page 1; more=true → append the next page ('...'); spinner shows only on a cold open.
    const firstLoad = get().archivedSessions === null;
    if (firstLoad) set({ archivedLoading: true });
    try {
      const offset = more ? get().archivedNextOffset : 0;
      const { sessions, has_more, next_offset } = await api.listArchivedSessions(offset);
      set(s => ({
        archivedSessions: more && s.archivedSessions ? [...s.archivedSessions, ...sessions] : sessions,
        archivedHasMore: !!has_more,
        archivedNextOffset: next_offset ?? offset + sessions.length,
        archivedLoading: false,
      }));
    } catch (e) {
      console.error('Failed to load archived sessions:', e);
      set({ archivedLoading: false });
    }
  },

  loadSystemSessions: async (more = false) => {
    const firstLoad = get().systemSessions === null;
    if (firstLoad) set({ systemLoading: true });
    try {
      const offset = more ? get().systemNextOffset : 0;
      const { sessions, has_more, next_offset } = await api.listSystemSessions(offset);
      set(s => ({
        systemSessions: more && s.systemSessions ? [...s.systemSessions, ...sessions] : sessions,
        systemHasMore: !!has_more,
        systemNextOffset: next_offset ?? offset + sessions.length,
        systemLoading: false,
      }));
    } catch (e) {
      console.error('Failed to load system sessions:', e);
      set({ systemLoading: false });
    }
  },

  // Collapsing a group drops its rows entirely, so the next expand repeats the exact same cold-open request instead of showing a stale snapshot.
  clearArchivedSessions: () =>
    set({ archivedSessions: null, archivedHasMore: false, archivedNextOffset: 0, archivedLoading: false }),

  clearSystemSessions: () =>
    set({ systemSessions: null, systemHasMore: false, systemNextOffset: 0, systemLoading: false }),

  unarchiveSession: async (id: string) => {
    try {
      await api.unarchiveSession(id);
      // Drop from the archived list right away; loadSessions() then brings it back into its normal group and refreshes the count.
      set(s => ({
        archivedSessions: s.archivedSessions ? s.archivedSessions.filter(x => x.id !== id) : s.archivedSessions,
        archivedCount: Math.max(0, s.archivedCount - 1),
      }));
      await get().loadSessions();
    } catch (e) {
      console.error('Failed to unarchive session:', e);
    }
  },

  starArchivedSession: async (id: string) => {
    try {
      // Backend composites this: starring an archived session unarchives it first, then stars, firing the star->project hook on a live session.
      await api.updateSession(id, { starred: true });
      set(s => ({
        archivedSessions: s.archivedSessions ? s.archivedSessions.filter(x => x.id !== id) : s.archivedSessions,
        archivedCount: Math.max(0, s.archivedCount - 1),
      }));
      await get().loadSessions();
    } catch (e) {
      console.error('Failed to star archived session:', e);
    }
  },

  searchSessions: async (query: string) => {
    if (!query.trim()) {
      set({ searchResults: null, searchLoading: false, searchQuery: '' });
      return;
    }
    set({ searchQuery: query, searchLoading: true });
    try {
      const { sessions } = await api.searchSessions(query.trim());
      // Only apply if query hasn't changed while we were fetching
      if (get().searchQuery === query) {
        set({ searchResults: sessions, searchLoading: false });
      }
    } catch (e) {
      console.error('Failed to search sessions:', e);
      if (get().searchQuery === query) {
        set({ searchLoading: false });
      }
    }
  },

  clearSearch: () => {
    set({ searchQuery: '', searchResults: null, searchLoading: false });
  },

  requestSearchFocus: () => {
    set(s => ({ searchFocusNonce: s.searchFocusNonce + 1 }));
  },

  loadModels: async () => {
    try {
      const res = await api.getModels();
      // The pick used to be a global localStorage preference that leaked
      // into every chat; it's per-chat state now — drop the legacy keys.
      localStorage.removeItem('nerve_selected_model');
      localStorage.removeItem('nerve_selected_model_claude');
      localStorage.removeItem('nerve_selected_model_codex');
      set((state) => {
        // Drop a stale new-chat pick (e.g. an Ollama model no longer
        // installed) so we never create a session on a model the server
        // can't route.
        const newChatModels = { ...state.newChatModels };
        for (const [backend, selected] of Object.entries(newChatModels)) {
          const ids = new Set(res.models.filter(m => m.backend === backend).map(m => m.id));
          if (selected && !ids.has(selected)) newChatModels[backend] = null;
        }
        return {
          availableModels: res.models,
          modelDefaults: res.defaults ?? { claude: res.default },
          backendOptions: res.backends?.options ?? [],
          backendDefault: res.backends?.default ?? null,
          newChatModels,
          // An older backend sends neither: no default label, every level open.
          effortDefault: res.effort_default ?? null,
          effortLevels: res.effort_levels ?? {},
          contextWindowDefault: res.context_window_default ?? null,
        };
      });
    } catch (e) {
      console.error('Failed to load models:', e);
    }
  },

  setNewChatBackend: (backend: string | null) => set({ newChatBackend: backend }),

  setNewChatReviewLoop: (patch) => set((s) => ({
    newChatReviewLoop: patch === null
      ? null
      : { ...(s.newChatReviewLoop ?? EMPTY_REVIEW_LOOP), ...patch },
  })),

  setNewChatModel: (backend: string, model: string | null) => set((state) => ({
    newChatModels: { ...state.newChatModels, [backend]: model },
  })),

  setSessionModel: async (sessionId: string, model: string) => {
    // Optimistic: the picker and header badge read sessions[].model, so
    // re-point the row immediately; revert if the server rejects the pick
    // (e.g. a model the session's backend can't serve).
    const prev = get().sessions.find(s => s.id === sessionId)?.model;
    const prevServing = get().servingModel;
    const repoint = (m: string | undefined, serving: string | null) => set((state) => ({
      sessions: state.sessions.map(s => s.id === sessionId ? { ...s, model: m } : s),
      ...(state.activeSession === sessionId ? { servingModel: serving } : {}),
    }));
    // What the provider answered with in place of the old model ends with
    // it: the header names the pick (the server counts an observation only
    // for the model it was made under).
    repoint(model, model === prev ? prevServing : null);
    try {
      const updated = await api.updateSession(sessionId, { model });
      // On a model without a Daybreak program the server turns the switch of
      // a Codex chat off, and says so. The answer for a chat of another
      // backend has no switch, and its row gets none.
      set((state) => ({
        ...(typeof updated?.codex_daybreak === 'boolean'
          ? patchSessionRow(state, sessionId, { codex_daybreak: updated.codex_daybreak })
          : {}),
        ...(updated?.codex_daybreak_notice ? chatNote(state, sessionId, updated.codex_daybreak_notice) : {}),
      }));
    } catch (e) {
      console.error('Failed to update session model:', e);
      repoint(prev, prevServing);
    }
  },

  setNewChatDaybreak: (enabled: boolean) => set({ newChatDaybreak: enabled }),

  setSessionDaybreak: async (sessionId: string, enabled: boolean) => {
    // Not optimistic: the switch shows what the server stored.
    try {
      const updated = await api.updateSession(sessionId, { codex_daybreak: enabled });
      set((state) => patchSessionRow(state, sessionId, { codex_daybreak: updated?.codex_daybreak === true }));
    } catch (e) {
      console.error('Failed to update Daybreak:', e);
      set((state) => chatNote(state, sessionId, `Error: ${errorDetail(e, 'Daybreak could not be changed.')}`));
    }
  },

  setNewChatEffort: (effort: string | null) => set({ newChatEffort: effort }),

  setSessionEffort: async (sessionId: string, effort: string | null) => {
    // Optimistic, like setSessionModel: the picker and header badge read the
    // row's effort, so re-point it now and revert if the server refuses the
    // change (409 while agents run, 400 for a level it doesn't know). The
    // row can sit in the feed or a lazy archived/system group, so all three
    // lists are re-pointed.
    const state0 = get();
    const prev = [
      ...state0.sessions, ...(state0.archivedSessions ?? []), ...(state0.systemSessions ?? []),
    ].find(s => s.id === sessionId)?.effort ?? null;
    const repoint = (e: string | null) => set((state) => {
      const apply = (list: Session[]) => list.map(s => s.id === sessionId ? { ...s, effort: e } : s);
      return {
        sessions: apply(state.sessions),
        ...(state.archivedSessions ? { archivedSessions: apply(state.archivedSessions) } : {}),
        ...(state.systemSessions ? { systemSessions: apply(state.systemSessions) } : {}),
      };
    });
    repoint(effort);
    try {
      await api.updateSession(sessionId, { effort });
    } catch (e) {
      console.error('Failed to update session effort:', e);
      repoint(prev);
    }
  },

  setNewChatContextWindow: (tokens: number | null) => set({ newChatContextWindow: tokens }),

  setSessionContextWindow: async (sessionId: string, tokens: number | null, quiet = false) => {
    // Not optimistic: the composer and the context popover show what the
    // server stored. It refuses a change while agents run (409).
    try {
      const updated = await api.updateSession(sessionId, { context_window: tokens });
      set((state) => patchSessionRow(state, sessionId, { context_window: updated?.context_window ?? null }));
      return null;
    } catch (e) {
      console.error('Failed to update the context window:', e);
      const problem = apiErrorSentence(e) ?? 'The context window could not be changed.';
      if (!quiet) set((state) => chatNote(state, sessionId, `Error: ${problem}`));
      return problem;
    }
  },

  setSessionLangfuseTrace: async (sessionId: string, enabled: boolean) => {
    // The header switch shows the new state at once and goes back when this
    // resolves to false.
    try {
      const updated = await api.updateSession(sessionId, { langfuse_trace: enabled });
      set((state) => patchSessionRow(state, sessionId, { langfuse_trace: updated?.langfuse_trace === true }));
      return true;
    } catch (e) {
      console.error('Failed to update Langfuse tracing:', e);
      set((state) => chatNote(state, sessionId, `Error: ${errorDetail(e, 'Langfuse tracing could not be changed.')}`));
      return false;
    }
  },

  sendMessage: async (content: string, fileIds?: string[], imageBlocks?: Array<{ url: string; filename: string; media_type: string }>, opts?: { queue?: boolean; skill?: string }) => {
    let session = get().activeSession;
    // Only a send while a turn streams goes into it. A send while idle that
    // reaches the server during a turn (a socket that reconnects, another
    // tab's turn) waits for that turn.
    const mode: SendMode = get().isStreaming && !opts?.queue ? 'steer' : 'queue';
    const blocks: import('../types/chat').MessageBlock[] = [];
    if (content) blocks.push({ type: 'text', content });
    if (imageBlocks) {
      for (const img of imageBlocks) {
        blocks.push({ type: 'image', url: img.url, filename: img.filename, media_type: img.media_type });
      }
    }
    const vs = get().virtualSession;
    // The id that lets the server dedupe a retry, and this tab recognize its
    // message in queue_update (started / cancelled) and in the queue chips.
    const clientMsgId = randomUUID();
    if (get().isStreaming && !(vs && vs.id === session)) {
      // A turn is running: the message goes into it (steer_delivered puts its
      // bubble where the model read it), or the server queues it and runs it
      // next. No bubble yet, and the streaming view is left alone: a
      // "Sending…" chip shows the pending send until the server lists it as
      // steering or queued, then until it is delivered, starts (it then
      // becomes a bubble) or is cancelled.
      useAgentStore.getState().addPendingSend({ clientMsgId, content, blocks, at: Date.now() });
      if (ws.sendMessage(content, session, fileIds, clientMsgId, mode, opts?.skill) === 'dropped') {
        useAgentStore.getState().dropPendingSend(clientMsgId);
        set((state) => ({
          messages: [...state.messages, {
            role: 'assistant' as const,
            blocks: [{ type: 'text', content: 'Error: Message could not be sent. The connection is closed; please retry.' }],
          }],
        }));
        return null;
      }
      return session;
    }
    // Optimistic update: append the user message, flip to streaming. If the
    // socket isn't open, send() returns 'queued' (will flush on reconnect)
    // or 'dropped' (revert below).
    //
    // The gateway excludes this tab from its own `user_message` echo, so stamp
    // the optimistic row with the same stable author id the stored row gets.
    // Null identity follows the ordinary unattributed-history path.
    const sender = selfActorId();
    set((state) => ({
      messages: [...state.messages, { role: 'user' as const, blocks, created_at: new Date().toISOString(), actor_id: sender, client_msg_id: clientMsgId }],
      streamingBlocks: [],
      isStreaming: true,
      agentStatus: { state: 'thinking' as const },
    }));
    // First message in a virtual "new chat": materialize it in the API now
    // (deferred from the + click) and adopt the server-minted id for this turn,
    // so it becomes a real, selectable session that survives switching away.
    if (vs && vs.id === session) {
      try {
        session = await get().ensureRealSession(true);
      } catch (e) {
        console.error('Failed to create session:', e);
        set((state) => ({
          messages: [
            ...state.messages.slice(0, -1),
            { role: 'assistant' as const, blocks: [{ type: 'text', content: 'Error: could not start the chat. Please retry.' }] },
          ],
          streamingBlocks: [],
          isStreaming: false,
          agentStatus: { state: 'idle' },
        }));
        return null;
      }
    }
    // No per-message model override: the session row is the source of
    // truth (bound at creation for new chats, PATCHed by setSessionModel
    // for existing ones), so a pick in another chat can never leak here.
    const status = ws.sendMessage(content, session, fileIds, clientMsgId, mode, opts?.skill);
    if (status === 'dropped') {
      // The message could not reach the server. Revert the optimistic
      // state and surface the failure inline so the user knows to retry.
      set((state) => ({
        messages: [
          ...state.messages.slice(0, -1),
          {
            role: 'assistant' as const,
            blocks: [{
              type: 'text',
              content: 'Error: Message could not be sent. The connection is closed; please retry.',
            }],
          },
        ],
        streamingBlocks: [],
        isStreaming: false,
        agentStatus: { state: 'idle' },
      }));
      return null;
    }
    return session;
  },

  startChat: async (content: string, retryId?: string) => {
    let id = retryId && get().sessions.some(s => s.id === retryId) ? retryId : null;
    if (!id) {
      let created: Session;
      try {
        created = await api.createSession();
      } catch (e) {
        console.error('Failed to create session:', e);
        return null;
      }
      set((state) => ({
        // POST /api/sessions returns a partial row; fill what the list needs.
        sessions: [
          { ...created, title: 'New chat', is_running: false, updated_at: new Date().toISOString() },
          ...state.sessions,
        ],
      }));
      id = created.id;
    }
    await get().switchSession(id);
    // The view moved to another chat while the messages loaded: do not send there.
    const sent = get().activeSession === id && (await get().sendMessage(content)) !== null;
    return { sessionId: id, sent };
  },

  runLater: async (content, delay, fileIds, imageBlocks) => {
    // Build the optimistic block list once (pending user message shape).
    const buildBlocks = (): import('../types/chat').MessageBlock[] => {
      const blocks: import('../types/chat').MessageBlock[] = [];
      if (content) blocks.push({ type: 'text', content });
      if (imageBlocks) {
        for (const img of imageBlocks) {
          blocks.push({ type: 'image', url: img.url, filename: img.filename, media_type: img.media_type });
        }
      }
      return blocks;
    };
    // Run later ALWAYS mints a brand-new session — it must never write the
    // deferred prompt into the current chat (fresh, virtual, or existing).
    // If a composer model/backend/effort pick is in flight for a new chat,
    // carry it onto the created row so the header badge is right from the
    // first render.
    // Bind before the requests so the optimistic row uses the same actor as the
    // server even if the tab signs out or changes account while they run.
    const sender = bindSender();
    const vs = get().virtualSession;
    const effBackend = get().newChatBackend ?? null;
    const pickedModel = effBackend
      ? (get().newChatModels[effBackend] ?? null)
      : null;
    // The Daybreak switch is the unsent chat's own: it goes with the prompt
    // only when the composer is in that chat, and the session created here
    // (this backend and model) offers Daybreak.
    const daybreak = !!vs && get().activeSession === vs.id
      && newChatHasDaybreak(get(), effBackend, pickedModel);
    // The effort pick belongs to the new chat being composed: carry it only
    // when that chat is the one on screen.
    const pickedEffort = vs && get().activeSession === vs.id
      ? newChatEffortFor(get(), effBackend, pickedModel)
      : null;
    // The same for the context window pick.
    const pickedWindow = vs && get().activeSession === vs.id
      ? newChatContextWindowFor(get(), effBackend)
      : null;
    const real: Session = await api.createSession(
      undefined, effBackend, undefined, null, pickedModel, daybreak, pickedEffort,
      pickedWindow,
    );
    // If auth changed, keep the server row but do not show it in this tab.
    if (!sender.stillCurrent()) return;
    const res = await api.runLater(real.id, content, delay, fileIds, imageBlocks);
    if (!sender.stillCurrent()) return;
    const now = new Date().toISOString();
    set((state) => {
      // Drop the transient new-chat state so we don't strand an empty virtual
      // chat or leak its draft/model picks into the next new chat.
      const drafts = { ...state.drafts };
      if (vs) delete drafts[vs.id];
      return {
        sessions: [
          { ...real, title: 'New chat', is_running: false, updated_at: now },
          ...state.sessions,
        ],
        activeSession: real.id,
        virtualSession: null,
        newChatBackend: null,
        newChatModels: {},
        newChatDaybreak: false,
        newChatEffort: null,
        newChatContextWindow: null,
        newChatReviewLoop: null,
        drafts,
        // The unsent chat goes with its whole draft, the quote cards too.
        quoteDrafts: vs ? putQuotes(state.quoteDrafts, vs.id, []) : state.quoteDrafts,
        streamingBlocks: [],
        isStreaming: false,
        agentStatus: { state: 'idle' as const },
        // The new chat has no reply: what answered the chat before is not its.
        servingModel: null,
        historyExpired: false,
        sessionWakeup: null,
        messages: [
          // Attribute the deferred prompt to the requester; the Nerve-generated
          // acknowledgement has no actor_id.
          { role: 'user' as const, blocks: buildBlocks(), created_at: now, actor_id: sender.actorId },
          { role: 'assistant' as const, blocks: [{ type: 'text', content: res.ack }], created_at: now },
        ],
      };
    });
    if (vs) clearVirtualSession();
    // The view moved to the new session without switchSession.
    if (get().activeSession === real.id) {
      adoptAgentSession(real.id);
      void get().loadWakeup(real.id);
    }
  },

  stopSession: async () => {
    const session = get().activeSession;
    // An unsent chat has no turn on the server.
    if (!session || session === get().virtualSession?.id) return;
    const agents = useAgentStore.getState();
    if (agents.sessionId !== session) {
      ws.stopSession(session);
      return;
    }
    // Over REST for the structured answer: the escalation banner reads it.
    const res = await agents.stopTurn();
    if (res === null) {
      // The route did not answer (an older server, a network blip): the
      // legacy frame stops the turn the same way, without confirmation.
      ws.stopSession(session);
      return;
    }
    // Nothing was running server-side but this tab still streams (its done
    // or stopped got lost): leave streaming mode.
    if (res.turn === 'not_running' && get().isStreaming && get().activeSession === session) {
      set((s) => exitStreaming(s));
    }
  },

  // ------------------------------------------------------------------ //
  //  WebSocket message handler — thin dispatcher                         //
  // ------------------------------------------------------------------ //

  handleWSMessage: (msg: WSMessage) => {
    const sid = (msg as { session_id?: string }).session_id;
    if (sid && sid !== get().activeSession && VIEW_SCOPED_EVENTS.has(msg.type)) return;
    if (msg.type !== 'thinking' && msg.type !== 'token') flushStreamDeltas(get, set);
    switch (msg.type) {
      // Streaming
      case 'thinking':     return handleThinking(msg, get, set);
      case 'token':        return handleToken(msg, get, set);
      case 'tool_use':     return handleToolUse(msg, get, set);
      case 'tool_result':  return handleToolResult(msg, get, set);
      case 'tool_output':  return handleToolOutput(msg, get, set);
      case 'steer_delivered': return handleSteerDelivered(msg, get, set);
      case 'context_usage': return handleContextUsage(msg, get, set);
      case 'done':         return handleDone(msg, get, set);
      case 'wakeup':       return handleWakeup(msg, get, set);
      case 'auto_turn':    return handleAutoTurn(msg, get, set);
      case 'model_changed': return handleModelChanged(msg, get, set);
      case 'stopped':      return handleStopped(msg, get, set);
      case 'error':
        // The server refused an agent_subscribe (an agent it does not know in
        // this session). That says nothing about the turn: the transcript tab
        // shows what its REST fetch found, and the chat keeps streaming.
        if (msg.error === AGENT_NOT_FOUND) return;
        // The server refused a message that this tab queued behind a running
        // turn. The turn goes on, so the streaming view stays as it is.
        if (msg.client_msg_id && useAgentStore.getState().refusePendingSend(msg.client_msg_id)) {
          set((s) => ({
            messages: [...s.messages, { role: 'assistant' as const, blocks: [{ type: 'text', content: `Error: ${msg.error}` }] }],
          }));
          return;
        }
        return handleError(msg, get, set);
      // Sessions
      case 'session_updated':  return handleSessionUpdated(msg, get, set);
      case 'session_langfuse':
        return set((state) => patchSessionRow(state, msg.session_id, { langfuse_trace: msg.langfuse_trace }));
      case 'session_status':   return handleSessionStatus(msg, get, set);
      case 'session_switched': return handleSessionSwitched(msg, get, set);
      case 'session_not_found':
        // The composer goes out of sight with the notice: what it holds is
        // written to the session's draft first, for the new chat to take.
        flushComposer?.();
        return handleSessionNotFound(msg, get, set);
      case 'session_forked':   return handleSessionForked(msg, get, set);
      case 'session_resumed':  return handleSessionResumed(msg, get, set);
      case 'session_archived': return handleSessionArchived(msg, get, set);
      case 'session_running':  return handleSessionRunning(msg, get, set);
      // A session that the list does not have yet (one that another session
      // started, an imported thread): the list is read again.
      case 'session_created':  return reloadSessionsSoon();
      case 'wakeup_changed':         return handleWakeupChanged(msg, get, set);
      case 'session_awaiting_input': return handleSessionAwaitingInput(msg, get, set);
      case 'answer_injected':  return handleAnswerInjected(msg, get, set);
      case 'user_message':     return handleUserMessage(msg, get, set);
      case 'library_decision': return handleLibraryDecision(msg, get, set);
      // Panels
      case 'plan_update':        return handlePlanUpdate(msg, get, set);
      case 'plan_summary':       return handlePlanSummary(msg, get, set);
      case 'backend_status':
        set({ backendStatus: { subtype: msg.subtype, data: msg.data } });
        return;
      case 'workflow_progress':  return handleWorkflowProgress(msg, get, set);
      // Agents — roster, per-agent transcript stream, turn queue.
      case 'agent_update':
        useAgentStore.getState().applyAgentUpdate(msg);
        return;
      case 'agent_event':
        useAgentStore.getState().applyAgentEvent(msg);
        return;
      case 'agent_foreground':
        useAgentStore.getState().applyForeground(msg);
        return;
      case 'queue_update': {
        const { started } = useAgentStore.getState().applyQueueUpdate(msg);
        const removed = msg.removed ?? [];
        const idsOf = (reasons: string[]) => removed
          .filter(r => r.client_msg_id && reasons.includes(r.reason))
          .map(r => r.client_msg_id as string);
        // A queued message that never ran (cancelled by its sender, refused
        // at shutdown) keeps no bubble: drop the echo of another tab's send.
        const unsent = idsOf(['cancelled', 'refused']);
        // A message that starts runs after every reply on screen: its bubble
        // goes to the end, in the order the server runs it, in every tab,
        // with the start time that the stored message gets. The bubble is the
        // echo of the send, or a new one for a send that this tab queued. It
        // has its place now (`awaitsPlace`).
        const startedIds = idsOf(['started']);
        if (unsent.length === 0 && startedIds.length === 0) return;
        const queuedHere = new Map(started.map(p => [p.clientMsgId, p]));
        const gone = new Set([...unsent, ...startedIds]);
        const now = new Date().toISOString();
        const actor = selfActorId();
        set((s) => {
          const moved = startedIds.flatMap((id): ChatMessage[] => {
            const echo = s.messages.find(m => m.role === 'user' && m.client_msg_id === id);
            if (echo) return [{ ...echo, created_at: now, awaitsPlace: undefined }];
            const p = queuedHere.get(id);
            return p ? [{ role: 'user', blocks: p.blocks, created_at: now, actor_id: actor, client_msg_id: id }] : [];
          });
          const kept = s.messages.filter(m => m.role !== 'user' || !m.client_msg_id || !gone.has(m.client_msg_id));
          return { messages: [...kept, ...moved] };
        });
        return;
      }
      // Global: the sidebar row's agent count between turns.
      case 'session_agents': {
        const patch = (sess: Session): Session => sess.id === msg.session_id
          ? { ...sess, background_count: msg.background_count, has_background_tasks: msg.has_background_tasks }
          : sess;
        set((s) => ({ sessions: s.sessions.map(patch), searchResults: s.searchResults?.map(patch) ?? null }));
        return;
      }
      // Superseded by the agent records; still sent by older servers.
      case 'subagent_start':
      case 'subagent_complete':
      case 'background_tasks_update':
        return;
      // Workflow runs — global event (session_id may be null); upsert into
      // the runs store so the /workflow-runs page stays live.
      case 'workflow_run_update':
        void import('./workflowRunStore').then(({ useWorkflowRunStore }) =>
          useWorkflowRunStore.getState().handleRunUpdate(msg.run)
        );
        return;
      // Cron runs: global event. The cron jobs of the session list follow
      // the runs through it.
      case 'cron_run':
        useCronBoardStore.getState().noteRun(msg.job_id, msg.running, msg.session_id);
        return;
      // Review loops — global event (session_running pattern): chip state on
      // the observer session row + live milestone append for the open view.
      case 'review_loop_update': return handleReviewLoopUpdate(msg, get, set);
      // Tasks — global event (session_id is always null), so the board
      // reflects a change made by the agent in any session, by another
      // tab, or over the API. Must stay out of VIEW_SCOPED_EVENTS.
      case 'task_updated':
        // A plan decision from any place (another tab, Telegram, the API)
        // writes the plan's task, and this event is its only broadcast. The
        // reload clears the session's "Plan to review".
        reloadSessionsSoon();
        void import('./taskStore').then(({ useTaskStore }) =>
          useTaskStore.getState().handleTaskEvent(msg.task)
        );
        if (SESSION_TASK_EVENTS.has(msg.event)) void get().fetchSessionTasks(get().activeSession);
        return;
      // Auxiliary
      case 'interaction':              return handleInteraction(msg, get, set);
      case 'interaction_resolved':     return handleInteractionResolved(msg, get, set);
      case 'file_changed':             return handleFileChanged(msg, get, set);
      case 'notification':             return handleNotification(msg, get, set);
      case 'notification_answered':    return handleNotificationAnswered(msg, get, set);
      case 'notification_expired':     return handleNotificationExpired(msg, get, set);
      case 'notification_dismissed':   return handleNotificationDismissed(msg, get, set);
    }
  },
}));

// Re-export ChatState for handler type imports
export type { ChatState };

/** Writes the composer text to the drafts at once. ChatInput installs it. */
let flushComposer: (() => void) | null = null;

/**
 * Install the function that writes the composer text to the drafts at once.
 * The composer saves its text after a delay, and re-entry cannot wait for it.
 * Returns the function that removes it.
 */
export function registerComposerFlush(flush: () => void): () => void {
  flushComposer = flush;
  return () => {
    if (flushComposer === flush) flushComposer = null;
  };
}

/** Write the composer text to the drafts now, without the composer's delay. */
export function flushComposerDraft(): void {
  flushComposer?.();
}

/** Does the draft write that the composer delays, at once. ChatInput installs it. */
let writeDelayedDraft: (() => void) | null = null;

/**
 * Install the function that does the composer's delayed draft write at once,
 * when one waits: the text goes to the chat it was typed in, as its timer
 * would write it. Unlike the flush above, it does not read what the composer
 * shows, so it is right at any moment, also for a chat that is not on screen.
 * The store calls it before it reads a draft to decide something.
 * Returns the function that removes it.
 */
export function registerDelayedDraftWrite(write: () => void): () => void {
  writeDelayedDraft = write;
  return () => {
    if (writeDelayedDraft === write) writeDelayedDraft = null;
  };
}

setBeforeReenter(() => useChatStore.getState().keepUnsentWork());

// Every socket open (a reconnect after a gateway restart included) binds the
// socket to the session on screen again — the server would otherwise bind the
// channel's last session — and resubscribes the open agent transcripts. The
// type check tolerates test doubles of the socket without onOpen.
let socketOpenedBefore = false;
if (typeof ws.onOpen === 'function') {
  ws.onOpen(() => {
    const s = useChatStore.getState();
    // A session that the server did not have is named again too: it can
    // exist by now, and the answer says which.
    if (s.activeSession && s.activeSession !== s.virtualSession?.id) {
      ws.switchSession(s.activeSession);
      useAgentStore.getState().resubscribeAll();
    }
    // A reconnect (a gateway restart, a dropped network, a phone that slept)
    // missed the events sent meanwhile, and a restarted server never re-sends
    // the zero counts: the sidebar rows, the open chat's messages and the
    // notifications (the badge count, the questions that put "!" in the tab
    // title) come back from the server.
    if (socketOpenedBefore) {
      void s.loadSessions();
      void s.catchUp();
      void import('./notificationStore').then(({ useNotificationStore }) => useNotificationStore.getState().loadNotifications());
    }
    socketOpenedBefore = true;
  });
}

registerSessionsLoader(() => void useChatStore.getState().loadSessions());

onViewerStorageChange(() => {
  tabFocus.clear();
  useAgentStore.getState().reset(null);
  useChatStore.setState({
    ...useChatStore.getInitialState(),
    drafts: loadDrafts(),
    quoteDrafts: loadQuoteDrafts(),
    reads: loadReads(),
    readsBaseline: loadBaseline(),
    virtualSession: restoreVirtualSession(),
  });
});

import { authUrl, hostedSessionActive, isHosted, probeSession } from './hosted';
import type { ReviewLoop, Task, WorkflowRun } from './client';
import type { WorkflowSnapshot } from '../types/chat';
import type { AgentSnapshot, AgentWSMessage, AutoTurnTrigger, InteractionAgentRef } from '../types/agents';
import type { McpCallToolResult } from '../types/mcpApps';

/** A running turn's usage and cost estimate (the server's ``usage_update``):
 *  the main-chain model calls so far, priced at list rates, on top of the
 *  session's billed total, plus the agents' spend since the last turn. */
export interface LiveUsage {
  usage: {
    input_tokens: number;
    output_tokens: number;
    cache_read_input_tokens: number;
    cache_creation_input_tokens: number;
    cache_creation?: { ephemeral_5m_input_tokens?: number; ephemeral_1h_input_tokens?: number };
  };
  /** The latest call's context: exact. */
  context_tokens: number;
  max_context_tokens: number;
  calls: number;
  turn_cost_usd: number;
  agents_cost_usd: number;
  session_cost_usd: number;
}

export type WSMessage =
  | { type: 'token'; session_id: string; content: string; parent_tool_use_id?: string }
  | { type: 'thinking'; session_id: string; content: string; parent_tool_use_id?: string }
  // `mcp_app`: the tool has an interactive view (MCP Apps). Its `tool_result`
  // then carries `mcp_app_result`, the result as an MCP `CallToolResult`.
  | { type: 'tool_use'; session_id: string; tool: string; input: Record<string, unknown>; tool_use_id?: string; parent_tool_use_id?: string; mcp_app?: { server: string; tool: string; resource_uri: string } }
  | { type: 'tool_result'; session_id: string; tool_use_id?: string; result: string; is_error?: boolean; parent_tool_use_id?: string; mcp_app_result?: McpCallToolResult }
  | { type: 'tool_output'; session_id: string; tool_use_id?: string; content: string; parent_tool_use_id?: string }
  // usage.context_tokens: the context use measured after a compact.
  // context_tokens: the context use that the runtime measured at the end of
  // the turn (Claude), or the input tokens of the turn's last model call
  // (Codex), else the last model call's context from the live cost tally;
  // session_cost_usd: the session's new billed total; agents_cost_base: the
  // agents' cost that total covers.
  | { type: 'done'; session_id: string; usage?: { input_tokens?: number; output_tokens?: number; cache_creation_input_tokens?: number; cache_read_input_tokens?: number; context_tokens?: number }; max_context_tokens?: number; num_turns?: number; context_tokens?: number; session_cost_usd?: number; agents_cost_base?: number }
  // The context use after a model call of the running turn (Codex).
  | { type: 'context_usage'; session_id: string; context_tokens: number; max_context_tokens?: number | null }
  // The running turn's estimate, at each model call's start and end.
  | ({ type: 'usage_update'; session_id: string } & LiveUsage)
  | { type: 'stopped'; session_id: string }
  // client_msg_id: the refused message, when the error refuses a message (Nerve is shutting down).
  | { type: 'error'; session_id: string; error: string; client_msg_id?: string | null }
  | { type: 'session_switched'; session_id: string }
  // The answer to a switch that names a session the server does not have: a
  // link that outlived its session, or a session deleted in another tab.
  | { type: 'session_not_found'; session_id: string }
  | { type: 'session_updated'; session_id: string; title: string }
  // A session's Langfuse tracing switch changed (any tab, or a /langfuse command).
  | { type: 'session_langfuse'; session_id: string; langfuse_trace: boolean }
  // `agents` is the roster snapshot, sent on every bind and switch (also when
  // the session is idle); `buffered_events` only while a turn runs.
  | { type: 'session_status'; session_id: string; is_running: boolean; status?: string; serving_model?: string | null; history_expired?: boolean; buffered_events?: WSMessage[]; agents?: AgentSnapshot; live_usage?: LiveUsage | null; agents_cost_base?: number }
  | { type: 'session_forked'; source_id: string; fork_id: string; title: string }
  | { type: 'session_resumed'; session_id: string }
  | { type: 'session_archived'; session_id: string }
  | { type: 'plan_update'; session_id: string; content: string }
  | { type: 'backend_status'; session_id: string; subtype: string; data: Record<string, unknown> }
  // `agent` names the subagent that asked; null or absent for the orchestrator.
  // `form` is Nerve's ask_form (tool_name `ask_form`); it is answered `{answers: {id: string | string[]}}`.
  // `library_install` is Nerve's library_offer_install; it is answered `{install: [ids]}` (none: Not now).
  | { type: 'interaction'; session_id: string; interaction_id: string; interaction_type: 'question' | 'form' | 'library_install' | 'plan_exit' | 'plan_enter' | 'command_approval' | 'file_approval' | 'permission_approval'; tool_name: string; tool_input: Record<string, unknown>; agent?: InteractionAgentRef | null }
  | { type: 'interaction_resolved'; session_id: string; interaction_id: string }
  // A short summary of the plan an ExitPlanMode pause waits on (buffered for replay like `interaction`).
  | { type: 'plan_summary'; session_id: string; interaction_id: string; bullets: string[]; status: 'ok' | 'unavailable' }
  // No longer emitted (agent records replaced them); tolerated and ignored.
  | { type: 'subagent_start'; session_id: string; tool_use_id: string; subagent_type: string; description: string; model?: string }
  | { type: 'subagent_complete'; session_id: string; tool_use_id: string; duration_ms: number; is_error?: boolean }
  | { type: 'file_changed'; session_id: string; path: string; operation: string; tool_use_id: string }
  // `silent`: inside quiet hours and not urgent, so show it without sound.
  // `silenced`: a silence rule held it back.
  | { type: 'notification'; notification_id: string; notification_type: 'notify' | 'question' | 'approval'; session_id: string; title: string; body: string; priority: string; options: string[] | null; option_labels?: Record<string, string>; target_kind?: string; target_id?: string; silenced?: boolean; silence_reason?: string; silence_pattern?: string; silenced_by?: string; redelivered?: boolean; redelivery_count?: number; silent?: boolean }
  // `actor_id` is the person who answered; null for a chat-channel answer.
  | { type: 'notification_answered'; notification_id: string; session_id: string; answer: string; answered_by: string; answered_at?: string | null; actor_id?: string | null; approval_status?: 'answered' | 'snoozed'; dispatch_ok?: boolean; snooze_until?: string }
  | { type: 'notification_expired'; notification_id: string; session_id: string; notification_type: string; title: string }
  // `actor_id` is the person who dismissed the row.
  | { type: 'notification_dismissed'; notification_id: string; session_id: string; notification_type: string; title: string; actor_id?: string | null }
  // The answer becomes a user message written by the person who answered;
  // `actor_id` is null for a chat-channel answer.
  | { type: 'answer_injected'; session_id: string; notification_id: string; title: string; answer: string; answered_by: string; content: string; actor_id?: string | null; client_msg_id?: string | null }
  // `actor_id` is the sender, so a second tab can label the bubble the moment
  // it arrives rather than waiting for the stored row to be readable. Null
  // whenever the ingress recorded nobody, which renders exactly as before.
  // `client_msg_id` is the sending tab's id for the message, so another tab
  // can tell the bubble is still queued.
  // A decision of the skills library that Nerve wrote into the transcript:
  // the stored row, with its id.
  | { type: 'library_decision'; session_id: string; message: { id: number; session_id: string; role: 'assistant'; content: string; blocks: unknown[]; channel: string; created_at: string } }
  | { type: 'user_message'; session_id: string; content: string; blocks?: { type: string; url?: string; filename?: string; media_type?: string; size?: number }[] | null; actor_id?: string | null; client_msg_id?: string | null }
  // The model read a steered message (mode "steer"): the reply so far is one
  // message, then this one, then the rest of the turn. retracted_text is
  // streamed reply text that the runtime took back: it goes from the end of
  // the reply first.
  | { type: 'steer_delivered'; session_id: string; client_msg_id: string; content: string; blocks?: { type: string; url?: string; filename?: string; media_type?: string; size?: number }[] | null; actor_id?: string | null; retracted_text?: string }
  // pending_wakeup_at / has_background_tasks ride along with every transition:
  // a turn can end with the session still parked on scheduled or background
  // work, and the sidebar redraws that row straight from the event (it skips
  // the list refetch for the active session).
  // `background_count` is the number of live agents of the session.
  | { type: 'session_created'; session_id: string; parent_session_id?: string | null }
  | { type: 'session_running'; session_id: string; is_running: boolean; pending_wakeup_at?: string | null; pending_wakeup_created_by_actor_id?: string | null; pending_wakeup_caused_by_actor_id?: string | null; has_background_tasks?: boolean; background_count?: number }
  | { type: 'session_awaiting_input'; session_id: string; awaiting: boolean }
  // Global: a run of a cron job started (it is in the run log, in the chat
  // `session_id`) or ended (its row in the run log is closed).
  | { type: 'cron_run'; session_id: string | null; job_id: string; running: boolean }
  // Kept by the server for one release for old tabs; the agent roster replaces it.
  | { type: 'background_tasks_update'; session_id: string; tasks: { task_id: string; label: string; tool: string; status: 'running' | 'done' | 'failed' | 'timeout' }[] }
  | { type: 'workflow_progress'; session_id: string; tool_use_id: string; workflow: WorkflowSnapshot }
  | { type: 'workflow_run_update'; session_id: string | null; run: WorkflowRun }
  | { type: 'review_loop_update'; session_id: string | null; loop: ReviewLoop; message?: { role: string; content: string; channel?: string; created_at?: string } }
  // Global (session_id is always null): a task row changed anywhere — the
  // API, another tab, or the agent in an unrelated session. Deliberately
  // NOT view-scoped; the board reflects all of them.
  | {
      type: 'task_updated'; session_id: null;
      event: 'created' | 'updated' | 'moved' | 'done' | 'commented' | 'comment_deleted';
      task: Task;
    }
  | { type: 'wakeup'; session_id: string }
  // `triggers` names the agents whose settling started the turn (`more` counts the rest).
  | { type: 'auto_turn'; session_id: string; triggers?: AutoTurnTrigger[]; more?: number }
  | { type: 'model_changed'; session_id: string; from_model: string; to_model: string; downgrade: boolean }
  | { type: 'pong' }
  // Agent roster, per-agent transcript stream, turn queue, sidebar counts.
  | AgentWSMessage;

type MessageHandler = (msg: WSMessage) => void;
type OpenHandler = () => void;

/**
 * Outcome of a send attempt.
 *  - 'sent': payload was written to the open socket.
 *  - 'queued': socket isn't open yet (CONNECTING or reconnect scheduled);
 *    payload is buffered and will flush on the next `onopen`.
 *  - 'dropped': socket is closed with no reconnect pending (or in CLOSING);
 *    the payload was discarded. Caller should surface an error.
 */
export type SendStatus = 'sent' | 'queued' | 'dropped';
/** What a message does while a turn of the session runs. "steer": it goes
 *  into the turn where the runtime can take it, and is queued where it cannot.
 *  "queue": it waits for the turn to end. */
export type SendMode = 'steer' | 'queue';

// Cap the frames other than chat messages that wait for a socket, so a long
// disconnect with many chat switches doesn't grow the queue without bound.
// Past the cap the oldest of them is dropped. Chat messages are never dropped
// from the queue: the caller got 'queued', the bubble is on screen and the
// draft is cleared, so a dropped message would lose the person's text. A
// person types each one, so they stay few. The one queued `switch_session`
// is never dropped either: a queued message for another chat rebinds the
// socket to that chat when it flushes, and only the switch after it puts the
// socket back on the chat on screen.
const MAX_PENDING = 5;

/** The interval of the ping on an open socket. */
const PING_INTERVAL_MS = 30_000;
/** A socket that sends no frame this long after a ping counts as dead. */
const PING_DEADLINE_MS = 10_000;
/**
 * The deadline after the page comes back (a phone wakes, a tab shows again,
 * the network returns). A sleeping phone often stops the connection without
 * a close event, so the socket can show OPEN and be dead.
 */
const WAKE_DEADLINE_MS = 4_000;

/** A chat message that waits in the queue for an open socket. */
export interface QueuedMessage {
  session_id: string;
  content: string;
}

export class NerveWebSocket {
  private ws: WebSocket | null = null;
  private handlers: Set<MessageHandler> = new Set();
  private openHandlers: Set<OpenHandler> = new Set();
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingInterval: ReturnType<typeof setInterval> | null = null;
  /** Closes the socket when no frame arrives in time after a ping. */
  private deadline: ReturnType<typeof setTimeout> | null = null;
  private deadlineAt = 0;
  /**
   * The page came back and the socket must answer a ping first. Frames wait
   * in the queue until it does: a frame sent into a dead socket is lost.
   */
  private checking = false;
  /** Removes the page listeners. */
  private unlisten: (() => void) | null = null;
  private _connected = false;
  private _pending: Record<string, unknown>[] = [];
  private shouldReconnect = true;
  /** The gateway session check that runs before the next retry (hosted only). */
  private probe: Promise<void> | null = null;

  get connected() {
    return this._connected;
  }

  connect() {
    this.shouldReconnect = true;
    this.listen();
    if (this.ws?.readyState === WebSocket.OPEN || this.ws?.readyState === WebSocket.CONNECTING) return;
    if (isHosted()) {
      this.checkSession(true);
      return;
    }
    this.openSocket();
  }

  private openSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const host = window.location.host;
    const url = authUrl(`${protocol}//${host}/ws`);

    const socket = new WebSocket(url);
    this.ws = socket;

    socket.onopen = () => {
      if (this.ws !== socket) return;
      if (isHosted() && !hostedSessionActive()) {
        this.disconnect();
        return;
      }
      this._connected = true;
      this.startPing(socket);
      // Before the queued frames: a handler re-binds the session (and its
      // agent subscriptions) so the queued messages land on the right view.
      this.openHandlers.forEach((h) => {
        try {
          h();
        } catch (e) {
          console.error('WS open handler failed:', e);
        }
      });
      this.flushPending();
    };

    socket.onmessage = (event) => {
      if (this.ws !== socket) return;
      // Any frame shows that the socket is alive.
      this.clearDeadline();
      if (this.checking) {
        this.checking = false;
        this.flushPending();
      }
      try {
        const msg: WSMessage = JSON.parse(event.data);
        this.handlers.forEach((h) => h(msg));
      } catch {
        console.error('Failed to parse WS message:', event.data);
      }
    };

    socket.onclose = () => {
      if (this.ws !== socket) return;
      this._connected = false;
      this.stopPing();
      if (!this.shouldReconnect) return;
      // Behind the gateway, ask about the session before the next retry. The
      // browser does not show why a socket closed: a refused upgrade closes
      // it before it opens, Nerve closes a socket that it cannot authenticate
      // with code 4001, and the gateway closes an open socket when it removes
      // access. The check must run before the next upgrade, because the
      // gateway removes its session cookie when it refuses an upgrade, and
      // after that the check gets 401, not 403.
      if (isHosted()) {
        this.checkSession(false);
        return;
      }
      this.scheduleReconnect();
    };

    socket.onerror = () => {
      if (this.ws !== socket) return;
      this._connected = false;
    };
  }

  disconnect() {
    this.shouldReconnect = false;
    this.unlisten?.();
    this.unlisten = null;
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.probe = null;
    this.stopPing();
    const socket = this.ws;
    this.ws = null;
    socket?.close();
    this._connected = false;
    this._pending = [];
  }

  /** Whether a frame goes out at once (not into the outbox). */
  private canSendNow(): boolean {
    return this.ws?.readyState === WebSocket.OPEN && !this.checking;
  }

  send(data: Record<string, unknown>): SendStatus {
    if (isHosted() && !hostedSessionActive()) return 'dropped';
    if (this.ws?.readyState === WebSocket.OPEN && !this.checking) {
      this.ws.send(JSON.stringify(data));
      return 'sent';
    }
    // Queue while the socket is mid-handshake, a reconnect is scheduled, the
    // gateway session check runs, or the socket must first answer a ping.
    // The drain happens in `onopen` once the new socket is OPEN, or when the
    // socket answers.
    const connecting = this.ws?.readyState === WebSocket.CONNECTING;
    if (connecting || this.reconnectTimer !== null || this.probe !== null || this.checking) {
      this.enqueue(data);
      return 'queued';
    }
    // CLOSING, CLOSED without reconnect, or no socket: caller must handle.
    return 'dropped';
  }

  sendMessage(content: string, sessionId: string, fileIds?: string[], clientMsgId?: string, mode?: SendMode, skill?: string): SendStatus {
    const msg: Record<string, unknown> = { type: 'message', content, session_id: sessionId };
    // Without a mode the server queues a message sent while a turn runs. A
    // steer that has to wait for the socket is queued: the turn that the
    // sender saw can be over when it gets there.
    if (mode) msg.mode = mode === 'steer' && !this.canSendNow() ? 'queue' : mode;
    if (fileIds && fileIds.length > 0) {
      msg.file_ids = fileIds;
    }
    // Lets the server dedupe a retried send and tell this tab when its queued
    // message starts or is cancelled (queue_update.removed).
    if (clientMsgId) {
      msg.client_msg_id = clientMsgId;
    }
    // The skill that the message starts: the server adds its instructions.
    if (skill) msg.skill = skill;
    // No model field: the server resolves the session row's model each
    // turn (sessions.model, set at creation or via PATCH), so the pick is
    // per-chat rather than a client-global override.
    return this.send(msg);
  }

  switchSession(sessionId: string) {
    this.send({ type: 'switch_session', session_id: sessionId });
  }

  stopSession(sessionId: string) {
    this.send({ type: 'stop', session_id: sessionId });
  }

  /**
   * Stream one agent's transcript items to this socket (`agent_event`). Sent
   * only on an open socket, never queued: a subscription dies with its socket,
   * and the `onOpen` handlers subscribe again after a reconnect.
   */
  subscribeAgent(sessionId: string, agentId: string): SendStatus {
    return this.sendIfOpen({ type: 'agent_subscribe', session_id: sessionId, agent_id: agentId });
  }

  unsubscribeAgent(sessionId: string, agentId: string): SendStatus {
    return this.sendIfOpen({ type: 'agent_unsubscribe', session_id: sessionId, agent_id: agentId });
  }

  forkSession(sessionId: string, atMessageId?: string, title?: string) {
    this.send({ type: 'fork', session_id: sessionId, at_message_id: atMessageId, title });
  }

  resumeSession(sessionId: string) {
    this.send({ type: 'resume', session_id: sessionId });
  }

  answerInteraction(sessionId: string, interactionId: string, result: Record<string, unknown> | null, denied = false, message = '') {
    this.send({ type: 'answer_interaction', session_id: sessionId, interaction_id: interactionId, result, denied, message });
  }

  onMessage(handler: MessageHandler) {
    this.handlers.add(handler);
    return () => this.handlers.delete(handler);
  }

  /**
   * Run `handler` whenever a socket opens (the first connect and every
   * reconnect), after the socket counts as connected and before the queued
   * frames flush. Returns the function that removes it.
   */
  onOpen(handler: OpenHandler): () => void {
    this.openHandlers.add(handler);
    return () => {
      this.openHandlers.delete(handler);
    };
  }

  /**
   * Remove the chat messages from the queue and return them, so that their
   * text can go back into the drafts. Other queued frames stay.
   */
  takePendingMessages(): QueuedMessage[] {
    const messages: QueuedMessage[] = [];
    const rest: Record<string, unknown>[] = [];
    for (const data of this._pending) {
      if (data.type === 'message' && typeof data.content === 'string'
        && typeof data.session_id === 'string') {
        messages.push({ session_id: data.session_id, content: data.content });
      } else {
        rest.push(data);
      }
    }
    this._pending = rest;
    return messages;
  }

  /**
   * Queue a frame for the next open socket. Only the chat on screen when the
   * socket opens needs a `switch_session`, so a newer one replaces an older
   * one. Past MAX_PENDING frames other than chat messages and that switch,
   * the oldest of them is dropped; chat messages and the switch always stay.
   */
  private enqueue(data: Record<string, unknown>) {
    if (data.type === 'switch_session') {
      this._pending = this._pending.filter((frame) => frame.type !== 'switch_session');
    }
    this._pending.push(data);
    const others = this._pending.filter(
      (frame) => frame.type !== 'message' && frame.type !== 'switch_session',
    );
    if (others.length > MAX_PENDING) {
      const oldest = others[0];
      this._pending = this._pending.filter((frame) => frame !== oldest);
    }
  }

  /** Send on an open socket; anything else drops the frame (no queueing). */
  private sendIfOpen(data: Record<string, unknown>): SendStatus {
    if (isHosted() && !hostedSessionActive()) return 'dropped';
    if (this.ws?.readyState !== WebSocket.OPEN) return 'dropped';
    this.ws.send(JSON.stringify(data));
    return 'sent';
  }

  private startPing(socket: WebSocket) {
    this.pingInterval = setInterval(() => {
      if (this.ws === socket && socket.readyState === WebSocket.OPEN) {
        this.ping(socket, PING_DEADLINE_MS);
      }
    }, PING_INTERVAL_MS);
  }

  private stopPing() {
    if (this.pingInterval) {
      clearInterval(this.pingInterval);
      this.pingInterval = null;
    }
    this.clearDeadline();
    this.checking = false;
  }

  /** Send a ping and give up on the socket when no frame arrives within `ms`. */
  private ping(socket: WebSocket, ms: number) {
    if (isHosted() && !hostedSessionActive()) return;
    socket.send(JSON.stringify({ type: 'ping' }));
    const at = Date.now() + ms;
    // An earlier deadline stays.
    if (this.deadline !== null && this.deadlineAt <= at) return;
    this.clearDeadline();
    this.deadlineAt = at;
    this.deadline = setTimeout(() => {
      this.deadline = null;
      if (this.ws !== socket) return;
      // Its close event can come minutes later, or never: it no longer counts.
      socket.close();
      this.reconnectNow();
    }, ms);
  }

  private clearDeadline() {
    if (this.deadline !== null) {
      clearTimeout(this.deadline);
      this.deadline = null;
    }
  }

  /**
   * Leave the current socket and connect at once, without the retry delay.
   * The old socket's close event is ignored after this.
   */
  private reconnectNow() {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.stopPing();
    this.ws = null;
    this._connected = false;
    if (!this.shouldReconnect) return;
    if (isHosted()) this.checkSession(true);
    else this.openSocket();
  }

  /**
   * The page is visible again or the network is back. A socket that waits
   * for a retry connects now; an open socket must answer a ping first.
   */
  private wake = () => {
    if (!this.shouldReconnect) return;
    const socket = this.ws;
    if (socket?.readyState === WebSocket.CONNECTING) return;
    if (socket?.readyState === WebSocket.OPEN) {
      if (this.checking || (isHosted() && !hostedSessionActive())) return;
      this.checking = true;
      this.ping(socket, WAKE_DEADLINE_MS);
      return;
    }
    // The gateway session check opens the socket or plans a retry.
    if (this.probe !== null) return;
    // A retry waits, or the socket closed and its close event is late.
    this.reconnectNow();
  };

  private listen() {
    if (this.unlisten !== null || typeof window === 'undefined') return;
    const onVisibility = () => {
      if (document.visibilityState === 'visible') this.wake();
    };
    // A page restored from the back/forward cache.
    const onPageShow = (event: PageTransitionEvent) => {
      if (event.persisted) this.wake();
    };
    document.addEventListener('visibilitychange', onVisibility);
    window.addEventListener('pageshow', onPageShow);
    window.addEventListener('online', this.wake);
    this.unlisten = () => {
      document.removeEventListener('visibilitychange', onVisibility);
      window.removeEventListener('pageshow', onPageShow);
      window.removeEventListener('online', this.wake);
    };
  }

  private flushPending() {
    if (this._pending.length === 0) return;
    // Snapshot then clear so a synchronous error path can't double-send.
    const pending = this._pending;
    this._pending = [];
    for (const data of pending) {
      if (this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify(data));
      }
    }
  }

  private scheduleReconnect() {
    if (!this.shouldReconnect || this.reconnectTimer !== null) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, 3000);
  }

  /**
   * Check immediately after a close to capture a denial before its cookie
   * disappears, and again before every upgrade. An unavailable check is
   * retried without opening a socket or flushing another person's work.
   */
  private checkSession(open: boolean) {
    if (this.probe !== null) return;
    if (!hostedSessionActive()) return;
    const probe: Promise<void> = probeSession(() => this.probe === probe).catch(() => false).then((valid) => {
      // A disconnect during the check makes its answer obsolete.
      if (this.probe !== probe) return;
      this.probe = null;
      if (!hostedSessionActive()) this.shouldReconnect = false;
      else if (valid && open) this.openSocket();
      else this.scheduleReconnect();
    });
    this.probe = probe;
  }
}

export const ws = new NerveWebSocket();

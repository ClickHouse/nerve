import type { WSMessage } from '../../api/websocket';
import type { ChatMessage, PanelTab, Session } from '../../types/chat';
import { rebuildPanelTabsFromBuffer, deriveStatus, extractTodosFromBuffer, extractCCTasksFromBuffer, replayTurn } from '../helpers/bufferReplay';
import { hydrateMessage } from '../../utils/hydrateMessage';
import { reloadSessionsSoon } from '../helpers/sessionsReload';
import { useAgentStore } from '../agentStore';
import type { ChatState } from '../chatStore';
import { planOpensPanel } from './panelHandlers';
import { discardStreamDeltas, finalizeRunningPanels, placeWaiting } from './streamingHandlers';
import { withLiveContext } from '../../components/Chat/contextUsage';
import type { Get, Set } from './types';

/** Tabs the person opened that a replayed buffer knows nothing about. */
const KEPT_ON_REPLAY: ReadonlySet<PanelTab['type']> = new Set(['agents', 'agent', 'files', 'tasks']);

/**
 * The view of a chat with nothing of a session in it: what opening a session
 * starts from, and what is left of a session that the server does not have.
 */
export function emptyChatView(): Partial<ChatState> {
  return {
    messages: [], messagesHasMore: false, loadingEarlier: false,
    streamingBlocks: [], isStreaming: false,
    agentStatus: { state: 'idle' }, contextUsage: null, backendStatus: null, servingModel: null,
    historyExpired: false,
    currentTodos: [], currentCCTasks: [], pendingInteraction: null,
    planSummaries: {}, planEditRequest: null,
    panels: [], activePanelId: null, panelVisible: false,
    modifiedFiles: [], modifiedFilesCount: 0,
    sessionTasks: null, sessionTasksFailed: false,
    sessionWakeup: null,
  };
}

/**
 * Leave streaming mode: running tool calls complete and the streamed blocks
 * become an assistant message. For a turn the server says is over although
 * its done/stopped never reached this tab. A message that waited for its
 * place in that turn waits no more.
 */
export function exitStreaming(s: ChatState): Partial<ChatState> {
  const finalBlocks = s.streamingBlocks.map(b =>
    b.type === 'tool_call' && b.status === 'running'
      ? { ...b, status: 'complete' as const }
      : b,
  );
  const keep = finalBlocks.length > 0 && !(finalBlocks.length === 1 && finalBlocks[0].type === 'auto');
  const messages = placeWaiting(s.messages);
  return {
    ...(keep ? {
      messages: [
        ...messages,
        { role: 'assistant' as const, blocks: finalBlocks, created_at: new Date().toISOString() },
      ],
    } : messages !== s.messages ? { messages } : {}),
    streamingBlocks: [],
    isStreaming: false,
    agentStatus: { state: 'idle' },
  };
}

// ------------------------------------------------------------------ //
//  Session management handlers                                        //
// ------------------------------------------------------------------ //

export function handleSessionUpdated(
  msg: Extract<WSMessage, { type: 'session_updated' }>,
  _get: Get,
  set: Set,
): void {
  set((s) => ({
    sessions: s.sessions.map(sess =>
      sess.id === msg.session_id ? { ...sess, title: msg.title } : sess
    ),
  }));
}

export function handleReviewLoopUpdate(
  msg: Extract<WSMessage, { type: 'review_loop_update' }>,
  get: Get,
  set: Set,
): void {
  // Global event (session_running pattern): update the observer session's
  // loop state everywhere it's listed, and live-append the milestone
  // message when the observer chat is on screen (persisted rows hydrate on
  // reload; this covers the open view).
  const chip = {
    id: msg.loop.id,
    status: msg.loop.status,
    iteration: msg.loop.iteration,
    max_iterations: msg.loop.max_iterations,
    failure_reason: msg.loop.failure_reason,
    budget_usd: msg.loop.budget_usd,
    spent_usd: msg.loop.spent_usd,
    updated_at: msg.loop.updated_at,
  };
  set((s) => ({
    sessions: s.sessions.map(sess =>
      sess.id === msg.session_id ? { ...sess, review_loop: chip } : sess,
    ),
    searchResults: s.searchResults?.map(sess =>
      sess.id === msg.session_id ? { ...sess, review_loop: chip } : sess,
    ) ?? null,
  }));
  // A loop that starts or stops waiting moves its session into or out of
  // "Needs you"; only the server list adds or drops a session from outside
  // the feed.
  reloadSessionsSoon();
  if (msg.message && msg.session_id && msg.session_id === get().activeSession) {
    const content = msg.message.content || '';
    set((s) => ({
      messages: [
        ...s.messages,
        {
          role: 'assistant' as const,
          channel: 'review-loop',
          blocks: [{ type: 'text' as const, content }],
        },
      ],
    }));
  }
}

export function handleSessionStatus(
  msg: Extract<WSMessage, { type: 'session_status' }>,
  get: Get,
  set: Set,
): void {
  // The server bound the socket to this session, so it has it: a session
  // that was missing a connect ago exists now.
  if (get().missingSession === msg.session_id) set({ missingSession: null });
  // The model that answers in place of the session's own, for the header's
  // badge. Its change events reach a session only while it is on screen, so
  // every bind says where the session is now.
  if (msg.serving_model !== undefined) set({ servingModel: msg.serving_model });
  if (msg.history_expired !== undefined) set({ historyExpired: msg.history_expired });
  // The roster snapshot rides on every bind and switch, idle sessions included.
  if (msg.agents) {
    useAgentStore.getState().hydrate(msg.agents);
    // Its live count is this session's sidebar count as well: the row may
    // have missed the zero while the socket was down.
    const live = msg.agents.summary?.live;
    if (typeof live === 'number') {
      const patch = (sess: Session): Session => sess.id === msg.session_id
        ? { ...sess, background_count: live, has_background_tasks: live > 0 }
        : sess;
      set((s) => ({ sessions: s.sessions.map(patch), searchResults: s.searchResults?.map(patch) ?? null }));
    }
  }
  // The bind's snapshot is the server's queue and steering now: a send of
  // this tab that it listed before and lists no more ran or left.
  if (msg.agents) {
    const listed = [...(msg.agents.queue ?? []).map(q => q.client_msg_id), ...(msg.agents.steering ?? []).map(e => e.client_msg_id)];
    useAgentStore.getState().dropConfirmedSends(new Set(listed.filter((id): id is string => !!id)));
  } else if (!msg.is_running) {
    useAgentStore.getState().dropConfirmedSends();
  }
  if (!msg.is_running) {
    // The turn on screen ended while the socket was down (a phone that slept,
    // a dropped network), so its done never came. Leave streaming mode and
    // read the stored reply, which replaces the part that streamed. A
    // question of that turn has no turn to answer any more, and a message
    // that waited for its place in it waits no more.
    if (get().isStreaming) {
      set(s => ({
        messages: placeWaiting(s.messages),
        streamingBlocks: [],
        isStreaming: false,
        agentStatus: { state: 'idle' },
        pendingInteraction: null,
      }));
      finalizeRunningPanels(get);
      void get().catchUp();
    }
    return;
  }

  // Rebuild streaming state from buffered events
  let blocks = get().streamingBlocks.length > 0 ? [...get().streamingBlocks] : [];
  if (blocks.length === 0) {
    // Only rebuild from scratch if we're not already streaming
    blocks = [];
  }
  // The bind has the server's queue and steering as they are now: a message
  // that waited for its place is listed there, or it started or left while
  // the socket was down. No bubble waits any more.
  const placed = placeWaiting(get().messages);
  const bufferedEvents = msg.buffered_events;
  if (bufferedEvents) {
    // Reset blocks and rebuild from buffer. The rows that steered messages
    // made in this turn are made again: the replay holds the whole turn.
    const replayed = replayTurn(bufferedEvents);
    blocks = replayed.blocks;
    const messages = [
      ...placed.filter(m => !m.livePart && !(m.role === 'user' && m.client_msg_id && replayed.steered.has(m.client_msg_id))),
      ...replayed.parts,
    ];
    for (const id of replayed.steered) useAgentStore.getState().steerDelivered(id);
    // Rebuild panel tabs from buffered events
    const restored = rebuildPanelTabsFromBuffer(bufferedEvents);

    // Restore pending interaction from buffer (last interaction event wins),
    // but treat any interaction the buffer later marks resolved as settled so a
    // mid-turn reconnect doesn't re-prompt for an already-answered poll/plan.
    const resolvedInteractionIds = new Set<string>();
    for (const event of bufferedEvents) {
      if (event.type === 'interaction_resolved') {
        resolvedInteractionIds.add((event as Extract<WSMessage, { type: 'interaction_resolved' }>).interaction_id);
      }
    }
    let restoredInteraction: ReturnType<Get>['pendingInteraction'] = null;
    for (const event of bufferedEvents) {
      if (event.type === 'interaction') {
        const ie = event as Extract<WSMessage, { type: 'interaction' }>;
        restoredInteraction = resolvedInteractionIds.has(ie.interaction_id) ? null : {
          interactionId: ie.interaction_id,
          interactionType: ie.interaction_type,
          toolName: ie.tool_name,
          toolInput: ie.tool_input,
          agent: ie.agent ?? null,
        };
      }
    }

    // Restore the plan summaries of the buffered pauses (their cards read them).
    const planSummaries = { ...get().planSummaries };
    for (const event of bufferedEvents) {
      if (event.type === 'plan_summary') {
        const ps = event as Extract<WSMessage, { type: 'plan_summary' }>;
        planSummaries[ps.interaction_id] = { bullets: Array.isArray(ps.bullets) ? ps.bullets : [], status: ps.status };
      }
    }

    // The context meter of the running turn (last context_usage wins).
    let liveContext: Extract<WSMessage, { type: 'context_usage' }> | null = null;
    for (const event of bufferedEvents) {
      if (event.type === 'context_usage') liveContext = event as Extract<WSMessage, { type: 'context_usage' }>;
    }
    if (liveContext) {
      set({ contextUsage: withLiveContext(get().contextUsage, liveContext.context_tokens, liveContext.max_context_tokens) });
    }

    // Restore plan content from buffer (last plan_update event wins)
    let lastPlanContent: string | null = null;
    for (const event of bufferedEvents) {
      if (event.type === 'plan_update') {
        lastPlanContent = (event as Extract<WSMessage, { type: 'plan_update' }>).content;
      }
    }
    // A plan tab kept in the background (see `planOpensPanel`): restored, but
    // it neither opens the panel nor takes the focus.
    let quietPlanId: string | null = null;
    if (lastPlanContent !== null) {
      const planTab = restored.panels.find(p => p.type === 'plan');
      if (planTab) {
        planTab.content = lastPlanContent;
      } else {
        // No plan tab from Task tool_use — main agent wrote the plan directly.
        // Create a transient tab so the user can see the plan content.
        const transientPlan: PanelTab = {
          id: `plan-update-restored`,
          type: 'plan',
          label: 'Plan',
          subagentType: 'Plan',
          description: 'Plan',
          content: lastPlanContent,
          prompt: '',
          streaming: false,
          status: 'complete',
          startedAt: Date.now(),
          completedAt: Date.now(),
          blocks: [],
        };
        restored.panels.push(transientPlan);
        if (planOpensPanel(get())) restored.activePanelId = transientPlan.id;
        else quietPlanId = transientPlan.id;
      }
    }

    // Restore todos panel from the freshest TodoWrite in the buffer. Without
    // this, a client that reconnects mid-turn (page refresh, WS drop, tab
    // backgrounded) sees a stale snapshot from persisted history because the
    // buffered TodoWrite tool_use events fed only streamingBlocks.
    const restoredTodos = extractTodosFromBuffer(bufferedEvents);
    // Same for Claude Code 2.1+ Task* tools.
    const restoredCCTasks = extractCCTasksFromBuffer(bufferedEvents);

    // The buffer rebuilds the workflow / plan tabs. The Agents panel, agent
    // transcripts and the files tab survive a reconnect mid-turn: they are
    // not in the buffer, and an open transcript stays subscribed.
    const restoredIds = new Set(restored.panels.map(p => p.id));
    const current = get();
    const kept = current.panels.filter(p => KEPT_ON_REPLAY.has(p.type) && !restoredIds.has(p.id));
    const panels = [...kept, ...restored.panels];
    const keepActive = kept.some(p => p.id === current.activePanelId);
    const shown = restored.panels.filter(p => p.id !== quietPlanId);
    const update: Record<string, unknown> = {
      isStreaming: true,
      messages,
      streamingBlocks: blocks,
      agentStatus: deriveStatus(blocks),
      panels,
      activePanelId: keepActive ? current.activePanelId : restored.activePanelId ?? kept[kept.length - 1]?.id ?? null,
      panelVisible: keepActive ? current.panelVisible : shown.length > 0 || (kept.length > 0 && current.panelVisible),
      pendingInteraction: restoredInteraction,
      planSummaries,
    };
    if (restoredTodos !== null) {
      update.currentTodos = restoredTodos;
    }
    if (restoredCCTasks !== null) {
      update.currentCCTasks = restoredCCTasks;
    }
    set(update);
  } else {
    set({ messages: placed, isStreaming: true, streamingBlocks: blocks, agentStatus: deriveStatus(blocks) });
  }
}

export function handleSessionSwitched(
  msg: Extract<WSMessage, { type: 'session_switched' }>,
  get: Get,
  _set: Set,
): void {
  // Server assigned a session (e.g., on WebSocket connect via auto-session).
  // Don't override if the URL already names a specific chat — useChatPage's
  // useEffect[sessionId] will switch to it. Otherwise cmd+click on a chat
  // would briefly land on the server's default and then flip to the URL.
  if (!msg.session_id || get().activeSession) return;
  if (typeof window !== 'undefined' && /^\/chat\/.+/.test(window.location.pathname)) return;
  get().switchSession(msg.session_id);
}

export function handleSessionNotFound(
  msg: Extract<WSMessage, { type: 'session_not_found' }>,
  get: Get,
  set: Set,
): void {
  // The server does not have the session on screen. The dispatcher drops the
  // answer for another session; an answer that names none is for no view.
  if (!msg.session_id || msg.session_id !== get().activeSession) return;
  // The chat page shows that in place of the chat. A tab can learn it at a
  // reconnect, with the session's messages, panels and task lists still in
  // the view: nothing of them stays.
  discardStreamDeltas();
  set({ ...emptyChatView(), missingSession: msg.session_id, loading: false });
  useAgentStore.getState().reset(msg.session_id);
}

export function handleSessionForked(
  _msg: Extract<WSMessage, { type: 'session_forked' }>,
  get: Get,
  _set: Set,
): void {
  // Reload sessions to include the new fork
  get().loadSessions();
}

export function handleSessionResumed(
  _msg: Extract<WSMessage, { type: 'session_resumed' }>,
  get: Get,
  _set: Set,
): void {
  // Reload sessions to reflect status change
  get().loadSessions();
}

export function handleSessionArchived(
  msg: Extract<WSMessage, { type: 'session_archived' }>,
  get: Get,
  _set: Set,
): void {
  // Reload sessions to remove archived session
  get().loadSessions();
  if (get().activeSession === msg.session_id) {
    // Switch to most recent remaining session
    const remaining = get().sessions.filter(s => s.id !== msg.session_id);
    if (remaining.length > 0) {
      get().switchSession(remaining[0].id);
    }
  }
}

export function handleSessionRunning(
  msg: Extract<WSMessage, { type: 'session_running' }>,
  get: Get,
  set: Set,
): void {
  // The session on screen that the server did not have runs or ran: it
  // exists now. Its row takes the event as any row does, and then the
  // session is opened again (below), which asks the server and loads it.
  const reopen = msg.session_id === get().activeSession && get().missingSession === msg.session_id;
  // Global broadcast: a session started or stopped running. The event also
  // carries the session's pending work (scheduled wake-up / live background
  // task), so a session that only *looks* idle keeps its parked indicator
  // without waiting for the next list fetch.
  const runState = (sess: Session): Session => ({
    ...sess,
    is_running: msg.is_running,
    pending_wakeup_at: msg.pending_wakeup_at ?? null,
    pending_wakeup_created_by_actor_id: msg.pending_wakeup_created_by_actor_id ?? null,
    pending_wakeup_caused_by_actor_id: msg.pending_wakeup_caused_by_actor_id ?? null,
    has_background_tasks: !!msg.has_background_tasks,
    // The live agent count; an older server sends only the flag.
    background_count: msg.background_count ?? (msg.has_background_tasks ? sess.background_count : 0),
  });
  set(s => {
    const updates: Record<string, unknown> = {
      sessions: s.sessions.map(sess =>
        sess.id === msg.session_id ? runState(sess) : sess,
      ),
      // Also update search results if present
      searchResults: s.searchResults?.map(sess =>
        sess.id === msg.session_id ? runState(sess) : sess,
      ) ?? null,
    };
    // Active session started running from a background trigger (e.g.,
    // background task completion, answer injection) — enter streaming mode
    // so the response is visible and input is disabled.
    // Guard: sendMessage() already sets isStreaming before the WS message,
    // so this only fires for server-initiated runs.
    if (reopen) return updates;
    if (msg.session_id === s.activeSession && msg.is_running && !s.isStreaming) {
      updates.isStreaming = true;
      updates.streamingBlocks = [];
      updates.agentStatus = { state: 'thinking' };
    }
    // Defensive: server says the run ended but the frontend is still in
    // streaming mode.  This happens when done/stopped/error never made
    // it to the client (lost WS message during reconnect, post-stream
    // exception on the server before broadcast_done fired, etc.).
    // Without this branch the chat detail stays on "thinking..." while
    // the sidebar entry has already dropped out of the "Running" group,
    // which looks like the chat is stuck between steps.  The server's
    // backstop in engine.run() ships a synthetic done in most of those
    // cases; this is belt-and-suspenders for when even that signal is
    // missed.
    if (msg.session_id === s.activeSession && !msg.is_running && s.isStreaming) {
      Object.assign(updates, exitStreaming(s));
    }
    return updates;
  });

  if (reopen) {
    // The view gets its state from the session's status after the switch. A
    // row that no list has yet comes with the next read of the lists.
    void get().switchSession(msg.session_id);
    reloadSessionsSoon();
    return;
  }

  if (msg.session_id === get().activeSession) {
    void get().loadWakeup(msg.session_id, !!msg.pending_wakeup_at);
  }

  // A backgrounded feed session that just STOPPED may have produced new content;
  // its updated_at only refreshes via loadSessions() (session_running carries
  // just is_running), so pull a fresh list to keep the unread marker accurate.
  // Scoped: skip the active session (its own stream reloads) and cron/system
  // churn (session ids that never enter the `sessions` feed).
  if (!msg.is_running
      && msg.session_id !== get().activeSession
      && get().sessions.some(sess => sess.id === msg.session_id)) {
    get().loadSessions();
  }
}

export function handleWakeupChanged(
  msg: Extract<WSMessage, { type: 'wakeup_changed' }>,
  get: Get,
  set: Set,
): void {
  // Says nothing about the turn: a reply that streams goes on.
  const apply = (sess: Session): Session => (sess.id === msg.session_id ? {
    ...sess,
    pending_wakeup_at: msg.pending_wakeup_at,
    pending_wakeup_created_by_actor_id: msg.pending_wakeup_created_by_actor_id,
    pending_wakeup_caused_by_actor_id: msg.pending_wakeup_caused_by_actor_id,
  } : sess);
  set(s => ({
    sessions: s.sessions.map(apply),
    searchResults: s.searchResults?.map(apply) ?? null,
  }));
  if (msg.session_id === get().activeSession) {
    void get().loadWakeup(msg.session_id, !!msg.pending_wakeup_at);
  }
}

export function handleSessionAwaitingInput(
  msg: Extract<WSMessage, { type: 'session_awaiting_input' }>,
  _get: Get,
  set: Set,
): void {
  // Global broadcast: a session entered or left the "waiting for input" state
  // (paused on AskUserQuestion / plan mode). Drives the sidebar blue dot.
  set(s => ({
    sessions: s.sessions.map(sess =>
      sess.id === msg.session_id
        ? { ...sess, awaiting_input: msg.awaiting }
        : sess,
    ),
    searchResults: s.searchResults?.map(sess =>
      sess.id === msg.session_id
        ? { ...sess, awaiting_input: msg.awaiting }
        : sess,
    ) ?? null,
  }));
  // As for a review loop: the server list adds or drops a session from
  // outside the feed (a cron session, a later page).
  reloadSessionsSoon();
}

export function handleAnswerInjected(
  msg: Extract<WSMessage, { type: 'answer_injected' }>,
  get: Get,
  set: Set,
): void {
  // Show the injected answer as a user message in the chat, labelled with
  // the person who answered, as the stored row is. The server's id for the
  // message: while the answer waits for the running turn (in the turn queue,
  // or steered into the turn and not read yet) it shows as a row above the
  // composer, and the bubble comes where the agent gets it (MessageList).
  if (msg.session_id !== get().activeSession) return;
  const clientMsgId = msg.client_msg_id ?? null;
  if (clientMsgId && get().messages.some(m => m.client_msg_id === clientMsgId)) return;
  const bubble: ChatMessage = {
    role: 'user',
    blocks: [{ type: 'text', content: msg.content }],
    created_at: new Date().toISOString(),
    actor_id: msg.actor_id ?? null,
    client_msg_id: clientMsgId,
  };
  set(s => ({ messages: [...s.messages, arriving(bubble, get)] }));
}

/**
 * The bubble of a message that another sender wrote (an answer to a question
 * of the agent, another tab's send), as it goes into the open chat. While a
 * turn runs, the server lists the message only a moment after this event (in
 * the turn queue, or steered into the turn). The bubble waits for that
 * (`awaitsPlace`), so that it does not show in the transcript first and then
 * become a row above the composer.
 */
function arriving(bubble: ChatMessage, get: Get): ChatMessage {
  return bubble.client_msg_id && get().isStreaming ? { ...bubble, awaitsPlace: true } : bubble;
}

export function handleLibraryDecision(
  msg: Extract<WSMessage, { type: 'library_decision' }>,
  get: Get,
  set: Set,
): void {
  // Nerve wrote a decision of the skills library into the transcript of this
  // session. The event carries the stored row with its id, so a history read
  // that has it already keeps one card.
  if (msg.session_id !== get().activeSession) return;
  const id = msg.message?.id;
  if (typeof id !== 'number' || get().messages.some(m => m.id === id)) return;
  const hydrated = hydrateMessage(msg.message);
  set(s => ({ messages: [...s.messages, hydrated] }));
}

export function handleUserMessage(
  msg: Extract<WSMessage, { type: 'user_message' }>,
  get: Get,
  set: Set,
): void {
  // A message sent from another client of this session — render the user
  // bubble live. The sender is excluded server-side, so this never duplicates
  // its own optimistic message. hydrateMessage rebuilds any image/file blocks,
  // and carries the sender's actor id so the bubble is labelled immediately
  // with whoever the event names rather than on the next reload.
  if (msg.session_id !== get().activeSession) return;
  // A resend carries the same id and is echoed again before the server drops
  // it as a duplicate: one bubble per id.
  const clientMsgId = msg.client_msg_id ?? null;
  if (clientMsgId && get().messages.some(m => m.client_msg_id === clientMsgId)) return;
  const hydrated = hydrateMessage({ role: 'user', content: msg.content, blocks: msg.blocks ?? undefined, created_at: new Date().toISOString(), actor_id: msg.actor_id ?? null });
  // The sending tab's id: while the message waits in the server queue, this
  // tab shows it as a queue row and hides the bubble (MessageList).
  set(s => ({ messages: [...s.messages, arriving({ ...hydrated, client_msg_id: clientMsgId }, get)] }));
}

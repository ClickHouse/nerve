import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation, useNavigate, useParams } from 'react-router-dom';
import { useShallow } from 'zustand/react/shallow';
import { PERSISTENT_EFFORT, TASKS_PANEL_ID, backendCanFork, offersPersistent, useChatStore } from '../stores/chatStore';
import { setSessionTitle } from '../stores/titleStore';
import { SessionSidebar } from '../components/Chat/SessionSidebar';
import { MessageList } from '../components/Chat/MessageList';
import { CronRunBar } from '../components/Chat/CronRunBar';
import { useCronBoardStore } from '../stores/cronBoardStore';
import { cronJobOfSession } from '../utils/cronBoard';
import { ChatInput } from '../components/Chat/ChatInput';
import { ApprovalCard } from '../components/Chat/ApprovalCard';
import { InteractiveQuestionCard } from '../components/Chat/InteractiveQuestionCard';
import { ContextBar } from '../components/Chat/ContextBar';
import { TodoPanel } from '../components/Chat/TodoPanel';
import { SidePanel } from '../components/Chat/SidePanel';
import { ChatWidthHandle } from '../components/Chat/ChatWidthHandle';
import { AgentDock } from '../components/Chat/agents/AgentDock';
import { MessageChatContext } from '../components/Chat/messageChat';
import { ForceStopDialog } from '../components/Chat/agents/ForceStopDialog';
import { StopAllDialog } from '../components/Chat/agents/StopAllDialog';
import { StopEscalationBanner } from '../components/Chat/agents/StopEscalationBanner';
import { ReviewLoopCard } from '../components/Chat/ReviewLoopCard';
import { SessionCreator } from '../components/Chat/ActorLabel';
import { AlertTriangle, Loader2, Files, GitBranch, ListChecks, Plus } from '../components/ui/icons';
import { Button, PaneToggle } from '../components/ui';
import { api } from '../api/client';
import { useKeyboardShortcuts } from '../hooks/useKeyboardShortcuts';
import { useIsMobile } from '../hooks/useMediaQuery';
import { useFetchedSession } from '../hooks/useFetchedSession';
import { FOCUS_COMPOSER_COMBO, type ShortcutDef } from '../utils/keyboard';
import { copyToClipboard } from '../utils/clipboard';
import { forkChat } from '../utils/forkChat';
import { findSessionById } from '../utils/findSession';
import { modelLabel } from '../utils/modelNames';
import type { LangfuseLinkStatus } from '../utils/langfuseLinks';
import { LangfuseControls } from '../components/Chat/LangfuseControls';
import { ShareDialog } from '../components/Chat/share/ShareDialog';
import { ShareChatButton, SharedMarker } from '../components/Chat/share/ShareControls';
import { useChatShares } from '../components/Chat/share/useChatShares';
import type { ChatMessage, TextBlockData } from '../types/chat';

const STATUS_LABELS: Record<string, string> = {
  thinking: 'Thinking...',
  writing: 'Writing...',
};

// The colours of the header's agent backend badge, one hue per backend.
const BACKEND_BADGE: Record<string, string> = {
  claude: 'text-hue-orange border-hue-orange/25 bg-hue-orange/10',
  codex: 'text-hue-teal border-hue-teal/25 bg-hue-teal/10',
  antigravity: 'text-hue-blue border-hue-blue/25 bg-hue-blue/10',
};

/**
 * The chat page. What a widget of an answer saves is kept with its chat, so
 * everything the page shows is told which chat it is in. A stored message
 * says that for itself (`MessageList`); this is for what the server has not
 * handed out yet, the answer that is being written.
 */
export function ChatPage() {
  const activeSession = useChatStore(s => s.activeSession);
  return (
    <MessageChatContext.Provider value={activeSession || null}>
      <ChatPageView />
    </MessageChatContext.Provider>
  );
}

function ChatPageView() {
  const { sessionId } = useParams();
  const navigate = useNavigate();
  const location = useLocation();
  // A suggested first message (the setup wizard's "Say hello"), read once
  // from the navigation state so a later history entry does not re-seed.
  const [suggestedMessage] = useState<string | null>(() => {
    const seed = (location.state as { suggestedMessage?: unknown } | null)?.suggestedMessage;
    return typeof seed === 'string' && seed.trim() ? seed : null;
  });
  // Nothing here selects streamingBlocks or the panels array: both change for
  // each streamed token. StreamingMessage subscribes to the blocks itself.
  const {
    sessions, archivedSessions, systemSessions, activeSession, virtualSession, messages,
    isStreaming, loading,
    agentStatus, contextUsage, backendStatus, servingModel, currentTodos, currentCCTasks,
    sidebarCollapsed, mobileSidebarOpen, panelVisible,
    modifiedFiles, modifiedFilesCount, sessionTasks,
    backendDefault, newChatBackend,
    loadSessions, switchSession, createSession, deleteSession,
    sendMessage, stopSession, toggleSessionList, setMobileSidebarOpen, openFilesPanel, openTasksPanel,
  } = useChatStore(useShallow(s => ({
    sessions: s.sessions,
    archivedSessions: s.archivedSessions,
    systemSessions: s.systemSessions,
    activeSession: s.activeSession,
    virtualSession: s.virtualSession,
    messages: s.messages,
    isStreaming: s.isStreaming,
    loading: s.loading,
    agentStatus: s.agentStatus,
    contextUsage: s.contextUsage,
    backendStatus: s.backendStatus,
    servingModel: s.servingModel,
    currentTodos: s.currentTodos,
    currentCCTasks: s.currentCCTasks,
    sidebarCollapsed: s.sidebarCollapsed,
    mobileSidebarOpen: s.mobileSidebarOpen,
    panelVisible: s.panelVisible,
    modifiedFiles: s.modifiedFiles,
    modifiedFilesCount: s.modifiedFilesCount,
    sessionTasks: s.sessionTasks,
    backendDefault: s.backendDefault,
    newChatBackend: s.newChatBackend,
    loadSessions: s.loadSessions,
    switchSession: s.switchSession,
    createSession: s.createSession,
    deleteSession: s.deleteSession,
    sendMessage: s.sendMessage,
    stopSession: s.stopSession,
    toggleSessionList: s.toggleSessionList,
    setMobileSidebarOpen: s.setMobileSidebarOpen,
    openFilesPanel: s.openFilesPanel,
    openTasksPanel: s.openTasksPanel,
  })));
  const hasPanels = useChatStore(s => s.panels.length > 0);
  // The server does not have the session of this address: a link that
  // outlived its session, or a session deleted in another tab.
  const sessionMissing = useChatStore(s => !!s.activeSession && s.missingSession === s.activeSession);
  const filesPanelActive = useChatStore(s => s.panels.some(p => p.id === 'files-panel'));
  const tasksPanelActive = useChatStore(s => s.panels.some(p => p.id === TASKS_PANEL_ID));

  // The active session row may live in the feed or a lazy archived/system
  // group. A session that none of them has loaded is read by its id.
  const listedSessionRow = findSessionById(activeSession, sessions, archivedSessions, systemSessions);
  const fetchedSessionRow = useFetchedSession(
    listedSessionRow || !activeSession || virtualSession?.id === activeSession ? null : activeSession,
  );
  const activeSessionRow = listedSessionRow ?? fetchedSessionRow ?? undefined;
  // The cron job whose run this chat is: its bar stands above the transcript,
  // and the job's prompt, the same in every run, is folded.
  const cronJob = activeSessionRow?.origin_detail?.cron_job ?? cronJobOfSession(activeSession);
  const cronPromptFile = useCronBoardStore(
    s => (cronJob ? s.jobs.find(job => job.id === cronJob)?.prompt_file : undefined),
  );
  const cronPromptLabel = cronPromptFile ? `Job prompt · ${cronPromptFile}` : 'Job prompt';

  // Forks of THIS chat keyed by their anchor message — MessageList marks the
  // divergence points with a pill. Memoized so the memo'd list doesn't
  // re-render on unrelated store churn.
  const messageForks = useMemo(() => {
    const map = new Map<string, { id: string; title: string }[]>();
    for (const s of sessions) {
      if (s.parent_session_id !== activeSession) continue;
      if (!s.forked_from_message || !s.id.startsWith('fork-')) continue;
      const arr = map.get(s.forked_from_message) ?? [];
      arr.push({ id: s.id, title: s.title || s.id });
      map.set(s.forked_from_message, arr);
    }
    return map.size > 0 ? map : undefined;
  }, [sessions, activeSession]);

  // Forkable = a real session with a native conversation to branch from, on
  // a backend that can branch it.
  const backendOptions = useChatStore(s => s.backendOptions);
  const historyExpired = useChatStore(s => s.historyExpired);
  const canForkSession = !!activeSessionRow?.sdk_session_id
    && !historyExpired
    && backendCanFork(backendOptions, activeSessionRow.backend);

  // Below `md` the session list becomes an off-canvas drawer. Its open state is
  // deliberately NOT `sidebarCollapsed`: that one is a persisted desktop
  // preference (default: expanded), and reusing it would both pop the drawer
  // open on first load and let a phone overwrite the desktop layout. It lives
  // in the store rather than here so the global Cmd+K shortcut can open it.
  const isMobile = useIsMobile();
  const sessionListOpen = isMobile ? mobileSidebarOpen : !sidebarCollapsed;

  // Retire the drawer on the way out of the phone layout, so a later resize
  // back down doesn't arrive with an overlay already on screen. Nothing
  // flashes on the way out: above `md` the drawer state is not read at all.
  useEffect(() => {
    if (!isMobile) setMobileSidebarOpen(false);
  }, [isMobile, setMobileSidebarOpen]);

  // Picking a conversation should reveal it, not leave the list covering it.
  // The drawer closes itself the moment one of its links is tapped — including
  // a tap on the conversation that is already open, which never reaches here
  // because `activeSession` doesn't change. This is the backstop for switches
  // from anywhere else (browser Back, a deep link). The first resolution of
  // `activeSession` out of '' is skipped: it lands after the initial load and
  // would otherwise slam the drawer shut right after Cmd+K opened it.
  const previousSession = useRef(activeSession);
  useEffect(() => {
    const switched = previousSession.current && previousSession.current !== activeSession;
    previousSession.current = activeSession;
    if (switched) setMobileSidebarOpen(false);
  }, [activeSession, setMobileSidebarOpen]);

  // Fork the active chat — optionally from a specific message. The fork is
  // a real server session immediately; jump into it (push, not replace, so
  // Back returns to the source chat).
  const handleFork = useCallback(async (atMessageId?: number) => {
    const { activeSession: source, virtualSession: virt } = useChatStore.getState();
    if (!source || virt?.id === source) return; // nothing to fork in a new chat
    const forkId = await forkChat(source, atMessageId);
    if (forkId) navigate(`/chat/${forkId}`);
  }, [navigate]);

  const handleForkMessage = useCallback((messageId: number) => {
    void handleFork(messageId);
  }, [handleFork]);

  // Shares of this chat: the whole chat (header) and single answers (the
  // message toolbar). A new chat that the server does not have yet, or a
  // session that does not exist, has nothing to share.
  const shareSession = activeSession && !sessionMissing && virtualSession?.id !== activeSession
    ? activeSession : null;
  const shares = useChatShares(shareSession);
  const [shareTarget, setShareTarget] = useState<{ session: string; messageId: number | null } | null>(null);
  const canShareChat = shares.enabled && !!shareSession && messages.length > 0;
  const handleShareMessage = useCallback((messageId: number) => {
    const { activeSession: session } = useChatStore.getState();
    if (session) setShareTarget({ session, messageId });
  }, []);

  // Chat-scoped keyboard shortcuts. Global ones (new chat, search, modal,
  // Esc cascade) live in <GlobalShortcuts /> in App.tsx.
  const chatShortcuts = useMemo<ShortcutDef[]>(() => [
    {
      id: 'chat-toggle-panel',
      combo: { mod: true, key: '\\' },
      description: 'Toggle side panel',
      section: 'chat',
      action: () => useChatStore.getState().togglePanel(),
    },
    {
      id: 'chat-toggle-agents',
      combo: { mod: true, shift: true, key: 'e' },
      description: 'Toggle the agents panel',
      section: 'chat',
      action: () => useChatStore.getState().toggleAgentsPanel(),
    },
    {
      id: 'chat-toggle-sidebar',
      combo: { mod: true, shift: true, key: 's' },
      description: 'Toggle session sidebar',
      section: 'chat',
      // Not `toggleSidebar`: below `md` that would silently rewrite the
      // persisted desktop preference and move nothing on screen.
      action: () => useChatStore.getState().toggleSessionList(),
    },
    {
      id: 'chat-focus-input',
      combo: FOCUS_COMPOSER_COMBO,
      description: 'Focus message input',
      section: 'chat',
      allowInInput: true,
      action: () => {
        const el = document.getElementById('nerve-chat-input');
        if (el instanceof HTMLTextAreaElement) el.focus();
      },
    },
    {
      id: 'chat-copy-last',
      combo: { mod: true, shift: true, key: 'c' },
      description: 'Copy last response',
      section: 'chat',
      action: () => {
        const text = getLastAssistantText(useChatStore.getState().messages);
        if (text) void copyToClipboard(text);
      },
    },
    {
      id: 'chat-fork',
      combo: { mod: true, shift: true, key: 'f' },
      description: 'Fork this chat',
      section: 'chat',
      when: () => canForkSession,
      action: () => { void handleFork(); },
    },
    {
      id: 'chat-delete-current',
      combo: { mod: true, shift: true, key: 'Backspace' },
      description: 'Delete current conversation',
      section: 'chat',
      action: () => {
        const id = useChatStore.getState().activeSession;
        if (!id) return;
        if (window.confirm('Delete this conversation?')) {
          void useChatStore.getState().deleteSession(id);
        }
      },
    },
  ], [handleFork, canForkSession]);

  useKeyboardShortcuts(chatShortcuts);

  // URL → activeSession is handled by the useEffect[sessionId] below.
  // activeSession → URL is intentionally NOT done as a mirror effect —
  // that races with `loadSessions()` (which starts with sessions=[], so any
  // "URL is unknown to us" check is unreliable on a fresh tab) and with the
  // server's `session_switched` WS message that fires before our store
  // knows the URL's session exists. Instead we navigate explicitly from
  // each call-site that changes the active session without a URL change.
  const handleCreateSession = useCallback(async () => {
    await createSession();
    const next = useChatStore.getState().activeSession;
    if (next) navigate(`/chat/${next}`, { replace: true });
  }, [createSession, navigate]);

  const handleDeleteSession = useCallback(async (id: string) => {
    await deleteSession(id);
    const next = useChatStore.getState().activeSession;
    if (next) navigate(`/chat/${next}`, { replace: true });
    else navigate('/chat', { replace: true });
  }, [deleteSession, navigate]);

  const handleDiscardNewChat = useCallback(() => {
    const discarded = useChatStore.getState().virtualSession?.id;
    useChatStore.getState().discardVirtualSession();
    // The view fell back to another session, or to none. An address that
    // named the discarded chat follows it: that id opens nothing any more.
    if (discarded && sessionId === discarded) {
      const next = useChatStore.getState().activeSession;
      navigate(next ? `/chat/${next}` : '/chat', { replace: true });
    }
  }, [sessionId, navigate]);

  // A new chat has a temporary id until the server creates it, at its first
  // message, upload or review loop. The address then still names the
  // temporary id, which opens nothing: a reload or a copied link would say
  // that the session does not exist. The store does the creation, so it is
  // seen from here: the address takes the real id while this chat is on screen.
  const adoptedSession = useChatStore(s => s.adoptedSession);
  useEffect(() => {
    if (adoptedSession && sessionId === adoptedSession.temporary && activeSession === adoptedSession.real) {
      navigate(`/chat/${adoptedSession.real}`, { replace: true });
    }
  }, [adoptedSession, sessionId, activeSession, navigate]);

  // Give the active session's title to the browser tab title (titleStore).
  // Same cleaning rules as the sidebar (strip leading '#' and 'Implement:'
  // prefix). No session title when leaving the chat page or when there's no
  // active session yet.
  useEffect(() => {
    if (!activeSessionRow) {
      setSessionTitle(null);
      return;
    }
    const raw = activeSessionRow.title || activeSessionRow.id;
    const clean = raw.replace(/^#+\s*/, '').replace(/^Implement:\s*/i, '');
    setSessionTitle(clean);
    return () => { setSessionTitle(null); };
  }, [activeSession, activeSessionRow]);

  // Langfuse status — fetched once. With observability enabled the header
  // shows the link to the session's traces in Langfuse and, with
  // `langfuse.sessions: opt_in`, the session's tracing switch.
  const [langfuse, setLangfuse] = useState<LangfuseLinkStatus | null>(null);
  useEffect(() => {
    api.getObservabilityStatus()
      .then(s => setLangfuse({
        host: s.langfuse.host,
        enabled: s.langfuse.enabled,
        project_id: s.langfuse.project_id ?? null,
        mode: s.langfuse.mode,
      }))
      .catch(() => setLangfuse(null));
  }, []);
  const setSessionLangfuseTrace = useChatStore(s => s.setSessionLangfuseTrace);

  useEffect(() => {
    loadSessions().then(() => {
      if (sessionId) {
        // URL has explicit session — switch to it
        if (sessionId !== activeSession || messages.length === 0) {
          switchSession(sessionId);
        }
      } else if (!activeSession || useChatStore.getState().missingSession === useChatStore.getState().activeSession) {
        // No URL param, and no active session yet or one that the server does
        // not have. A restored unsent chat wins over the most recent real
        // one: it only survives a reload when it still holds draft text, and
        // dropping the user somewhere else would hide the very prompt they
        // were writing. A suggested first message
        // (from setup) opens a fresh chat rather than landing in an old one.
        const { sessions: loaded, virtualSession } = useChatStore.getState();
        if (suggestedMessage && !virtualSession) {
          void createSession();
        } else if (virtualSession) {
          switchSession(virtualSession.id);
        } else if (loaded.length > 0) {
          switchSession(loaded[0].id);
        }
        // Otherwise, the server's session_switched WS message will set it
      }
    });
  }, [sessionId]); // eslint-disable-line react-hooks/exhaustive-deps


  const statusLabel = agentStatus.state === 'tool'
    // The model of a Codex chat waits inside its turn (its sleep tool).
    ? (agentStatus.toolName === 'Sleep' ? 'Resting...' : `Using ${agentStatus.toolName}...`)
    : STATUS_LABELS[agentStatus.state] || null;

  const fileCount = modifiedFiles.length || modifiedFilesCount;
  const taskCount = sessionTasks?.length ?? 0;
  // SidePanel renders nothing without a tab, so it only covers the column when
  // there is one.
  const panelCoversColumn = isMobile && panelVisible && hasPanels;

  return (
    // `relative` anchors the mobile side panel, which covers this column but
    // deliberately not the bottom nav below it.
    <div className="h-full flex relative">
      <SessionSidebar
        sessions={sessions}
        activeSession={activeSession}
        agentStatus={agentStatus}
        onCreate={handleCreateSession}
        onDelete={handleDeleteSession}
        onDiscardNewChat={handleDiscardNewChat}
        collapsed={!sessionListOpen}
        layout={isMobile ? 'drawer' : 'column'}
        onRequestClose={() => setMobileSidebarOpen(false)}
      />

      {/* Main content area: chat column + optional plan panel */}
      <div className="flex-1 flex min-w-0">
        {/* Chat column. On a phone the side panel covers it completely, so it
            goes inert while that is open: the panel is not a modal — the nav
            below it stays reachable on purpose — and without this, Tab would
            walk through a transcript and a composer nobody can see. Marking it
            inert also moves focus off the covered composer, so keystrokes stop
            landing in a box that is no longer on screen. */}
        <div
          className="flex-1 flex flex-col min-w-0"
          inert={panelCoversColumn ? true : undefined}
        >
          {/* Header — fixed 48px so its bottom border lines up with the
              session list's search header (SessionSidebar) and matches the
              PageHeader bar on every other page. */}
          <div className="h-12 box-border border-b border-border-subtle px-4 lg:px-6 flex items-center justify-between gap-2 bg-bg shrink-0">
            <div className="flex items-center gap-2 min-w-0">
              <PaneToggle open={sessionListOpen} onToggle={toggleSessionList} label="sidebar" />
              <span className="font-medium text-sm truncate">
                {sessionMissing
                  ? 'Session not found'
                  : virtualSession?.id === activeSession
                    ? 'New chat'
                    : (activeSessionRow?.title || activeSession)}
              </span>
              {/* A session that does not exist has no backend to name. */}
              {!sessionMissing && (() => {
                const backend = virtualSession?.id === activeSession
                  ? (newChatBackend ?? backendDefault ?? 'claude')
                  : (activeSessionRow?.backend ?? 'claude');
                return (
                  <span
                    title={`Agent backend: ${backend}`}
                    // Which backend is running is identity, not status, so
                    // this stays on the `hue-*` scale.
                    className={`hidden md:inline shrink-0 text-2xs uppercase tracking-wide px-1.5 py-0.5 rounded border ${
                      BACKEND_BADGE[backend] ?? BACKEND_BADGE.claude
                    }`}
                  >
                    {backend}
                  </span>
                );
              })()}
              {/* Who started this chat. Unlike the labels in the session list
                  and the transcript, this one does not wait for a second
                  person: the header describes one session, so the answer is
                  never a repetition, and this is the only place it is spelled
                  out. A session with no recorded creator — all history, and
                  anything an ingress did not attribute — renders nothing. */}
              <SessionCreator actorId={activeSessionRow?.created_by_actor_id} />
              {(() => {
                const model = activeSessionRow?.model;
                // The chat's own effort, when it has one (Default adds nothing).
                // Persistent mode on a model without it runs at the default
                // effort, so it adds nothing either.
                const picked = activeSessionRow?.effort;
                const effort = picked === PERSISTENT_EFFORT && !offersPersistent(
                  backendOptions, activeSessionRow?.backend, model, activeSessionRow?.source,
                ) ? null : picked;
                // The provider can answer with another model than the chat's
                // own (a fallback under load). The badge then names the model
                // that answers, in the tone of the chat's "Model downgraded"
                // marker, and goes back with the "Model changed" one.
                const serving = servingModel || null;
                const shown = serving ?? model;
                return shown ? (
                  <span
                    title={serving && model
                      ? `Served by ${serving} in place of this chat's model, ${model}`
                      : undefined}
                    className={`hidden md:inline shrink-0 text-xs px-1.5 py-0.5 rounded ${
                      serving ? 'text-warning bg-warning-bg' : 'text-text-faint bg-surface-raised'
                    }`}
                  >
                    {modelLabel(shown)}{effort ? ` · ${effort}` : ''}
                  </span>
                ) : null;
              })()}
              {(() => {
                // Live review-loop chip for observer sessions (fed by the
                // global review_loop_update event; rehydrate via reload).
                const rl = activeSessionRow?.review_loop;
                if (!rl) return null;
                const live = rl.status === 'implementing' || rl.status === 'verifying' || rl.status === 'pending';
                const label = rl.status === 'awaiting_user'
                  ? `needs decision${rl.failure_reason ? ` (${rl.failure_reason})` : ''}`
                  : rl.status === 'passed' ? 'passed'
                  : rl.status === 'failed' ? `failed${rl.failure_reason ? ` (${rl.failure_reason})` : ''}`
                  : rl.status === 'killed' ? 'killed'
                  : rl.status;
                // A review loop's state is status, so these are the feedback
                // tokens. The default branch is the live loop, which takes the
                // same green as `passed`.
                const tone = rl.status === 'passed'
                  ? 'text-success border-success-border bg-success-bg'
                  : rl.status === 'awaiting_user'
                  ? 'text-warning border-warning-border bg-warning-bg'
                  : rl.status === 'failed' || rl.status === 'killed'
                  ? 'text-error border-error-border bg-error-bg'
                  : 'text-success border-success-border bg-success-bg';
                return (
                  <span
                    title={`Review loop ${rl.id}: ${rl.status}${rl.failure_reason ? ` — ${rl.failure_reason}` : ''}`}
                    className={`text-xs px-1.5 py-0.5 rounded border flex items-center gap-1.5 ${tone}`}
                  >
                    {live && <span className="w-1.5 h-1.5 rounded-full bg-current animate-pulse" />}
                    🔁 {rl.iteration}/{rl.max_iterations} — {label}
                  </span>
                );
              })()}
              {statusLabel && (
                <div className="flex items-center gap-1.5 min-w-0 text-xs text-text-muted">
                  <Loader2 size={12} className="shrink-0 animate-spin text-accent" />
                  <span className="truncate">{statusLabel}</span>
                </div>
              )}
              {backendStatus?.subtype === 'codex_rate_limits' && (() => {
                const rateLimits = backendStatus.data.rateLimits as
                  | { primary?: { usedPercent?: number } }
                  | undefined;
                const used = rateLimits?.primary?.usedPercent;
                return (
                  <span
                    className="text-xs text-text-faint"
                    title={JSON.stringify(backendStatus.data)}
                  >
                    Codex limit{typeof used === 'number' ? ` ${used}% used` : ' updated'}
                  </span>
                );
              })()}
            </div>
            <div className="flex items-center gap-2 shrink-0">
              {canShareChat && shares.chat && (
                <span className="hidden md:inline-flex">
                  <SharedMarker share={shares.chat} />
                </span>
              )}
              {canShareChat && (
                <ShareChatButton
                  shared={!!shares.chat}
                  onClick={() => { if (shareSession) setShareTarget({ session: shareSession, messageId: null }); }}
                />
              )}
              {canForkSession && (
                <Button
                  variant="subtle"
                  size="xs"
                  onClick={() => void handleFork()}
                  title="Fork this chat — branch a new chat that shares this conversation (⌘⇧F)"
                >
                  <GitBranch size={14} />
                  <span className="hidden lg:inline">Fork</span>
                </Button>
              )}
              {/* House convention for a tinted action: the identity hue rides
                  the icon and the label stays neutral, so nothing competes
                  with `subtle`'s own text colour. */}
              {fileCount > 0 && (
                <Button variant="subtle" size="xs" onClick={openFilesPanel} title="Modified files">
                  <Files size={14} className={filesPanelActive ? 'text-hue-teal' : undefined} />
                  <span className="tabular-nums">{fileCount}</span>
                </Button>
              )}
              {taskCount > 0 && (
                <Button
                  variant="subtle"
                  size="xs"
                  onClick={openTasksPanel}
                  title="Tasks from this session"
                  aria-label={`Tasks from this session (${taskCount})`}
                  // On a phone, the last button of the header: the pseudo-element
                  // makes the tap target 44 px high (10 px up and down) and wider
                  // (4 px into the gap, 12 px into the header's padding).
                  className="relative max-md:before:absolute max-md:before:-inset-y-2.5 max-md:before:-left-1 max-md:before:-right-3 max-md:before:content-['']"
                >
                  <ListChecks size={14} className={tasksPanelActive ? 'text-hue-blue' : undefined} />
                  <span className="tabular-nums">{taskCount}</span>
                </Button>
              )}
              {contextUsage && activeSession && (
                <ContextBar
                  key={`context-${activeSession}`}
                  usage={contextUsage}
                  sessionId={activeSession}
                  backend={activeSessionRow?.backend ?? 'claude'}
                  busy={isStreaming}
                  sessionCostUsd={activeSessionRow?.total_cost_usd}
                />
              )}
              {activeSession && !sessionMissing && (
                <LangfuseControls
                  status={langfuse}
                  sessionId={activeSession}
                  traced={activeSessionRow?.langfuse_trace}
                  onToggle={setSessionLangfuseTrace}
                />
              )}
              {/* The page's primary CTA, far top-right like every other page. */}
              <Button
                variant="primary"
                size="sm"
                onClick={() => void handleCreateSession()}
                title="New chat"
                className="shrink-0 whitespace-nowrap"
              >
                <Plus size={14} /> New chat
              </Button>
            </div>
          </div>

          {/* Fork provenance strip — orients a freshly opened fork: where it
              branched from, one click back to the source. */}
          {activeSessionRow?.id.startsWith('fork-') && (() => {
            const parentId = activeSessionRow.parent_session_id;
            const parentRow = parentId
              ? findSessionById(parentId, sessions, archivedSessions, systemSessions)
              : undefined;
            return (
              <div className="border-b border-border-subtle bg-hue-violet/[0.06] px-3 md:px-5 py-1.5 flex items-center gap-1.5 text-xs text-text-muted shrink-0">
                <GitBranch size={12} className="text-hue-violet shrink-0" />
                {parentRow ? (
                  <>
                    <span className="shrink-0">Forked from</span>
                    <Link
                      to={`/chat/${parentRow.id}`}
                      className="truncate text-text-secondary hover:text-text underline-offset-2 hover:underline"
                    >
                      {parentRow.title || parentRow.id}
                    </Link>
                  </>
                ) : (
                  <span>Forked from another chat</span>
                )}
                {activeSessionRow.forked_from_message && (
                  <span className="shrink-0 text-text-faint">· branched mid-conversation</span>
                )}
              </div>
            );
          })()}

          {/* Review-loop dashboard — sticky above the transcript for
              observer sessions: live criteria, attempt timeline with
              watch-the-leg jumps, inline decisions when parked. */}
          {(() => {
            const rl = activeSessionRow?.review_loop;
            return rl ? <ReviewLoopCard key={rl.id} loopId={rl.id} /> : null;
          })()}

          {/* The job and its runs, above the chat of a cron run. */}
          {cronJob && !sessionMissing && (
            <CronRunBar key={cronJob} jobId={cronJob} sessionId={activeSession} />
          )}

          {/* Messages region: wraps the scrollable list so the width handle
              anchors to the reading-column edge. The header and composer keep
              their own full width. */}
          <div className="relative flex-1 flex flex-col min-h-0">
            {loading ? (
              <div className="flex-1 flex items-center justify-center text-text-faint">Loading...</div>
            ) : sessionMissing ? (
              <div role="status" className="flex-1 flex flex-col items-center justify-center gap-2 text-center px-6">
                <p className="text-text-faint text-lg">This session does not exist</p>
                <p className="text-sm text-text-muted max-w-md">
                  It was deleted, or it was a new chat that was never sent. Open another session
                  from the list, or start a new chat.
                </p>
                <Button variant="secondary" size="sm" onClick={() => void handleCreateSession()}>
                  New chat
                </Button>
              </div>
            ) : (
              <MessageList
                messages={messages}
                isStreaming={isStreaming}
                unlistedSession={fetchedSessionRow}
                cronPrompt={cronJob ? cronPromptLabel : undefined}
                onForkMessage={canForkSession ? handleForkMessage : undefined}
                messageForks={messageForks}
                onShareMessage={shares.enabled && shareSession ? handleShareMessage : undefined}
                messageShares={shares.answers}
              />
            )}
            <ChatWidthHandle />
          </div>

          <TodoPanel todos={currentTodos} ccTasks={currentCCTasks} />

          <InteractiveQuestionCard />
          <ApprovalCard />

          {historyExpired && !sessionMissing && (
            <div
              role="status"
              className="mx-4 mt-2 flex items-center gap-2 px-3 py-2 rounded-lg border border-warning-border bg-warning-bg text-warning text-xs shrink-0"
            >
              <AlertTriangle size={14} className="shrink-0" aria-hidden="true" />
              <span>
                The agent's history of this chat has expired: it does not see the messages above,
                and the next message starts a new conversation.
              </span>
            </div>
          )}

          {/* What a Stop could not do alone (force, or confirm stopping agents). */}
          <StopEscalationBanner />
          {/* The session's agents in one line; opens the Agents panel. */}
          <AgentDock sessionId={activeSession} />

          {/* The composer always sends: while a turn runs, `isStreaming` swaps
              Send for Queue next to the split Stop, and a message sent then
              waits in the server's queue and runs next. Agents running in the
              background never put it in that state. */}
          {/* No composer in sight for a session that does not exist: a message
              for it has nowhere to go. It stays mounted, so that what it holds
              is not lost and it does not start over when it comes back. */}
          <div className={sessionMissing ? 'hidden' : 'contents'}>
            <ChatInput
              onSend={sendMessage}
              onStop={stopSession}
              isStreaming={isStreaming}
              seed={suggestedMessage}
            />
          </div>

          {/* Portals: the stop confirmations, and the share dialog. */}
          <StopAllDialog />
          <ForceStopDialog />
          {shareTarget && (
            <ShareDialog
              key={`${shareTarget.session}:${shareTarget.messageId ?? 'chat'}`}
              sessionId={shareTarget.session}
              messageId={shareTarget.messageId}
              onClose={() => setShareTarget(null)}
              onShared={shares.record}
            />
          )}
        </div>

        {/* Side panel — sub-agents, plans, files, etc. (always render when tabs exist for animation) */}
        {hasPanels && <SidePanel />}
      </div>
    </div>
  );
}

/** Walk messages backwards, return the joined text of the most recent assistant turn. */
function getLastAssistantText(messages: ChatMessage[]): string | null {
  for (let i = messages.length - 1; i >= 0; i--) {
    const m = messages[i];
    if (m.role !== 'assistant') continue;
    const text = m.blocks
      .filter((b): b is TextBlockData => b.type === 'text')
      .map((b) => b.content)
      .join('\n');
    return text || null;
  }
  return null;
}

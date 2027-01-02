import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useLocation, useNavigate, useParams } from 'react-router-dom';
import { useShallow } from 'zustand/react/shallow';
import { PERSISTENT_EFFORT, TASKS_PANEL_ID, backendCanFork, offersPersistent, useChatStore } from '../stores/chatStore';
import { setSessionTitle } from '../stores/titleStore';
import { useCronBoardStore } from '../stores/cronBoardStore';
import { cronJobOfSession } from '../utils/cronBoard';
import { api } from '../api/client';
import { useKeyboardShortcuts } from './useKeyboardShortcuts';
import { useIsMobile } from './useMediaQuery';
import { useFetchedSession } from './useFetchedSession';
import { FOCUS_COMPOSER_COMBO, type ShortcutDef } from '../utils/keyboard';
import { copyToClipboard } from '../utils/clipboard';
import { forkChat } from '../utils/forkChat';
import { findSessionById } from '../utils/findSession';
import type { LangfuseLinkStatus } from '../utils/langfuseLinks';
import { useChatShares } from '../components/Chat/share/useChatShares';
import type { ChatMessage, TextBlockData } from '../types/chat';

const STATUS_LABELS: Record<string, string> = {
  thinking: 'Thinking...',
  writing: 'Writing...',
};

/**
 * The behavior of a page that shows the chat of the address
 * `/chat/:sessionId?`: which chat is open and how the address follows it, the
 * actions on the chat, its shortcuts and the title of the browser tab. A page
 * calls it once and draws what it returns.
 */
export function useChatPage() {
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

  // The chat that the address of the page names, and none once the page is closed.
  const addressedSession = useRef<string | undefined>(undefined);
  useEffect(() => {
    addressedSession.current = sessionId;
    return () => { addressedSession.current = undefined; };
  }, [sessionId]);
  // Delete the open chat with the shortcut. An address that still names it
  // then follows to the chat that is open instead. The person can have gone
  // to another chat or page while the delete ran: that address stays.
  const deleteOpenChat = useCallback(async (id: string) => {
    if (!(await deleteSession(id)) || addressedSession.current !== id) return;
    const next = useChatStore.getState().activeSession;
    navigate(next && next !== id ? `/chat/${next}` : '/chat', { replace: true });
  }, [deleteSession, navigate]);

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
          void deleteOpenChat(id);
        }
      },
    },
  ], [handleFork, canForkSession, deleteOpenChat]);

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
    let left = false;
    loadSessions().then(() => {
      // The person is at another address by now, and that one opens its own chat.
      if (left) return;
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
    return () => { left = true; };
  }, [sessionId]); // eslint-disable-line react-hooks/exhaustive-deps

  const statusLabel = agentStatus.state === 'tool'
    // The model of a Codex chat waits inside its turn (its sleep tool).
    ? (agentStatus.toolName === 'Sleep' ? 'Resting...' : `Using ${agentStatus.toolName}...`)
    : STATUS_LABELS[agentStatus.state] || null;

  // What the header names: the chat, its agent backend and its model.
  const chatTitle = sessionMissing
    ? 'Session not found'
    : virtualSession?.id === activeSession
      ? 'New chat'
      : (activeSessionRow?.title || activeSession);
  const backend = virtualSession?.id === activeSession
    ? (newChatBackend ?? backendDefault ?? 'claude')
    : (activeSessionRow?.backend ?? 'claude');
  const model = activeSessionRow?.model;
  // The chat's own effort, when it has one (Default adds nothing). Persistent
  // mode on a model without it runs at the default effort, so it adds nothing
  // either.
  const picked = activeSessionRow?.effort;
  const effort = picked === PERSISTENT_EFFORT && !offersPersistent(
    backendOptions, activeSessionRow?.backend, model, activeSessionRow?.source,
  ) ? null : picked;
  // The provider can answer with another model than the chat's own (a fallback
  // under load): `serving`, until the chat's "Model changed" marker.
  const serving = servingModel || null;
  const shownModel = serving ?? model;

  const fileCount = modifiedFiles.length || modifiedFilesCount;
  const taskCount = sessionTasks?.length ?? 0;
  // SidePanel renders nothing without a tab, so it only covers the column when
  // there is one.
  const panelCoversColumn = isMobile && panelVisible && hasPanels;

  return {
    // The chat of the page and the session lists.
    sessions, archivedSessions, systemSessions, activeSession, virtualSession, activeSessionRow, fetchedSessionRow,
    sessionMissing, suggestedMessage, messages, isStreaming, loading, historyExpired,
    sendMessage, stopSession, handleCreateSession, handleDeleteSession, handleDiscardNewChat,
    // The session list: a column, or a drawer on a phone.
    isMobile, sessionListOpen, toggleSessionList, setMobileSidebarOpen,
    // What the header names.
    chatTitle, backend, model, effort, serving, shownModel, agentStatus, statusLabel, backendStatus, contextUsage,
    langfuse, setSessionLangfuseTrace,
    // Forks.
    canForkSession, handleFork, handleForkMessage, messageForks,
    // Shares.
    shares, shareSession, canShareChat, shareTarget, setShareTarget, handleShareMessage,
    // The chat of a cron run.
    cronJob, cronPromptLabel,
    // The side panel and the lists of the chat.
    hasPanels, panelCoversColumn, filesPanelActive, tasksPanelActive, fileCount, taskCount, openFilesPanel, openTasksPanel,
    currentTodos, currentCCTasks,
  };
}

export type ChatPageState = ReturnType<typeof useChatPage>;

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

import { useEffect, useMemo } from 'react';
import { Routes, Route, Navigate, useMatch, useNavigate, useLocation } from 'react-router-dom';
import type { Location } from 'react-router-dom';
import { useAuthStore } from './stores/authStore';
import { ws } from './api/websocket';
import { clearUnavailable, stopsApp, useHostedStore } from './api/hosted';
import { useChatStore } from './stores/chatStore';
import { useSideQuestionStore } from './stores/sideQuestionStore';
import { useUIStore } from './stores/uiStore';
import { useKeyboardShortcuts } from './hooks/useKeyboardShortcuts';
import { useIsMobile } from './hooks/useMediaQuery';
import type { ShortcutDef } from './utils/keyboard';
import { LoginPage } from './components/Auth/LoginPage';
import { SessionExpiredOverlay } from './components/Auth/SessionExpiredOverlay';
import { HostedProblemScreen } from './components/Auth/HostedProblemScreen';
import { AppShell } from './components/Layout/AppShell';
import { ExperimentalChat } from './components/Layout/ExperimentalChat';
import { ChatPage } from './pages/ChatPage';
import { InboxPage } from './pages/InboxPage';
import { FilesPage } from './pages/FilesPage';
import { TasksPage } from './pages/TasksPage';
import { TaskDetailPage } from './pages/TaskDetailPage';
import { TaskDetailModal } from './components/Tasks/TaskDetailModal';
import { DiagnosticsPage } from './pages/DiagnosticsPage';
import { MemuPage } from './pages/MemuPage';
import { SourcesPage } from './pages/SourcesPage';
import { CronPage } from './pages/CronPage';
import { PlansPage } from './pages/PlansPage';
import { PlanDetailPage } from './pages/PlanDetailPage';
import { SkillsPage } from './pages/SkillsPage';
import { SkillDetailPage } from './pages/SkillDetailPage';
import { LibraryBrowserPage } from './pages/LibraryBrowserPage';
import { McpServersPage } from './pages/McpServersPage';
import { UltracodePage } from './pages/UltracodePage';
import { WorkflowRunsPage } from './pages/WorkflowRunsPage';
import { McpServerDetailPage } from './pages/McpServerDetailPage';
import { NotificationsPage } from './pages/NotificationsPage';
import { AccountsPage } from './pages/AccountsPage';
import { SetupPage } from './pages/SetupPage';
import { SettingsPage } from './pages/SettingsPage';
import { BrowserAlerts } from './components/Notifications/BrowserAlerts';
import { NotificationToast } from './components/Notifications/NotificationToast';
import { ImageViewerHost } from './components/ImageViewer/ImageViewerHost';
import { AppMessageView } from './components/Chat/view/AppMessageView';
import { SetupBanner } from './components/Setup/SetupBanner';
import { SetupLanding } from './components/Setup/SetupLanding';
import { ShortcutsModal } from './components/ShortcutsModal';
import { Tour } from './components/Tour/Tour';
import { TourOffer } from './components/Tour/TourOffer';
import type { ChatPageState } from './hooks/useChatPage';
import { pageCode, usePageCode } from './hooks/usePageCode';
import { useExperimentalStore } from './stores/experimentalStore';
import { useSetupStore } from './stores/setupStore';
import { useMcpAppsStore } from './stores/mcpAppsStore';
import { useDocumentTitle } from './stores/titleStore';

// The experimental pages are in their own chunk, which loads only while the
// switch is on. No other file imports from `experimental/`
// (`experimental/imports.test.ts`).
const experimentalChatPage = pageCode<{ page: ChatPageState }>(
  () => import('./experimental/ExperimentalChatPage').then((m) => ({ default: m.ExperimentalChatPage })),
);

function App() {
  const {
    authenticated, ready, checkAuth, sessionExpired, loginMode,
  } = useAuthStore();
  const handleWSMessage = useChatStore(s => s.handleWSMessage);
  const loadSessions = useChatStore(s => s.loadSessions);
  // Above the early returns — hooks can't run conditionally.
  const location = useLocation();
  // Hosted Nerve signs in through the gateway, so it has no login, setup or
  // accounts pages. A gateway answer can stop the app. A stopped app has no
  // WebSocket and loads nothing.
  const hosted = useHostedStore((s) => s.mode === 'external');
  const problem = useHostedStore((s) => s.problem);
  const reentering = useHostedStore((s) => s.reentering);
  const stopped = stopsApp(problem);
  const experimental = useExperimentalStore((s) => s.enabled);
  const experimentalChatReady = usePageCode(experimentalChatPage, {
    wanted: experimental, open: !!useMatch('/chat/:sessionId?'),
  });
  const live = ready && authenticated && !stopped && !reentering;
  // The browser tab title: the agent's name and the open session's title.
  useDocumentTitle();

  useEffect(() => { checkAuth(); }, []);

  useEffect(() => {
    if (!live) return;
    ws.connect();
    const unsub = ws.onMessage(handleWSMessage);
    loadSessions();
    // The setup checklist drives the nav entry, the finish-setup banner and
    // the landing on an instance that has never been set up; one read per
    // app session, in both auth modes. Silent on an older backend without it.
    void useSetupStore.getState().load();
    // Whether tool calls may show the interactive view of their MCP server
    // (MCP Apps). One read per page; off until it answers, and off on a
    // gateway without the feature.
    void useMcpAppsStore.getState().load();
    return () => { unsub(); ws.disconnect(); };
  }, [live]);

  // Wait for auth status before routing. A stored token does not distinguish a
  // claimed instance from a passwordless one.
  if (!ready) return null;
  if (hosted) {
    if (reentering) return null;
    if (stopsApp(problem)) return <HostedProblemScreen problem={problem} />;
    // Without an actor there is no app to show. A tab on its way to the
    // gateway login shows nothing.
    if (!authenticated) {
      return problem
        ? <HostedProblemScreen problem={problem} onRetry={() => { clearUnavailable(); void checkAuth(); }} />
        : null;
    }
  } else {
    // While setup is required, the claim is the only permitted action.
    if (loginMode === 'setup') return <SetupPage />;
    // Only a *cold* start gets the full-page login. A session that expired
    // under a mounted app keeps the app rendered and takes the password in an
    // overlay, so nothing you had typed is thrown away to ask for it.
    if (!authenticated && !sessionExpired) return <LoginPage />;
  }

  // Background-location routing: when a route is entered with a
  // `background` location in history state, render *that* location's route
  // tree and overlay the real one as a modal. Reaching the same URL
  // directly — a cold load, a refresh, a shared link — carries no such
  // state and renders the ordinary full page. Used by the task board so
  // opening a card doesn't tear the board down.
  const background = (location.state as { background?: Location } | null)?.background;

  // The message components of every page take the app's stores, API
  // addresses and router from this one provider.
  return (
    <AppMessageView>
      {!hosted && sessionExpired && <SessionExpiredOverlay />}
      {hosted && problem === 'unavailable' && (
        <HostedProblemScreen
          problem={problem}
          overlay
          onRetry={() => { clearUnavailable(); void loadSessions(); }}
        />
      )}
      <GlobalShortcuts />
      <Routes location={background ?? location}>
        <Route element={<AppShell />}>
          <Route path="/" element={<Home />} />
          <Route path="/inbox" element={<InboxPage />} />
          <Route
            path="/chat/:sessionId?"
            element={experimental
              ? <ExperimentalChat ready={experimentalChatReady} Page={experimentalChatPage.Page} />
              : <ChatPage />}
          />
          <Route path="/files/*" element={<FilesPage />} />
          <Route path="/tasks" element={<TasksPage />} />
          <Route path="/tasks/:taskId" element={<TaskDetailPage />} />
          <Route path="/plans" element={<PlansPage />} />
          <Route path="/plans/:planId" element={<PlanDetailPage />} />
          <Route path="/skills" element={<SkillsPage />} />
          <Route path="/library" element={<LibraryBrowserPage />} />
          <Route path="/skills/:skillId" element={<SkillDetailPage />} />
          <Route path="/ultracode" element={<UltracodePage />} />
          <Route path="/workflow-runs" element={<WorkflowRunsPage />} />
          <Route path="/mcp" element={<McpServersPage />} />
          <Route path="/mcp/:serverName" element={<McpServerDetailPage />} />
          <Route path="/notifications" element={<NotificationsPage />} />
          <Route path="/sources" element={<SourcesPage />} />
          <Route path="/cron" element={<CronPage />} />
          <Route path="/memory" element={<MemuPage />} />
          {!hosted && <Route path="/accounts" element={<AccountsPage />} />}
          {/* The wizard is for both auth modes: on an instance behind a
              front gateway (external auth mode) any signed-in person sets it
              up through the same checklist. Only the pre-sign-in claim
              (above) is local-only. */}
          <Route path="/setup" element={<SetupPage />} />
          <Route path="/setup/:stepId" element={<SetupPage />} />
          <Route path="/settings/:section?" element={<SettingsPage />} />
          <Route path="/diagnostics" element={<DiagnosticsPage />} />
        </Route>
      </Routes>

      {background && (
        <Routes>
          <Route path="/tasks/:taskId" element={<TaskDetailModal />} />
        </Routes>
      )}

      <NotificationToast />
      <BrowserAlerts />
      <ImageViewerHost />
      <SetupLanding />
      <SetupBanner />
      <TourOffer />
      {/* Not over the screens that ask to sign in again or to wait. */}
      {!sessionExpired && !problem && <Tour />}
      <ShortcutsModal />
    </AppMessageView>
  );
}

/** A phone starts on the Inbox, desktop on the chat page. */
function Home() {
  const isMobile = useIsMobile();
  return <Navigate to={isMobile ? '/inbox' : '/chat'} replace />;
}

/**
 * Global keyboard shortcuts — work on every page. Page-scoped chat shortcuts
 * live in useChatPage so they only activate while the chat view is mounted.
 *
 * Esc behavior is intentionally cascaded:
 *   1. ShortcutsModal swallows Esc first via capture-phase listener.
 *   2. SessionSidebar's own listener clears search when active.
 *   3. This handler stops generation only if streaming and nothing else
 *      is claiming Esc (modal closed, search empty).
 */
function GlobalShortcuts() {
  const navigate = useNavigate();

  const shortcuts = useMemo<ShortcutDef[]>(() => [
    {
      id: 'global-new-chat',
      combo: { mod: true, shift: true, key: 'o' },
      description: 'New chat',
      section: 'global',
      action: () => {
        navigate('/chat');
        void useChatStore.getState().createSession();
      },
    },
    {
      id: 'global-focus-search',
      combo: { mod: true, key: 'k' },
      description: 'Focus session search',
      section: 'global',
      action: () => {
        const focusNow = () => {
          const store = useChatStore.getState();
          // On a phone the list is an off-canvas drawer, on desktop a collapsible
          // column; revealSessionList opens whichever one this viewport uses, so
          // the search field is never focused inside a closed, inert drawer.
          store.revealSessionList();
          // The sidebar search input is unmounted until something asks for it.
          // requestSearchFocus bumps a nonce the sidebar subscribes to.
          store.requestSearchFocus();
        };
        if (!window.location.pathname.startsWith('/chat')) {
          navigate('/chat');
          // Wait one tick for ChatPage + SessionSidebar to mount.
          setTimeout(focusNow, 0);
        } else {
          focusNow();
        }
      },
    },
    {
      id: 'global-shortcuts-modal',
      combo: { mod: true, key: '/' },
      description: 'Show keyboard shortcuts',
      section: 'global',
      allowInInput: true,
      action: () => useUIStore.getState().toggleShortcutsModal(),
    },
    {
      // The composer and the card take Escape themselves while they have the
      // focus. After a click on the text of the card, nothing has it.
      id: 'chat-esc-side-question',
      combo: { key: 'Escape' },
      description: 'Close the side question',
      section: 'chat',
      when: () => window.location.pathname.startsWith('/chat')
        && !useUIStore.getState().shortcutsModalOpen
        && !!useSideQuestionStore.getState().cards[useChatStore.getState().activeSession],
      action: () => useSideQuestionStore.getState().close(useChatStore.getState().activeSession),
    },
    {
      id: 'global-esc-stop',
      combo: { key: 'Escape' },
      description: 'Stop generation',
      section: 'global',
      // Only fire when nothing else is claiming Esc:
      // - modal handles its own Esc in capture phase
      // - sidebar handles Esc only while searching
      when: () => {
        if (useUIStore.getState().shortcutsModalOpen) return false;
        if (!useChatStore.getState().isStreaming) return false;
        return true;
      },
      action: () => useChatStore.getState().stopSession(),
    },
  ], [navigate]);

  useKeyboardShortcuts(shortcuts);
  return null;
}

export default App;

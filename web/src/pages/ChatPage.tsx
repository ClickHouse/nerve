import { PERSISTENT_EFFORT, offersPersistent, useChatStore } from '../stores/chatStore';
import { SessionSidebar } from '../components/Chat/SessionSidebar';
import { ChatComposer, ChatDialogs, ChatMessages, ChatStrips } from '../components/Chat/ChatConversation';
import { ContextBar } from '../components/Chat/ContextBar';
import { SidePanel } from '../components/Chat/SidePanel';
import { MessageChatContext } from '../components/Chat/messageChat';
import { SessionCreator } from '../components/Chat/ActorLabel';
import { Loader2, Files, GitBranch, ListChecks } from '../components/ui/icons';
import { Button, PaneToggle } from '../components/ui';
import { useChatPage } from '../hooks/useChatPage';
import { modelLabel } from '../utils/modelNames';
import { LangfuseControls } from '../components/Chat/LangfuseControls';
import { ShareChatButton, SharedMarker } from '../components/Chat/share/ShareControls';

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
  const page = useChatPage();
  const {
    sessions, activeSession, virtualSession, activeSessionRow, sessionMissing, isStreaming,
    handleCreateSession, handleDeleteSession, handleDiscardNewChat,
    isMobile, sessionListOpen, toggleSessionList, setMobileSidebarOpen,
    agentStatus, statusLabel, backendOptions, backendDefault, newChatBackend, servingModel, backendStatus, contextUsage,
    langfuse, setSessionLangfuseTrace,
    canForkSession, handleFork,
    shares, shareSession, canShareChat, setShareTarget,
    hasPanels, panelCoversColumn, filesPanelActive, tasksPanelActive, fileCount, taskCount, openFilesPanel, openTasksPanel,
  } = page;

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
            </div>
          </div>

          <ChatStrips page={page} />
          <ChatMessages page={page} />
          <ChatComposer page={page} />
          <ChatDialogs page={page} />
        </div>

        {/* Side panel — sub-agents, plans, files, etc. (always render when tabs exist for animation) */}
        {hasPanels && <SidePanel />}
      </div>
    </div>
  );
}

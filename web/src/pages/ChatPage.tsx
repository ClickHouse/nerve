import { Link } from 'react-router-dom';
import { PERSISTENT_EFFORT, offersPersistent, useChatStore } from '../stores/chatStore';
import { SessionSidebar } from '../components/Chat/SessionSidebar';
import { MessageList } from '../components/Chat/MessageList';
import { CronRunBar } from '../components/Chat/CronRunBar';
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
import { AlertTriangle, Loader2, Files, GitBranch, ListChecks } from '../components/ui/icons';
import { Button, PaneToggle } from '../components/ui';
import { useChatPage } from '../hooks/useChatPage';
import { findSessionById } from '../utils/findSession';
import { modelLabel } from '../utils/modelNames';
import { LangfuseControls } from '../components/Chat/LangfuseControls';
import { ShareDialog } from '../components/Chat/share/ShareDialog';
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
  const {
    sessions, archivedSessions, systemSessions, activeSession, virtualSession, activeSessionRow, fetchedSessionRow,
    sessionMissing, suggestedMessage, messages, isStreaming, loading, historyExpired,
    sendMessage, stopSession, handleCreateSession, handleDeleteSession, handleDiscardNewChat,
    isMobile, sessionListOpen, toggleSessionList, setMobileSidebarOpen,
    agentStatus, statusLabel, backendOptions, backendDefault, newChatBackend, servingModel, backendStatus, contextUsage,
    langfuse, setSessionLangfuseTrace,
    canForkSession, handleFork, handleForkMessage, messageForks,
    shares, shareSession, canShareChat, shareTarget, setShareTarget, handleShareMessage,
    cronJob, cronPromptLabel,
    hasPanels, panelCoversColumn, filesPanelActive, tasksPanelActive, fileCount, taskCount, openFilesPanel, openTasksPanel,
    currentTodos, currentCCTasks,
  } = useChatPage();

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

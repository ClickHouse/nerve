import { Link } from 'react-router-dom';
import { MessageList } from './MessageList';
import { CronRunBar } from './CronRunBar';
import { ChatInput } from './ChatInput';
import { ApprovalCard } from './ApprovalCard';
import { InteractiveQuestionCard } from './InteractiveQuestionCard';
import { TodoPanel } from './TodoPanel';
import { ChatWidthHandle } from './ChatWidthHandle';
import { AgentDock } from './agents/AgentDock';
import { ForceStopDialog } from './agents/ForceStopDialog';
import { StopAllDialog } from './agents/StopAllDialog';
import { StopEscalationBanner } from './agents/StopEscalationBanner';
import { ReviewLoopCard } from './ReviewLoopCard';
import { AlertTriangle, GitBranch } from '../ui/icons';
import { Button } from '../ui';
import type { ChatPageState } from '../../hooks/useChatPage';
import { findSessionById } from '../../utils/findSession';
import { ShareDialog } from './share/ShareDialog';

/**
 * The column of a chat page below its header, top to bottom: the strips, the
 * messages, the composer with the cards above it, and the dialogs. Each part
 * draws the state that `useChatPage` returns.
 */

/** What the chat is, above its messages: a fork, a review loop, a cron run. */
export function ChatStrips({ page }: { page: ChatPageState }) {
  const {
    sessions, archivedSessions, systemSessions, activeSession, activeSessionRow, sessionMissing, cronJob,
  } = page;
  return (
    <>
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
    </>
  );
}

/** The messages of the chat, or why there are none to show. */
export function ChatMessages({ page }: { page: ChatPageState }) {
  const {
    messages, isStreaming, loading, sessionMissing, fetchedSessionRow, handleCreateSession,
    cronJob, cronPromptLabel, canForkSession, handleForkMessage, messageForks,
    shares, shareSession, handleShareMessage,
  } = page;
  return (
    // Messages region: wraps the scrollable list so the width handle
    // anchors to the reading-column edge. The header and composer keep
    // their own full width.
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
  );
}

/** The composer, with what stands above it: to-dos, questions, notices, agents. */
export function ChatComposer({ page }: { page: ChatPageState }) {
  const {
    activeSession, sessionMissing, historyExpired, isStreaming, suggestedMessage, sendMessage, stopSession,
    currentTodos, currentCCTasks,
  } = page;
  return (
    <>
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
    </>
  );
}

/** Portals: the stop confirmations, and the share dialog. */
export function ChatDialogs({ page }: { page: ChatPageState }) {
  const { shares, shareTarget, setShareTarget } = page;
  return (
    <>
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
    </>
  );
}

import { useContext, useEffect, useLayoutEffect, useRef, useCallback, useState, memo } from 'react';
import { Link } from 'react-router-dom';
import type { ChatMessage, Session } from '../../types/chat';
import type { ChatShare } from '../../types/chatShares';
import { isSystemActor, useActorStore, useVisibleActorIds } from '../../stores/actorStore';
import { useAgentStore } from '../../stores/agentStore';
import { useAuthStore } from '../../stores/authStore';
import { useChatStore } from '../../stores/chatStore';
import { providerConfigured, stepById, useSetupStore } from '../../stores/setupStore';
import { CHAT_EMPTY_NO_PROVIDER, CHAT_EMPTY_PROVIDER_CLOSED } from '../Setup/copy';
import { stepPlace } from '../Setup/navigation';
import { UserMessage } from './UserMessage';
import { AssistantMessage } from './AssistantMessage';
import { StreamingMessage } from './StreamingMessage';
import { SelectionToolbar } from './SelectionToolbar';
import { MessageActions } from './MessageActions';
import { MessageChatContext } from './messageChat';
import { SessionOriginLine } from './SessionOrigin';
import { SharedMarker } from './share/ShareControls';
import { GitBranch } from '../ui/icons';
import { followScrollEnd } from '../../utils/followScrollEnd';
import { recentMessageStart } from '../../utils/recentMessageWindow';

function MessageListImpl({
  messages, isStreaming, onForkMessage, messageForks, onShareMessage, messageShares, unlistedSession,
  cronPrompt,
}: {
  messages: ChatMessage[];
  isStreaming: boolean;
  /** The open session's row when no loaded session list has it, for the
      origin line. */
  unlistedSession?: Session | null;
  /** The chat of a cron run: the label under which the job's prompt (a long
      message that Nerve itself sent) is folded. The bar above the transcript
      names the job, so the origin line is left out. */
  cronPrompt?: string;
  /** Fork the chat from a specific message (undefined = feature unavailable
      for this session, e.g. a virtual chat). */
  onForkMessage?: (messageId: number) => void;
  /** Existing forks of this session keyed by their anchor message id —
      renders a "branched here" pill under those messages. */
  messageForks?: Map<string, { id: string; title: string }[]>;
  /** Share one answer (undefined = a person cannot share here). */
  onShareMessage?: (messageId: number) => void;
  /** The shares of answers keyed by their message id: a "Shared" marker
      under those messages. */
  messageShares?: Map<number, ChatShare>;
}) {
  const endRef = useRef<HTMLDivElement>(null);
  // The chat of the page, for a row that this tab made itself (see below).
  const pageChat = useContext(MessageChatContext);
  const containerRef = useRef<HTMLDivElement>(null);
  const isNearBottom = useRef(true);
  const prevMessageCount = useRef(0);
  // The count only: the blocks change for each streamed token, and
  // StreamingMessage subscribes to them itself.
  const streamingBlockCount = useChatStore(s => s.streamingBlocks.length);
  const activeSession = useChatStore(s => s.activeSession);
  // The server has older messages than the loaded ones.
  const hasMore = useChatStore(s => s.messagesHasMore);
  const loadingEarlier = useChatStore(s => s.loadingEarlier);
  const loadEarlierMessages = useChatStore(s => s.loadEarlierMessages);

  // A turn can contain thousands of blocks. Mount only a bounded tail on
  // first load. "Show earlier messages" first mounts loaded rows, then reads
  // the page of stored messages before them.
  const [revealed, setRevealed] = useState<{ session: string; start: number } | null>(null);
  const initialStart = recentMessageStart(messages);
  const visibleStart = revealed?.session === activeSession
    ? Math.min(revealed.start, initialStart) : initialStart;
  const visibleMessages = messages.slice(visibleStart);
  const firstVisibleId = visibleMessages[0]?.id;
  // The first row on screen before earlier rows mount, its place, and the id
  // of the first visible message at that time.
  const prependAnchor = useRef<{ node: HTMLElement; top: number; firstId: number | undefined } | null>(null);

  // Pin the initial window for this session. Recomputing the tail on every
  // append used to unmount the oldest visible message while someone read it.
  // Once pinned, only "Show earlier messages" may move the start backward.
  useLayoutEffect(() => {
    if (messages.length === 0) {
      setRevealed(current => current?.session === activeSession ? null : current);
    } else {
      setRevealed(current => current?.session === activeSession
        ? current
        : { session: activeSession, start: initialStart });
    }
  }, [activeSession, messages.length, initialStart]);

  // A message-anchored fork resolves to a backend-native turn; sessions
  // predating turn recording can only be forked whole (header action).
  const hasForkAnchors = messages.some(m => m.native_turn_id != null);

  // A message waiting in the turn queue, or steered into the turn and not
  // read yet (an echo from another tab), shows as a row above the composer,
  // not as a bubble, until it starts or the model reads it. The server lists
  // such a message a moment after the tab gets it: it shows no bubble in
  // between either (`awaitsPlace`).
  const queue = useAgentStore(s => s.queue);
  const steering = useAgentStore(s => s.steering);
  const queuedMsgIds = new Set([...queue.map(q => q.client_msg_id), ...steering.map(e => e.client_msg_id)]);

  const viewerActorId = useAuthStore((s) => s.viewer?.id ?? null);
  const namedSenders = useVisibleActorIds(
    messages.map(m => m.actor_id), viewerActorId,
  );
  const actors = useActorStore(s => s.actors);
  // In the chat of a cron run, the job's prompt is what Nerve itself sent:
  // a message of a person in that chat is theirs and never folds. A sender
  // that is not known yet is taken for Nerve unless it is the viewer.
  const isJobPrompt = (msg: ChatMessage): boolean => {
    if (!cronPrompt) return false;
    if (!msg.actor_id) return true;
    const actor = actors[msg.actor_id];
    return actor ? isSystemActor(actor) : msg.actor_id !== viewerActorId;
  };
  // `false` only when the server says no provider is configured; unknown
  // (`null`) keeps the ordinary empty state, so a failed read never nags.
  const needsProvider = useSetupStore(providerConfigured) === false;
  // A Model step that a lockdown closed is not on the setup page, so the
  // empty state gives the server's reason and no link to the step.
  const providerStep = useSetupStore((s) => stepById(s, 'provider'));
  const providerClosed = !!providerStep && stepPlace(providerStep) !== 'own';

  const handleScroll = useCallback(() => {
    const el = containerRef.current;
    if (!el) return;
    isNearBottom.current = el.scrollHeight - el.scrollTop - el.clientHeight < 100;
  }, []);

  // The composer takes height from the list when it grows (a card above it, a
  // long text). While the end of the chat is in view, keep it in view.
  useEffect(() => {
    const el = containerRef.current;
    if (!el || typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(() => {
      if (isNearBottom.current) el.scrollTop = el.scrollHeight;
    });
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  // Stops the follow of the end that starts after the first load, while it runs.
  const stopFollow = useRef<(() => void) | null>(null);
  useEffect(() => () => stopFollow.current?.(), []);

  const showEarlier = useCallback(() => {
    const nextStart = recentMessageStart(messages, visibleStart);
    const fetchEarlier = nextStart === visibleStart;
    if (fetchEarlier && (!hasMore || loadingEarlier)) return;
    stopFollow.current?.();
    const firstRow = containerRef.current?.querySelector<HTMLElement>('.chat-row');
    if (firstRow) {
      prependAnchor.current = { node: firstRow, top: firstRow.getBoundingClientRect().top, firstId: messages[visibleStart]?.id };
    }
    if (!fetchEarlier) {
      setRevealed({ session: activeSession, start: nextStart });
      return;
    }
    // The rows of the page go before the loaded rows, and all of them mount.
    void loadEarlierMessages().then(added => {
      if (!added) prependAnchor.current = null;
    });
  }, [messages, visibleStart, activeSession, hasMore, loadingEarlier, loadEarlierMessages]);

  // Prepending older rows must leave the previously visible message in place,
  // rather than jumping the reader up by the height of the inserted rows.
  // The earlier rows mounted only when the first visible message has another
  // id. A catch-up can give new objects for the same rows before that.
  useLayoutEffect(() => {
    const anchor = prependAnchor.current;
    const el = containerRef.current;
    if (!anchor || !el || firstVisibleId === anchor.firstId) return;
    prependAnchor.current = null;
    // A catch-up can remove the row of the anchor.
    if (!anchor.node.isConnected) return;
    // Measure the same existing row before/after. This also avoids double
    // adjustment when the browser performs native scroll anchoring.
    el.scrollTop += anchor.node.getBoundingClientRect().top - anchor.top;
    handleScroll();
  }, [visibleStart, firstVisibleId, handleScroll]);

  useEffect(() => {
    // While the end is followed after the first load, the follow scrolls.
    if (stopFollow.current || !isNearBottom.current) {
      prevMessageCount.current = messages.length;
      return;
    }
    // Initial load (0 → N messages): jump instantly, no scroll animation
    const wasEmpty = prevMessageCount.current === 0 && messages.length > 0;
    prevMessageCount.current = messages.length;
    endRef.current?.scrollIntoView({ behavior: wasEmpty ? 'instant' : 'smooth' });
    // The rows near the end take their real height only after this jump.
    if (wasEmpty && containerRef.current) {
      stopFollow.current = followScrollEnd(containerRef.current, () => {
        stopFollow.current = null;
      });
    }
  }, [messages.length, streamingBlockCount, isStreaming]);

  return (
    <div
      className="flex-1 overflow-y-auto relative"
      ref={containerRef}
      onScroll={handleScroll}
      // Its images are one set in the image viewer (ImageViewerHost).
      data-lightbox-group=""
    >
      <SelectionToolbar containerRef={containerRef} />

      {messages.length === 0 && !isStreaming && (
        needsProvider ? (
          <div role="status" className="flex flex-col items-center justify-center h-full gap-2 text-center px-6">
            {providerClosed ? (
              <>
                <p className="text-text-faint text-lg">{CHAT_EMPTY_PROVIDER_CLOSED}</p>
                {providerStep?.blocked_reason && (
                  <p className="text-sm text-text-muted max-w-md">{providerStep?.blocked_reason}</p>
                )}
              </>
            ) : (
              <>
                <p className="text-text-faint text-lg">{CHAT_EMPTY_NO_PROVIDER}</p>
                <Link to="/setup/provider" className="text-sm text-accent hover:underline underline-offset-2">
                  Finish setup
                </Link>
              </>
            )}
          </div>
        ) : (
          <div className="flex items-center justify-center h-full text-text-faint text-lg">
            Start a conversation
          </div>
        )
      )}

      {messages.length > 0 && !cronPrompt && <SessionOriginLine unlisted={unlistedSession} />}

      {messages.length > 0 && (visibleStart > 0 || hasMore) && (
        <div className="flex justify-center py-3">
          <button
            type="button"
            onClick={showEarlier}
            disabled={visibleStart === 0 && loadingEarlier}
            className="rounded-md border border-border px-3 py-1.5 text-sm text-text-secondary hover:bg-surface-hover disabled:opacity-60"
          >
            {visibleStart > 0
              ? `Show earlier messages (${visibleStart} loaded)`
              : loadingEarlier ? 'Loading earlier messages…' : 'Show earlier messages'}
          </button>
        </div>
      )}

      {visibleMessages.map((msg, i) => {
        if (msg.role === 'user' && msg.client_msg_id
            && (queuedMsgIds.has(msg.client_msg_id) || (isStreaming && msg.awaitsPlace))) return null;
        // "Fork from here" needs a persisted row id (live-streamed messages
        // gain one on the next reload) and at least one native turn mapping
        // in the transcript to anchor the branch to.
        // A review loop milestone and a decision of the skills library are
        // rows that Nerve wrote: no turn of the model to fork from or act on.
        const nerveRow = msg.channel === 'review-loop' || msg.channel === 'library';
        const canFork = !!onForkMessage && msg.id != null && hasForkAnchors && !nerveRow;
        // A share of one answer names a stored assistant message of this chat.
        const ownAnswer = msg.id != null && msg.role === 'assistant' && !nerveRow
          && (!msg.session_id || msg.session_id === activeSession);
        const canShare = !!onShareMessage && ownAnswer;
        const actions = nerveRow ? undefined : (
          <MessageActions
            message={msg}
            onFork={canFork ? () => onForkMessage!(msg.id!) : undefined}
            onShare={canShare ? () => onShareMessage!(msg.id!) : undefined}
          />
        );
        const forks = msg.id != null ? messageForks?.get(String(msg.id)) : undefined;
        const shared = ownAnswer ? messageShares?.get(msg.id!) : undefined;
        return (
          <div key={msg.id ?? i + visibleStart} className="chat-row">
            {/* What is in a message belongs to the chat of that message: the
                one the server handed it out for, whatever the store calls the
                chat on screen at this moment. A row that this tab made itself
                is of the chat on the page. */}
            <MessageChatContext.Provider value={msg.session_id ?? pageChat}>
              {msg.role === 'user'
                ? <UserMessage
                    message={msg}
                    actions={actions}
                    showActor={!!msg.actor_id && namedSenders.has(msg.actor_id)}
                    fold={isJobPrompt(msg) ? cronPrompt : undefined}
                  />
                : <AssistantMessage message={msg} actions={actions} />
              }
            </MessageChatContext.Provider>
            {(shared || (forks && forks.length > 0)) && (
              <div className="px-5 -mt-2 pb-2">
                <div className="max-w-[var(--chat-width)] mx-auto pl-10 flex flex-wrap gap-1.5">
                  {shared && <SharedMarker share={shared} />}
                  {forks?.map(f => (
                    <Link
                      key={f.id}
                      to={`/chat/${f.id}`}
                      title={`Open fork: ${f.title}`}
                      className="inline-flex items-center gap-1 max-w-[280px] px-2 py-0.5 rounded-full
                                 border border-hue-violet/25 bg-hue-violet/10 text-2xs text-hue-violet
                                 no-underline hover:bg-hue-violet/20 transition-colors"
                    >
                      <GitBranch size={10} className="shrink-0" />
                      <span className="truncate">{f.title}</span>
                    </Link>
                  ))}
                </div>
              </div>
            )}
          </div>
        );
      })}

      {isStreaming && <StreamingMessage />}

      <div ref={endRef} />
    </div>
  );
}

// Memoized so unrelated store updates (notably the per-keystroke draft write
// from the composer) don't re-render the whole message list. Every prop is a
// stable store slice, so the list re-renders only when messages, isStreaming,
// or the streaming block count actually change.
export const MessageList = memo(MessageListImpl);

import type { ReactNode } from 'react';
import { Repeat } from '../ui/icons';
import type { ChatMessage } from '../../types/chat';
import { BlockRenderer } from './BlockRenderer';
import { formatMessageTime } from '../../utils/messageTime';
import { useMessageViewEnv } from './view/messageViewEnv';

export function AssistantMessage({ message, actions }: {
  message: ChatMessage;
  /** Hover toolbar (MessageActions) — anchored to the reading column. */
  actions?: ReactNode;
}) {
  const { AssistantAvatar, PullRequests } = useMessageViewEnv();
  // Review-loop milestones are controller-written system entries, not the
  // session's assistant speaking — render them as compact tagged cards.
  if (message.channel === 'review-loop') {
    return (
      <div className="py-1.5 px-5" data-role="review-loop-milestone">
        <div className="max-w-[var(--chat-width)] mx-auto">
          <div className="flex gap-3 rounded-lg border-l-2 border-success-border bg-success/5 pl-3 pr-3 py-2">
            <Repeat size={14} className="text-success/80 shrink-0 mt-1" />
            <div className="min-w-0 flex-1 text-sm [&_p]:my-0.5">
              <BlockRenderer blocks={message.blocks} />
            </div>
          </div>
        </div>
      </div>
    );
  }
  return (
    <div className="py-4 px-5 msg-assistant group/msg" data-role="assistant">
      <div className="max-w-[var(--chat-width)] mx-auto relative">
        {actions}
        <div className="flex gap-3">
          <AssistantAvatar className="mt-0.5" />
          <div className="min-w-0 flex-1">
            <BlockRenderer blocks={message.blocks} rollUpTools />
            {PullRequests && <PullRequests blocks={message.blocks} />}
          </div>
        </div>
        {message.created_at && (
          <div
            className="mt-1 text-right text-2xs text-text-faint tabular-nums"
            title={new Date(message.created_at).toLocaleString()}
          >
            {formatMessageTime(message.created_at)}
          </div>
        )}
      </div>
    </div>
  );
}

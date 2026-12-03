import { useChatStore } from '../../stores/chatStore';
import { BlockRenderer } from './BlockRenderer';
import { AssistantAvatar } from './AssistantAvatar';

export function StreamingMessage() {
  const blocks = useChatStore(s => s.streamingBlocks);
  if (blocks.length === 0) {
    return (
      <div className="py-4 px-5 msg-assistant">
        <div className="max-w-[var(--chat-width)] mx-auto">
          <div className="flex gap-3">
            <AssistantAvatar />
            <div className="pt-1.5">
              <span className="streaming-cursor inline-block w-2 h-4 bg-accent" />
            </div>
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="py-4 px-5 bg-bg-sunken">
      <div className="max-w-[var(--chat-width)] mx-auto">
        <div className="flex gap-3">
          <AssistantAvatar className="mt-0.5" />
          <div className="min-w-0 flex-1">
            <BlockRenderer blocks={blocks} streaming rollUpTools />
          </div>
        </div>
      </div>
    </div>
  );
}

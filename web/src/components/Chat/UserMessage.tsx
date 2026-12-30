import { useState, type ReactNode } from 'react';
import type { ChatMessage, ImageBlockData, FileBlockData } from '../../types/chat';
import { ChevronDown, ChevronRight, Download, FileText } from '../ui/icons';
import { formatMessageTime } from '../../utils/messageTime';
import { useMessageViewEnv } from './view/messageViewEnv';
import { messageParts } from './noteLines';

/** A message longer than this is folded when its chat folds prompts. */
const FOLD_FROM_CHARS = 600;

export function UserMessage({ message, actions, showActor = false, fold }: {
  message: ChatMessage;
  /** Hover toolbar (MessageActions) — anchored to the reading column. */
  actions?: ReactNode;
  /** Name a non-viewer sender above the text. Null legacy rows stay unchanged. */
  showActor?: boolean;
  /**
   * The message is the prompt of a cron job, the same in every run: a long
   * one stands folded under this label until it is opened. A short one (a
   * reminder) and one with an attachment show as usual.
   */
  fold?: string;
}) {
  const env = useMessageViewEnv();
  const { ActorLabel } = env;
  const [unfolded, setUnfolded] = useState(false);
  const text = message.blocks.find(b => b.type === 'text')?.content || '';
  // A note that Nerve wrote into the text shows as a chip. A text without
  // one shows as it always did.
  const parts = messageParts(text);
  const noted = parts.some(part => part.type === 'note');
  const images = message.blocks.filter(b => b.type === 'image') as ImageBlockData[];
  const files = message.blocks.filter(b => b.type === 'file') as FileBlockData[];
  const folds = !!fold && text.length > FOLD_FROM_CHARS && images.length === 0 && files.length === 0;

  const chip = folds && (
    <div className="px-5 pt-3" data-testid="folded-prompt">
      <div className="max-w-[var(--chat-width)] mx-auto">
        <button
          type="button"
          onClick={() => setUnfolded(open => !open)}
          aria-expanded={unfolded}
          className="inline-flex max-w-full items-center gap-1.5 rounded-lg border border-dashed border-border px-2.5 py-1 text-xs text-text-faint hover:text-text-secondary cursor-pointer"
        >
          {unfolded ? <ChevronDown size={12} className="shrink-0" /> : <ChevronRight size={12} className="shrink-0" />}
          <FileText size={12} className="shrink-0" />
          <span className="truncate">{fold} · {text.trim().split(/\s+/).length.toLocaleString()} words</span>
        </button>
      </div>
    </div>
  );
  if (folds && !unfolded) return chip;

  return (
    <>
    {chip}
    <div className="py-4 px-5 msg-user group/msg" data-role="user">
      <div className="max-w-[var(--chat-width)] mx-auto relative">
        {actions}
        <div className="flex gap-3">
          <div className="w-7 h-7 rounded-full bg-surface-raised flex items-center justify-center text-xs font-medium text-text-muted shrink-0 mt-0.5">
            U
          </div>
          <div className="min-w-0 flex-1">
            {showActor && message.actor_id && (
              <div className="pt-0.5">
                <ActorLabel actorId={message.actor_id} />
              </div>
            )}
            {text && !noted && <div className="whitespace-pre-wrap text-base leading-relaxed pt-0.5">{text}</div>}
            {noted && (
              <div className="space-y-1.5 pt-0.5">
                {parts.map((part, idx) => part.type === 'text' ? (
                  <div key={idx} className="whitespace-pre-wrap text-base leading-relaxed">{part.text}</div>
                ) : (
                  <div key={idx}>
                    <span
                      data-testid="note-line"
                      title={part.line}
                      className="inline-block max-w-full break-words rounded-lg border border-text-faint/40 bg-text-faint/10 px-2 py-0.5 text-xs text-text-muted"
                    >
                      <span className="font-medium text-text-secondary">{part.kind}</span>
                      {part.facts && ` ${part.facts}`}
                    </span>
                  </div>
                ))}
              </div>
            )}

            {/* Attached images */}
            {images.length > 0 && (
              <div className="flex gap-2 flex-wrap mt-2">
                {images.map((img, idx) => {
                  const image = (
                    <img
                      src={env.imageSrc(img.url)}
                      alt={img.filename}
                      className="max-w-[200px] max-h-[200px] object-cover"
                    />
                  );
                  const link = env.imageLink(img.url, img.filename);
                  return link ? (
                    <a
                      key={idx}
                      {...link}
                      className="block rounded-lg overflow-hidden border border-border hover:border-accent/50 transition-colors"
                    >
                      {image}
                    </a>
                  ) : (
                    <span key={idx} className="block rounded-lg overflow-hidden border border-border">{image}</span>
                  );
                })}
              </div>
            )}

            {/* Attached non-image files */}
            {files.length > 0 && (
              <div className="flex gap-2 flex-wrap mt-2">
                {files.map((file, idx) => {
                  const link = env.fileLink(file);
                  return 'href' in link ? (
                    <a
                      key={idx}
                      href={link.href}
                      download={file.filename}
                      className="flex items-center gap-2 px-3 py-2 rounded-lg border border-border bg-surface hover:bg-surface-hover transition-colors text-sm text-text-secondary"
                    >
                      <FileText size={14} />
                      <span className="truncate max-w-[150px]">{file.filename}</span>
                      <Download size={12} className="text-text-muted" />
                    </a>
                  ) : (
                    <span
                      key={idx}
                      className="flex items-center gap-2 px-3 py-2 rounded-lg border border-border bg-surface text-sm text-text-secondary"
                    >
                      <FileText size={14} />
                      <span className="truncate max-w-[150px]">{file.filename}</span>
                      <span className="text-text-muted text-xs">{link.note}</span>
                    </span>
                  );
                })}
              </div>
            )}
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
    </>
  );
}

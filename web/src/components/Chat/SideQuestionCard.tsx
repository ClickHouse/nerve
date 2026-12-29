import { useEffect, useRef, useState } from 'react';
import { Check, Copy, CornerDownLeft, Loader2, MessageSquare, RotateCcw, X } from '../ui/icons';
import { Button, IconButton, TextField } from '../ui';
import { useChatStore } from '../../stores/chatStore';
import { useSideQuestionStore, type SideExchange } from '../../stores/sideQuestionStore';
import { copyToClipboard } from '../../utils/clipboard';
import { MarkdownContent } from './MarkdownContent';

/**
 * The side question (`/btw`) of a chat, above the message box. The answer
 * comes from the conversation and does not go into it. The card stays until
 * the person closes it, and takes follow-up questions.
 */
export function SideQuestionCard({ sessionId, card, onClose }: {
  sessionId: string;
  card: SideExchange[];
  onClose: () => void;
}) {
  const followUp = useSideQuestionStore(s => s.followUp);
  const retry = useSideQuestionStore(s => s.retry);
  const addQuote = useChatStore(s => s.addQuote);
  const [draft, setDraft] = useState('');
  const threadRef = useRef<HTMLDivElement>(null);
  const lastRef = useRef<HTMLDivElement>(null);

  const last = card[card.length - 1];
  const running = last.answer === null && last.error === null;
  // The newest answer: Copy and Quote take it.
  const answer = [...card].reverse().find(e => e.answer !== null)?.answer ?? null;

  // The newest question at the top of the card, with its answer below it.
  useEffect(() => {
    if (threadRef.current && lastRef.current) threadRef.current.scrollTop = lastRef.current.offsetTop;
  }, [card]);

  const ask = () => {
    const question = draft.trim();
    if (!question || running) return;
    setDraft('');
    followUp(sessionId, question);
  };

  return (
    <section
      aria-label="Side question"
      onKeyDown={e => {
        if (e.key !== 'Escape' || e.nativeEvent.isComposing) return;
        // Escape must not also stop the running turn.
        e.stopPropagation();
        onClose();
      }}
      className="rewrite-card mb-2 overflow-hidden rounded-xl border border-border bg-surface shadow-lg"
    >
      <div className="flex items-center gap-2 pl-4 pr-2 pt-2 text-xs">
        <MessageSquare size={14} aria-hidden="true" className="shrink-0 text-accent" />
        <span className="font-semibold text-text-secondary">Side question</span>
        <span className="text-text-muted">not saved in this chat</span>
        <IconButton label="Close (Esc)" size="xs" onClick={onClose} className="ml-auto">
          <X size={15} />
        </IconButton>
      </div>

      <div ref={threadRef} className="relative max-h-[min(22rem,40dvh)] space-y-3 overflow-y-auto px-4 pt-1 pb-3 text-sm">
        {card.map((exchange, index) => (
          <div key={index} ref={index === card.length - 1 ? lastRef : undefined}>
            <p className="whitespace-pre-wrap break-words font-semibold text-text">{exchange.question}</p>
            {exchange.answer !== null && <div className="mt-1"><MarkdownContent content={exchange.answer} /></div>}
            {exchange.error !== null && (
              <div role="alert" className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-1">
                <span className="min-w-0 break-words text-error">{exchange.error}</span>
                {exchange === last && (
                  <Button variant="ghost" size="xs" onClick={() => retry(sessionId)} className="gap-1.5">
                    <RotateCcw size={12} />
                    <span>Retry</span>
                  </Button>
                )}
              </div>
            )}
          </div>
        ))}
        {running && (
          <p role="status" className="flex items-center gap-2 text-text-muted">
            <Loader2 size={13} aria-hidden="true" className="animate-spin" />
            Answering…
          </p>
        )}
      </div>

      {answer !== null && (
        <div className="flex flex-wrap items-center gap-x-1 border-t border-border-subtle py-1.5 pl-4 pr-2">
          <TextField
            bare
            fullWidth={false}
            aria-label="Follow-up question"
            placeholder="Ask a follow-up…"
            value={draft}
            onChange={e => setDraft(e.target.value)}
            onKeyDown={e => {
              if (e.key === 'Enter' && !e.nativeEvent.isComposing) ask();
            }}
            className="min-w-0 flex-1 basis-48 py-1 text-sm"
          />
          <div className="ml-auto flex items-center">
            <CopyButton text={answer} />
            <Button variant="ghost" size="sm" onClick={() => addQuote(answer, 'note')} className="gap-1.5 rounded-lg">
              <CornerDownLeft size={13} />
              <span>Quote in message</span>
            </Button>
          </div>
        </div>
      )}
    </section>
  );
}

function CopyButton({ text }: { text: string }) {
  const [copied, setCopied] = useState<string | null>(null);
  const done = copied === text;
  useEffect(() => {
    if (copied === null) return;
    const timer = setTimeout(() => setCopied(null), 1500);
    return () => clearTimeout(timer);
  }, [copied]);
  return (
    <Button
      variant="ghost" size="sm" className="gap-1.5 rounded-lg"
      onClick={async () => { if (await copyToClipboard(text)) setCopied(text); }}
    >
      {done ? <Check size={13} className="text-success" /> : <Copy size={13} />}
      <span>{done ? 'Copied' : 'Copy'}</span>
    </Button>
  );
}

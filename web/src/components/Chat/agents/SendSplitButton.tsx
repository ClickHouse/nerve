import { useEffect, useRef, useState } from 'react';
import { formatCombo } from '../../../utils/keyboard';
import { Button } from '../../ui';
import { ArrowUp, ChevronUp, Clock } from '../../ui/icons';

/** The key that queues a message while a turn that takes steering runs. */
export const QUEUE_COMBO = formatCombo({ mod: true, key: 'Enter' });

/**
 * The composer's Send while a turn runs on a runtime that can steer: the
 * button sends the message into the running turn (the agent reads it after
 * its current step), and its caret opens "Queue for after this turn".
 *
 * The caret's popup is a disclosure of ordinary buttons (no ARIA menu roles,
 * the same recipe as StopSplitButton and the composer's "More options").
 */
export function SendSplitButton({ onSend, onQueue, disabled }: {
  onSend: () => void;
  onQueue: () => void;
  disabled: boolean;
}) {
  const [open, setOpen] = useState(false);
  const wrapRef = useRef<HTMLDivElement>(null);
  const caretRef = useRef<HTMLButtonElement>(null);

  // Close on an outside press, and on Escape, which must not also reach the
  // global Escape that stops the turn.
  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      if (wrapRef.current && !wrapRef.current.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      e.preventDefault();
      e.stopPropagation();
      setOpen(false);
      caretRef.current?.focus();
    };
    document.addEventListener('mousedown', onDown);
    document.addEventListener('keydown', onKey, true);
    return () => {
      document.removeEventListener('mousedown', onDown);
      document.removeEventListener('keydown', onKey, true);
    };
  }, [open]);

  const queue = () => {
    setOpen(false);
    onQueue();
  };

  // Native buttons for the two halves of one control: IconButton has no
  // split shape. The colours are those of IconButton's `primary`.
  const half = 'h-8 text-on-accent bg-accent hover:bg-accent-hover inline-flex items-center justify-center cursor-pointer transition-colors disabled:opacity-30 disabled:cursor-default';
  return (
    <div ref={wrapRef} className="relative flex shrink-0">
      <button
        type="button"
        onClick={onSend}
        disabled={disabled}
        aria-label="Send into this turn"
        title="Send into this turn: the agent reads it after its current step"
        className={`${half} w-8 rounded-l-lg`}
      >
        <ArrowUp size={16} aria-hidden="true" />
      </button>
      <button
        ref={caretRef}
        type="button"
        aria-expanded={open}
        aria-label="Send options"
        title="Send options"
        disabled={disabled}
        onClick={() => setOpen(v => !v)}
        className={`${half} w-5 rounded-r-lg border-l border-on-accent/20`}
      >
        <ChevronUp size={14} aria-hidden="true" className={`transition-transform ${open ? 'rotate-180' : ''}`} />
      </button>
      {open && (
        <div className="absolute right-0 bottom-full mb-1 z-50 w-[240px] bg-surface-raised border border-border-subtle rounded-lg shadow-xl py-1">
          <Button
            variant="subtle"
            size="sm"
            fullWidth
            onClick={queue}
            disabled={disabled}
            className="justify-start items-start gap-2.5 px-3 py-1.5 rounded-none text-left"
          >
            <Clock size={14} className="mt-0.5 shrink-0" aria-hidden="true" />
            <span className="flex flex-col">
              <span>Queue for after this turn</span>
              <span className="text-2xs text-text-faint">{QUEUE_COMBO}</span>
            </span>
          </Button>
        </div>
      )}
    </div>
  );
}

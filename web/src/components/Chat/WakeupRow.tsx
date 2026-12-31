import { useState } from 'react';
import type { SessionWakeup } from '../../api/client';
import { isMobileViewport } from '../../hooks/useMediaQuery';
import { useChatStore } from '../../stores/chatStore';
import { parseTimestamp } from '../../utils/dateGroups';
import { formatMessageTime } from '../../utils/messageTime';
import { Button } from '../ui';
import { ChevronDown, ChevronRight, Clock } from '../ui/icons';
import { focusComposer } from './agents/agentActions';

/** "at 21:55", or "on Jan 2, 9:55 PM" when that is not today. */
function when(fireAt: string): string {
  const at = parseTimestamp(fireAt);
  if (at.toDateString() !== new Date().toDateString()) return `on ${formatMessageTime(fireAt)}`;
  return `at ${at.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
}

/**
 * The turn that the open session has scheduled, one row above the composer:
 * a wake-up of the agent, whose prompt a click on the row shows, or a message
 * that a person deferred with "Run later" (its text is in the chat). It goes
 * when the turn starts, and Cancel removes it.
 */
export function WakeupRow() {
  const wakeup = useChatStore(s => s.sessionWakeup);
  return wakeup && <Row key={wakeup.id} wakeup={wakeup} />;
}

function Row({ wakeup }: { wakeup: SessionWakeup }) {
  const cancelWakeup = useChatStore(s => s.cancelWakeup);
  const [open, setOpen] = useState(false);
  const [failed, setFailed] = useState(false);

  const cancel = async () => {
    setFailed(false);
    const done = await cancelWakeup();
    setFailed(!done);
    // The button goes with the row. On a phone the focus would open the keyboard.
    if (done && !isMobileViewport()) focusComposer();
  };

  const text = (
    <>
      <Clock size={12} className="shrink-0 text-text-faint" aria-hidden="true" />
      <span className="shrink-0 text-text-secondary">
        {wakeup.kind === 'run_later' ? 'Message runs' : 'Wake-up'} {when(wakeup.fire_at)}
      </span>
      {wakeup.reason && !failed && (
        <span className="min-w-0 truncate text-text-faint" title={wakeup.reason}>{wakeup.reason}</span>
      )}
    </>
  );
  const line = 'flex min-w-0 flex-1 items-center gap-2 self-stretch pl-3 text-left';

  return (
    <section
      aria-label="Scheduled turn"
      className="mb-2 overflow-hidden rounded-xl border border-border bg-surface text-xs"
    >
      <div className="flex min-h-9 items-center gap-2 pr-1.5 md:min-h-8">
        {wakeup.prompt ? (
          <button
            type="button"
            aria-expanded={open}
            onClick={() => setOpen(!open)}
            className={`${line} cursor-pointer rounded-l-xl hover:bg-surface-raised`}
          >
            {text}
            {open
              ? <ChevronDown size={12} className="shrink-0 text-text-faint" aria-hidden="true" />
              : <ChevronRight size={12} className="shrink-0 text-text-faint" aria-hidden="true" />}
          </button>
        ) : <div className={line}>{text}</div>}
        {failed && <span role="alert" className="shrink-0 text-error">Could not cancel</span>}
        <Button variant="ghost" size="xs" className="self-stretch" onClick={() => void cancel()}>Cancel</Button>
      </div>
      {open && (
        <div className="max-h-40 space-y-2 overflow-y-auto break-words border-t border-border-subtle px-3 py-2 text-text-muted">
          {/* The line above cuts the reason on a phone, which has no tooltip. */}
          {wakeup.reason && <p className="text-text-faint md:hidden">{wakeup.reason}</p>}
          <p className="whitespace-pre-wrap">{wakeup.prompt}</p>
        </div>
      )}
    </section>
  );
}

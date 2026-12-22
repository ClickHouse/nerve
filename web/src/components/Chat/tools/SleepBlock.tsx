import { Loader2, Moon } from '../../ui/icons';
import type { ToolCallBlockData } from '../../../types/chat';
import { extractResultText } from '../../../utils/extractResultText';

/** A time as a short clock time ("14:30"), or '' when it does not parse. */
function clockTime(value: unknown): string {
  if (typeof value !== 'string') return '';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '';
  return date.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
}

/**
 * A rest inside an open turn. The model of a Codex chat waits with its sleep
 * tool instead of ending the turn (in Persistent mode above all): nothing
 * arrives until the time is up or a new message comes. The card says when the
 * rest ends while it runs, and how long it was afterwards.
 */
export function SleepBlock({ block }: { block: ToolCallBlockData }) {
  const running = block.status === 'running' && block.result === undefined;
  const until = clockTime(block.input?.until);
  const outcome = block.result !== undefined ? extractResultText(block.result) : '';
  return (
    <div className="my-1.5 flex items-center gap-2 rounded-lg border border-border bg-surface px-3 py-2">
      {running
        ? <Loader2 size={14} className="shrink-0 animate-spin text-accent" />
        : <Moon size={14} className="shrink-0 text-hue-cyan" />}
      <span className="shrink-0 whitespace-nowrap text-sm font-medium leading-tight text-text-secondary">
        {running ? (until ? `Resting until ${until}` : 'Resting') : (outcome || 'Rested')}
      </span>
      {running && (
        <span className="truncate text-xs text-text-faint">— a new message ends the rest</span>
      )}
    </div>
  );
}

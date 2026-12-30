import { useState } from 'react';
import { ChevronRight, ChevronDown, Clock, Loader2 } from '../../ui/icons';
import type { ToolCallBlockData } from '../../../types/chat';
import { extractResultText } from '../../../utils/extractResultText';

/** "5m 30s" / "45s" / "1h 5m" — short relative-duration formatter. */
function formatDelay(seconds: number): string {
  const s = Math.max(0, Math.round(seconds));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const rem = s % 60;
  if (m < 60) return rem === 0 ? `${m}m` : `${m}m ${rem}s`;
  const h = Math.floor(m / 60);
  const mm = m % 60;
  return mm === 0 ? `${h}h` : `${h}h ${mm}m`;
}

/** Format a future epoch-ms timestamp as a short clock time. */
function formatScheduledFor(epochMs: number): string {
  try {
    const d = new Date(epochMs);
    if (Number.isNaN(d.getTime())) return '';
    return d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
  } catch {
    return '';
  }
}

/**
 * Render a wakeup that the session scheduled for itself: Nerve's
 * `schedule_wakeup` tool, and the Claude CLI's `ScheduleWakeup` of older
 * conversations. Nerve runs the session again at that time, with the prompt.
 */
export function ScheduleWakeupBlock({ block }: { block: ToolCallBlockData }) {
  const [expanded, setExpanded] = useState(false);
  const isRunning = block.status === 'running';

  const input = block.input || {};
  const delaySeconds = typeof input.delaySeconds === 'number' ? input.delaySeconds : 0;
  const reason = typeof input.reason === 'string' ? input.reason : '';
  const prompt = typeof input.prompt === 'string' ? input.prompt : '';

  // Parse the result to surface the wall-clock time of the wakeup and the
  // actual (clamped) delay. Nerve's tool returns
  // "Wakeup #N scheduled in Ns (~<ISO time> UTC). ..." (without "in Ns" in
  // older conversations); the CLI returned plain text of the form
  // "Next wakeup scheduled for HH:MM:SS (in Ns). ...", and some older /
  // experimental builds a JSON object with `scheduledFor`,
  // `clampedDelaySeconds`, `wasClamped` — accept each shape. A result of no
  // such shape scheduled nothing (a refusal).
  let scheduledTimeLabel = '';
  let clampedDelaySeconds = 0;
  let wasClamped = false;
  let scheduled = false;
  if (block.result !== undefined && !block.isError) {
    const text = extractResultText(block.result);
    let parsedJson = false;
    try {
      const parsed = JSON.parse(text);
      if (parsed && typeof parsed === 'object') {
        if (typeof parsed.scheduledFor === 'number') {
          scheduledTimeLabel = formatScheduledFor(parsed.scheduledFor);
        }
        if (typeof parsed.clampedDelaySeconds === 'number') clampedDelaySeconds = parsed.clampedDelaySeconds;
        if (typeof parsed.wasClamped === 'boolean') wasClamped = parsed.wasClamped;
        parsedJson = true;
        scheduled = true;
      }
    } catch { /* fall through to text parser */ }
    if (!parsedJson) {
      // "Next wakeup scheduled for HH:MM[:SS] (in Ns)."
      const m = /Next wakeup scheduled for (\d{1,2}:\d{2}(?::\d{2})?)\b[^(]*\(in\s+(\d+)s\)/i.exec(text);
      if (m) {
        scheduledTimeLabel = m[1].split(':').slice(0, 2).join(':');
        clampedDelaySeconds = parseInt(m[2], 10);
        wasClamped = clampedDelaySeconds !== delaySeconds && delaySeconds > 0;
        scheduled = true;
      }
      // "Wakeup #N scheduled in 3600s (~2030-01-02T03:04:05+00:00 UTC)."
      const nerve = /scheduled(?: in (\d+)s)? \(~(\S+) UTC\)/.exec(text);
      if (nerve) {
        scheduledTimeLabel = formatScheduledFor(Date.parse(nerve[2]));
        if (nerve[1]) {
          clampedDelaySeconds = parseInt(nerve[1], 10);
          // The tool rounds the delay it is asked for: under a second is no clamp.
          wasClamped = delaySeconds > 0 && Math.abs(clampedDelaySeconds - delaySeconds) >= 1;
        }
        scheduled = true;
      }
    }
  }
  // The call ended and no wakeup is pending: an error, or a refusal in words.
  const notScheduled = block.result !== undefined && !scheduled;

  const effectiveDelay = clampedDelaySeconds || delaySeconds;
  const delayLabel = effectiveDelay ? formatDelay(effectiveDelay) : '';
  const timeLabel = scheduledTimeLabel;

  return (
    <div className="my-1.5 border border-border rounded-lg bg-surface overflow-hidden">
      <button
        onClick={() => setExpanded(!expanded)}
        className="flex items-center gap-2 w-full px-3 py-2 text-left cursor-pointer hover:bg-surface-raised transition-colors"
      >
        {isRunning
          ? <Loader2 size={14} className="text-accent animate-spin shrink-0" />
          : <Clock size={14} className={`shrink-0 ${notScheduled ? 'text-error' : 'text-hue-cyan'}`} />
        }
        <span className="text-sm leading-tight font-medium text-text-secondary shrink-0 whitespace-nowrap">
          Schedule wakeup
        </span>
        {notScheduled && (
          <span className="text-xs text-error shrink-0">not scheduled</span>
        )}
        {!notScheduled && delayLabel && (
          <span className="text-xs text-text-muted shrink-0">
            in {delayLabel}
            {timeLabel ? ` · ${timeLabel}` : ''}
            {wasClamped ? ' (clamped)' : ''}
          </span>
        )}
        {reason && (
          <span className="text-xs text-text-faint truncate">— {reason}</span>
        )}
        <div className="ml-auto shrink-0">
          {expanded ? <ChevronDown size={14} className="text-text-faint" /> : <ChevronRight size={14} className="text-text-faint" />}
        </div>
      </button>

      {expanded && (
        <div className="border-t border-border">
          {scheduled && (
            <div className="px-3 py-2 text-xs text-text-faint italic">
              Nerve runs this session again at that time, with the prompt
              below. A new wakeup replaces one that is still pending.
            </div>
          )}

          {prompt && (
            <div className="px-3 py-2 border-t border-border-subtle">
              <div className="text-2xs uppercase tracking-wider text-text-faint mb-1">Prompt</div>
              <pre className="text-xs text-text-muted whitespace-pre-wrap overflow-x-auto max-h-40 overflow-y-auto bg-bg rounded p-2 border border-border-subtle">
                {prompt}
              </pre>
            </div>
          )}

          {notScheduled && block.result !== undefined && (
            <div className="px-3 py-2 border-t border-border-subtle">
              <pre className="text-xs text-error whitespace-pre-wrap">
                {extractResultText(block.result)}
              </pre>
            </div>
          )}

          {isRunning && block.result === undefined && (
            <div className="px-3 py-3 text-xs text-text-dim flex items-center gap-2 border-t border-border-subtle">
              <Loader2 size={12} className="animate-spin" /> Scheduling...
            </div>
          )}
        </div>
      )}
    </div>
  );
}

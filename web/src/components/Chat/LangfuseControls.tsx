import { useState } from 'react';
import { Switch } from '../ui';
import { ExternalLink } from '../ui/icons';
import { langfuseSessionUrl, type LangfuseLinkStatus } from '../../utils/langfuseLinks';

const LINK_CLASS =
  'flex items-center gap-1 px-2 py-1 rounded text-xs text-text-faint hover:text-text-secondary hover:bg-surface-raised transition-colors cursor-pointer';

const ON_TITLE =
  'Langfuse tracing is on for this session. Turn it off to stop sending at once: spans that end from now on are dropped.';
const OFF_TITLE =
  'Langfuse tracing is off for this session: nothing of it is sent. Turn it on to trace it from its next turn.';

/**
 * The chat header's Langfuse controls.
 *
 * With `langfuse.sessions: all` every session is traced: only the link to the
 * session's traces shows. With `opt_in` a switch turns tracing of this session
 * on and off, and the link shows while it is on. The switch shows a change at
 * once and goes back when the server refuses it. Nothing shows while Langfuse
 * is off, and for a session without a switch (a Codex chat).
 */
export function LangfuseControls({ status, sessionId, traced, onToggle }: {
  status: LangfuseLinkStatus | null;
  sessionId: string;
  /** The session's switch, from its row. `undefined`: the session has none. */
  traced: boolean | undefined;
  /** Store the switch; resolves to whether the server stored it. */
  onToggle: (sessionId: string, enabled: boolean) => Promise<boolean>;
}) {
  // The state shown while a change is in flight, or after one that only this
  // view has seen, for the row it was made on. The component stays mounted when
  // the chat changes: another chat, or a new row value (another tab, a reload),
  // does not match, so a late answer for an earlier chat moves nothing. Once the
  // row moves on, the row is right again and the change is dropped: a row that
  // later goes back to the old value (another tab turned it back) shows that.
  const rowKey = `${sessionId}:${traced}`;
  const [shown, setShown] = useState<{ rowKey: string; on: boolean } | null>(null);
  if (shown && shown.rowKey !== rowKey) setShown(null);

  if (!status?.enabled) return null;
  const url = langfuseSessionUrl(status, sessionId);
  if (status.mode !== 'opt_in') {
    return url ? (
      <a
        href={url}
        target="_blank"
        rel="noopener noreferrer"
        className={`hidden md:flex ${LINK_CLASS}`}
        title="View this session's trace in Langfuse"
      >
        <ExternalLink size={12} />
        <span>Langfuse</span>
      </a>
    ) : null;
  }
  if (traced === undefined) return null;

  const on = shown?.rowKey === rowKey ? shown.on : traced;
  const toggle = (next: boolean) => {
    const requested = rowKey;
    setShown({ rowKey: requested, on: next });
    void onToggle(sessionId, next).then((stored) => {
      if (!stored) setShown({ rowKey: requested, on: !next });
    });
  };
  return (
    <div className="hidden md:flex items-center gap-1">
      <Switch
        checked={on}
        onChange={toggle}
        label={<span className="text-xs">Langfuse</span>}
        title={on ? ON_TITLE : OFF_TITLE}
      />
      {on && url && (
        <a
          href={url}
          target="_blank"
          rel="noopener noreferrer"
          className={LINK_CLASS}
          title="View this session's traces in Langfuse"
          aria-label="View this session's traces in Langfuse"
        >
          <ExternalLink size={12} />
        </a>
      )}
    </div>
  );
}

import { useState } from 'react';
import { langfuseSessionUrl, type LangfuseLinkStatus } from '../utils/langfuseLinks';

const ON_TITLE =
  'Langfuse tracing is on for this session. Turn it off to stop sending at once: spans that end from now on are dropped.';
const OFF_TITLE =
  'Langfuse tracing is off for this session: nothing of it is sent. Turn it on to trace it from its next turn.';

/**
 * The Langfuse tracing of one chat: the link to its traces, and its switch.
 *
 * With `langfuse.sessions: all` every session is traced: there is only the
 * link. With `opt_in` a session has a switch, and the link while it is on. The
 * switch shows a change at once and goes back when the server refuses it.
 * There is neither while Langfuse is off, and for a session without a switch
 * (a Codex chat) with `opt_in`.
 */
export function useLangfuseTrace({ status, sessionId, traced, onToggle }: {
  status: LangfuseLinkStatus | null;
  sessionId: string;
  /** The session's switch, from its row. `undefined`: the session has none. */
  traced: boolean | undefined;
  /** Store the switch; resolves to whether the server stored it. */
  onToggle: (sessionId: string, enabled: boolean) => Promise<boolean>;
}): {
  url: string | null;
  /** The switch, when the session has one. `title` says what a change does. */
  control: { on: boolean; title: string; toggle: (next: boolean) => void } | null;
} {
  // The state shown while a change is in flight, or after one that only this
  // view has seen, for the row it was made on. The component stays mounted when
  // the chat changes: another chat, or a new row value (another tab, a reload),
  // does not match, so a late answer for an earlier chat moves nothing. Once the
  // row moves on, the row is right again and the change is dropped: a row that
  // later goes back to the old value (another tab turned it back) shows that.
  const rowKey = `${sessionId}:${traced}`;
  const [shown, setShown] = useState<{ rowKey: string; on: boolean } | null>(null);
  if (shown && shown.rowKey !== rowKey) setShown(null);

  const url = langfuseSessionUrl(status, sessionId);
  if (!status?.enabled || status.mode !== 'opt_in') return { url, control: null };
  if (traced === undefined) return { url: null, control: null };

  const on = shown?.rowKey === rowKey ? shown.on : traced;
  const toggle = (next: boolean) => {
    const requested = rowKey;
    setShown({ rowKey: requested, on: next });
    void onToggle(sessionId, next).then((stored) => {
      if (!stored) setShown({ rowKey: requested, on: !next });
    });
  };
  return { url: on ? url : null, control: { on, title: on ? ON_TITLE : OFF_TITLE, toggle } };
}

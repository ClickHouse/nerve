import { useEffect } from 'react';
import { create } from 'zustand';

/**
 * What the browser tab title shows: the agent's name, and the title of the
 * open chat session.
 *
 * The agent's name comes from the `agent_name` member of `GET /api/auth/me`
 * (`applyViewerAgentName`), which is there only when the hosting platform
 * names the agent (`NERVE_DISPLAY_NAME`). The nav rail shows it too. The chat
 * page sets `sessionTitle` while a session is open. `useDocumentTitle` is the
 * one writer of `document.title`; `BrowserAlerts` adds its prefix to what it
 * writes.
 */
interface TitleState {
  agentName: string | null;
  sessionTitle: string | null;
}

/** The title when there is no agent name and no open session. */
export const DEFAULT_TITLE = 'Nerve';

export const useTitleStore = create<TitleState>(() => ({
  agentName: null,
  sessionTitle: null,
}));

/** Take the `agent_name` member of `GET /api/auth/me` (absent: no name). */
export function applyViewerAgentName(name: unknown): void {
  const trimmed = typeof name === 'string' ? name.trim() : '';
  useTitleStore.setState({ agentName: trimmed || null });
}

/** Set the title of the open chat session, `null` when none is open. */
export function setSessionTitle(title: string | null): void {
  useTitleStore.setState({ sessionTitle: title || null });
}

/**
 * The tab title: `<session> | <agent>` with both, the one that is there with
 * one of them, and {@link DEFAULT_TITLE} with neither.
 */
export function pageTitle(agentName: string | null, sessionTitle: string | null): string {
  if (sessionTitle && agentName) return `${sessionTitle} | ${agentName}`;
  return sessionTitle || agentName || DEFAULT_TITLE;
}

/** Keep `document.title` equal to {@link pageTitle} of the store. */
export function useDocumentTitle(): void {
  const agentName = useTitleStore((s) => s.agentName);
  const sessionTitle = useTitleStore((s) => s.sessionTitle);
  useEffect(() => {
    document.title = pageTitle(agentName, sessionTitle);
  }, [agentName, sessionTitle]);
}

/** Forget the name and the session, for tests. */
export function resetTitle(): void {
  useTitleStore.setState({ agentName: null, sessionTitle: null });
}

import { create } from 'zustand';

/** The address of the icon that the browser tab shows (`index.html`). */
export const AGENT_ICON_SRC = '/favicon.ico';

/**
 * Whether `/favicon.ico` failed to load on this page. One failure is enough:
 * every `AgentIcon` then shows its fallback, and a new one sends no request.
 */
export const useAgentIconStore = create<{ missing: boolean }>(() => ({ missing: false }));

/** Note that the icon failed to load. */
export function markAgentIconMissing(): void {
  useAgentIconStore.setState({ missing: true });
}

/** Forget a failed load, for tests. */
export function resetAgentIcon(): void {
  useAgentIconStore.setState({ missing: false });
}

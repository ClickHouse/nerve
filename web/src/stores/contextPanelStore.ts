import { create } from 'zustand';

/** What another part of the page asks of the header's context popover. */
export interface ContextPanelRequest {
  /** A new number for each request, so that the same one can come twice. */
  nonce: number;
  sessionId: string;
  /** `compact` opens the popover too: it shows the progress and the result. */
  action: 'open' | 'compact';
}

interface ContextPanelState {
  request: ContextPanelRequest | null;
  ask: (sessionId: string, action: ContextPanelRequest['action']) => void;
}

/** The composer's `/context` and `/compact` reach the context popover, which
 *  lives in the chat header, through this store. */
export const useContextPanelStore = create<ContextPanelState>((set) => ({
  request: null,
  ask: (sessionId, action) => set(s => ({
    request: { nonce: (s.request?.nonce ?? 0) + 1, sessionId, action },
  })),
}));

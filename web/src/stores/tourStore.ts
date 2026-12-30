import { create } from 'zustand';
import { api } from '../api/client';
import { bindSender } from './authStore';

/** The tour of the web panel: who gets the offer, and the stop on screen. */
interface TourState {
  /**
   * Whether this person started or skipped the tour on this agent. `null`
   * while unknown, and from a server without the tour: then nothing is offered.
   */
  seen: boolean | null;
  /** The stop on screen, from 0; the end card comes after the last stop.
   *  `null` while no tour runs. */
  step: number | null;
  /** The message after a skip is on screen. */
  skipNotice: boolean;

  load: () => Promise<void>;
  start: () => void;
  goTo: (step: number) => void;
  /** Close the tour, or refuse the offer, and say where to find it again. */
  skip: () => void;
  /** Close the tour without a message. */
  end: () => void;
  dismissSkipNotice: () => void;
  reset: () => void;
}

const INITIAL = { seen: null, step: null, skipNotice: false };

export const useTourStore = create<TourState>((set, get) => {
  /** Without an answer from the server, the offer comes back at the next visit. */
  const markSeen = () => {
    if (get().seen) return;
    set({ seen: true });
    api.markTourSeen().catch(() => {});
  };

  return {
    ...INITIAL,

    load: async () => {
      const { stillCurrent } = bindSender();
      try {
        const { seen } = await api.getTour();
        // A tour that started meanwhile has set `seen` already.
        if (stillCurrent() && get().seen === null) set({ seen });
      } catch {
        // Unknown stays unknown.
      }
    },

    start: () => {
      markSeen();
      set({ step: 0, skipNotice: false });
    },
    goTo: (step) => set({ step }),
    skip: () => {
      markSeen();
      set({ step: null, skipNotice: true });
    },
    end: () => set({ step: null }),
    dismissSkipNotice: () => set({ skipNotice: false }),
    reset: () => set(INITIAL),
  };
});

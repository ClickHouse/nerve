import { create } from 'zustand';

/**
 * Whether this agent uses the experimental pages (`ui.experimental`).
 *
 * The answer of `GET /api/auth/me`, which the web UI reads before it draws a
 * page, has `experimental_ui: true` only while the switch is on
 * (`viewerExperimentalRead`). Settings > Experimental changes the switch.
 * The code of the pages is in `src/experimental/`.
 */
interface ExperimentalState {
  enabled: boolean;
}

export const useExperimentalStore = create<ExperimentalState>(() => ({ enabled: false }));

let reads = 0;

/**
 * Call it before a read of `GET /api/auth/me`. The function that it returns
 * takes the `experimental_ui` member of the answer (absent: the switch is
 * off). An answer that comes after a newer read began is dropped.
 */
export function viewerExperimentalRead(): (experimentalUi: boolean | undefined) => void {
  const read = ++reads;
  return (experimentalUi) => {
    if (read === reads) useExperimentalStore.setState({ enabled: experimentalUi === true });
  };
}

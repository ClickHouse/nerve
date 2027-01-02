import type { ChatPageState } from '../hooks/useChatPage';
import type { Session } from '../types/chat';
import type { BadgeTone } from '../components/ui';

/** What the top bar and its menu say about a chat, as text. */

const BACKEND_NAMES: Record<string, string> = { claude: 'Claude', codex: 'Codex', antigravity: 'Antigravity' };

export const backendName = (id: string): string => BACKEND_NAMES[id] ?? id;

/** The review loop of a chat: its iteration and its state, in the tone of the state. */
export function reviewLoopFacts(loop: NonNullable<Session['review_loop']>): {
  text: string; reason: string | null; live: boolean; tone: BadgeTone;
} {
  const state = loop.status === 'awaiting_user' ? 'needs a decision' : loop.status;
  return {
    text: `${loop.iteration}/${loop.max_iterations}: ${state}`,
    reason: loop.failure_reason?.replace(/_/g, ' ') ?? null,
    live: loop.status === 'pending' || loop.status === 'implementing' || loop.status === 'verifying',
    tone: loop.status === 'awaiting_user' ? 'warning'
      : loop.status === 'failed' || loop.status === 'killed' ? 'danger'
        : 'success',
  };
}

/** The use of the account limit that Codex reports during a turn: "42% used", or null. */
export function codexLimit(status: ChatPageState['backendStatus']): string | null {
  if (status?.subtype !== 'codex_rate_limits') return null;
  const limits = status.data.rateLimits as { primary?: { usedPercent?: number } } | undefined;
  const used = limits?.primary?.usedPercent;
  return typeof used === 'number' ? `${used}% used` : 'updated';
}

import { create } from 'zustand';
import { api, apiErrorSentence } from '../api/client';
import { onViewerStorageChange } from './helpers/viewerStorage';

/** One question of a side card, with its answer. */
export interface SideExchange {
  question: string;
  answer: string | null;
  error: string | null;
}

// The limits of POST /api/sessions/{id}/side-question.
const MAX_QUESTION_CHARS = 8_000;
const MAX_ANSWER_CHARS = 40_000;
const MAX_HISTORY = 10;

interface SideQuestionState {
  /** The open card of each chat, by session. Kept in this tab only. */
  cards: Record<string, SideExchange[]>;
  /** Ask in a new card, which replaces the open one. */
  start: (sessionId: string, question: string) => void;
  /** Ask in the open card: the model gets the earlier answers of it. Does
   *  nothing while a question of the card waits for its answer. */
  followUp: (sessionId: string, question: string) => void;
  /** Ask the last question again. */
  retry: (sessionId: string) => void;
  close: (sessionId: string) => void;
}

/** The request of each card that waits for an answer. */
const running = new Map<string, AbortController>();

export const useSideQuestionStore = create<SideQuestionState>((set, get) => {
  const put = (sessionId: string, card: SideExchange[]) =>
    set(s => ({ cards: { ...s.cards, [sessionId]: card } }));

  const ask = async (sessionId: string, earlier: SideExchange[], question: string) => {
    running.get(sessionId)?.abort();
    const controller = new AbortController();
    running.set(sessionId, controller);
    put(sessionId, [...earlier, { question, answer: null, error: null }]);
    let outcome: Pick<SideExchange, 'answer' | 'error'>;
    try {
      if (question.length > MAX_QUESTION_CHARS) {
        outcome = { answer: null, error: `The question is too long: at most ${MAX_QUESTION_CHARS.toLocaleString('en-US')} characters.` };
      } else {
        const history = earlier.flatMap(e => (e.answer === null ? [] : [{
          question: e.question, answer: e.answer.slice(0, MAX_ANSWER_CHARS),
        }]));
        const { answer } = await api.askSideQuestion(
          sessionId, question, history.slice(-MAX_HISTORY), controller.signal,
        );
        outcome = { answer, error: null };
      }
    } catch (e) {
      outcome = { answer: null, error: apiErrorSentence(e) ?? 'The question could not be answered.' };
    }
    // The card was closed, or has another question now.
    if (running.get(sessionId) !== controller) return;
    running.delete(sessionId);
    put(sessionId, [...earlier, { question, ...outcome }]);
  };

  return {
    cards: {},
    start: (sessionId, question) => void ask(sessionId, [], question),
    followUp: (sessionId, question) => {
      if (!running.has(sessionId)) void ask(sessionId, get().cards[sessionId] ?? [], question);
    },
    retry: (sessionId) => {
      const card = get().cards[sessionId];
      const last = card?.[card.length - 1];
      if (last) void ask(sessionId, card.slice(0, -1), last.question);
    },
    close: (sessionId) => {
      running.get(sessionId)?.abort();
      running.delete(sessionId);
      set(s => {
        const cards = { ...s.cards };
        delete cards[sessionId];
        return { cards };
      });
    },
  };
});

// Another person at this browser must not see the cards.
onViewerStorageChange(() => {
  running.forEach(controller => controller.abort());
  running.clear();
  useSideQuestionStore.setState({ cards: {} });
});

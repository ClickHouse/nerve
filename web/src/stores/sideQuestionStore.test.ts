import { beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('../api/client', async (orig) => ({
  ...(await orig<typeof import('../api/client')>()),
  api: { askSideQuestion: vi.fn() },
}));

const { api } = await import('../api/client');
const { useSideQuestionStore } = await import('./sideQuestionStore');
const { selectViewerStorage } = await import('./helpers/viewerStorage');

const store = () => useSideQuestionStore.getState();
const card = (id = 's1') => store().cards[id];
const settle = () => new Promise(resolve => setTimeout(resolve, 0));
const ask = vi.mocked(api.askSideQuestion);
const signalOf = (call: number) => ask.mock.calls[call][3]!;

beforeEach(() => {
  Object.keys(store().cards).forEach(id => store().close(id));
  ask.mockReset().mockResolvedValue({ answer: 'yes' });
});

describe('sideQuestionStore', () => {
  it('drops the answer to a question that was closed or replaced, and ends its request', async () => {
    const answers: Array<(a: { answer: string }) => void> = [];
    ask.mockImplementation(() => new Promise(resolve => { answers.push(resolve); }));
    store().start('s1', 'one');
    store().start('s1', 'two');
    expect(signalOf(0).aborted).toBe(true);
    answers[0]({ answer: 'late' });
    await settle();
    expect(card()).toEqual([{ question: 'two', answer: null, error: null }]);
    store().close('s1');
    expect(signalOf(1).aborted).toBe(true);
    answers[1]({ answer: 'late' });
    await settle();
    expect(card()).toBeUndefined();
  });

  it('takes no follow-up while a question waits for its answer', () => {
    ask.mockReturnValue(new Promise(() => {}));
    store().start('s1', 'one');
    store().followUp('s1', 'two');
    expect(ask).toHaveBeenCalledTimes(1);
    expect(card()).toHaveLength(1);
  });

  it('keeps the history inside the limits of the server, without failed questions', async () => {
    ask.mockResolvedValue({ answer: 'a'.repeat(50_000) });
    store().start('s1', 'q0');
    await settle();
    for (let i = 1; i <= 11; i++) {
      store().followUp('s1', `q${i}`);
      await settle();
    }
    ask.mockRejectedValueOnce(new Error('Failed to fetch'));
    store().followUp('s1', 'fails');
    await settle();
    expect(card().at(-1)).toEqual({ question: 'fails', answer: null, error: 'The question could not be answered.' });
    store().followUp('s1', 'last');
    const history = ask.mock.calls.at(-1)![2];
    expect(history.map(h => h.question)).toEqual(['q2', 'q3', 'q4', 'q5', 'q6', 'q7', 'q8', 'q9', 'q10', 'q11']);
    expect(history[0].answer).toHaveLength(40_000);
  });

  it('refuses a question that is too long for the server, without a request', async () => {
    store().start('s1', 'x'.repeat(8_001));
    await settle();
    expect(ask).not.toHaveBeenCalled();
    expect(card()[0].error).toContain('at most 8,000 characters');
  });

  it('drops every card when another person uses the browser', async () => {
    store().start('s1', 'one');
    await settle();
    selectViewerStorage('someone-else');
    expect(store().cards).toEqual({});
  });
});

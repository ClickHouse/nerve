// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The quote cards of a chat's draft in storage: kept per session next to the
 * draft text, and gone wherever the text goes.
 */

const {
  clearAllDrafts, loadDrafts, loadQuoteDrafts, persistDraft, persistQuoteDraft, pruneDrafts, removeDraft,
} = await import('./draftStorage');

const card = (id: string, text: string) => ({ id, text, action: 'note' as const, instruction: 'check this' });

const DAY = 24 * 60 * 60 * 1000;

beforeEach(() => localStorage.clear());
afterEach(() => vi.useRealTimers());

describe('the quote cards of a draft', () => {
  it('are stored per session, apart from the draft text', () => {
    persistDraft('s1', 'half a thought');
    persistQuoteDraft('s1', [card('a', 'first line')]);
    persistQuoteDraft('s2', [card('b', 'second line'), card('c', 'third line')]);

    expect(loadQuoteDrafts()).toEqual({
      s1: [card('a', 'first line')],
      s2: [card('b', 'second line'), card('c', 'third line')],
    });
    expect(loadDrafts()).toEqual({ s1: 'half a thought' });
  });

  it('leave no key behind when the last card goes', () => {
    persistQuoteDraft('s1', [card('a', 'first line')]);
    persistQuoteDraft('s1', []);

    expect(loadQuoteDrafts()).toEqual({});
    expect(localStorage.length).toBe(0);
  });

  it('skip what this build cannot draw', () => {
    localStorage.setItem('nerve_quotes_s1', 'not json');
    localStorage.setItem('nerve_quotes_s2', '{"not": "a list"}');
    localStorage.setItem('nerve_quotes_s3', JSON.stringify([
      card('a', 'kept'), { ...card('b', 'another action'), action: 'translate' }, { id: 'c' }, null,
    ]));

    expect(loadQuoteDrafts()).toEqual({ s3: [card('a', 'kept')] });
  });

  it('go with the draft of a session that is removed', () => {
    persistDraft('s1', 'half a thought');
    persistQuoteDraft('s1', [card('a', 'first line')]);
    persistQuoteDraft('s2', [card('b', 'second line')]);

    removeDraft('s1');

    expect(loadDrafts()).toEqual({});
    expect(loadQuoteDrafts()).toEqual({ s2: [card('b', 'second line')] });
  });

  it('are wiped with every draft on logout', () => {
    persistDraft('s1', 'half a thought');
    persistQuoteDraft('s2', [card('b', 'second line')]);

    clearAllDrafts();

    expect(localStorage.length).toBe(0);
  });

  it('of a session that the app no longer knows are reclaimed after the grace period, not before', () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-03-01T00:00:00Z'));
    persistQuoteDraft('known', [card('a', 'stays')]);
    persistQuoteDraft('gone', [card('b', 'no text with it')]);
    const keep = new Set(['known']);

    pruneDrafts(keep);
    vi.setSystemTime(Date.now() + 6 * DAY);
    pruneDrafts(keep);
    expect(Object.keys(loadQuoteDrafts()).sort()).toEqual(['gone', 'known']);

    vi.setSystemTime(Date.now() + 2 * DAY);
    pruneDrafts(keep);
    expect(loadQuoteDrafts()).toEqual({ known: [card('a', 'stays')] });
  });
});

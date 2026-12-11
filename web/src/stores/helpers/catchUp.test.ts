import { describe, expect, it } from 'vitest';
import type { ChatMessage } from '../../types/chat';
import { mergeCatchUp, rowsBeforePage, sameRows } from './catchUp';

const user = (text: string, extra: Partial<ChatMessage> = {}): ChatMessage =>
  ({ role: 'user', blocks: [{ type: 'text', content: text }], ...extra });
const reply = (text: string, extra: Partial<ChatMessage> = {}): ChatMessage =>
  ({ role: 'assistant', blocks: [{ type: 'text', content: text }], ...extra });

describe('mergeCatchUp', () => {
  it('replaces the rows on screen with the stored rows', () => {
    const shown = [user('hi', { id: 1 }), reply('partial answer')];
    const stored = [user('hi', { id: 1 }), reply('full answer', { id: 2 })];

    expect(mergeCatchUp(stored, shown)).toBe(stored);
  });

  it('keeps a sent message that the server has not stored yet', () => {
    const sent = user('run the tests', { client_msg_id: 'c-1' });
    const stored = [user('hi', { id: 1 }), reply('hello', { id: 2 })];

    expect(mergeCatchUp(stored, [user('hi', { id: 1 }), sent])).toEqual([...stored, sent]);
  });

  it('drops a sent message once its stored row is in the read', () => {
    const shown = [user('hi', { id: 1 }), user('run the tests', { client_msg_id: 'c-1' })];
    const stored = [user('hi', { id: 1 }), user('run the tests', { id: 2 })];

    expect(mergeCatchUp(stored, shown)).toBe(stored);
  });

  it('matches a stored row only once, and not a row the screen showed before', () => {
    // The same text twice: the earlier one was on screen with its id, the
    // later one was sent and is not stored yet.
    const sent = user('again', { client_msg_id: 'c-2' });
    const shown = [user('again', { id: 1 }), sent];
    const stored = [user('again', { id: 1 })];

    expect(mergeCatchUp(stored, shown)).toEqual([...stored, sent]);
  });

  it('matches a message with images by its text without the stored note', () => {
    const image = { type: 'image' as const, url: '/f/1', filename: 'a.png', media_type: 'image/png' };
    const shown = [
      user('look at this', { client_msg_id: 'c-1', blocks: [{ type: 'text', content: 'look at this' }, image] }),
      { role: 'user' as const, client_msg_id: 'c-2', blocks: [image] },
    ];
    const stored = [
      user('look at this\n[1 image(s) attached]', { id: 5 }),
      user('[1 image(s) attached]', { id: 6 }),
    ];

    expect(mergeCatchUp(stored, shown)).toBe(stored);
  });

  it('keeps the rows that steered messages made while their turn runs', () => {
    const shown = [
      user('first', { id: 1 }),
      reply('Working on it.', { livePart: true }),
      user('also check the logs', { client_msg_id: 'c-2', livePart: true }),
    ];
    const running = [user('first', { id: 1 })];
    expect(mergeCatchUp(running, shown, true)).toEqual([running[0], shown[1], shown[2]]);

    const ended = [
      user('first', { id: 1 }), reply('Working on it.', { id: 2 }),
      user('also check the logs', { id: 3 }), reply('The logs are clean.', { id: 4 }),
    ];
    expect(mergeCatchUp(ended, shown, false)).toBe(ended);
  });

  it('does not take a stored message for a steered one with the same text', () => {
    // The turn's own message was stored at its start; the steer has its text.
    const sent = user('continue', { client_msg_id: 'c-1' });
    const shown = [sent, reply('One.', { livePart: true }), user('continue', { client_msg_id: 'c-2', livePart: true })];
    const stored = [user('continue', { id: 1 })];
    expect(mergeCatchUp(stored, shown, true)).toEqual([stored[0], shown[1], shown[2]]);
  });

  it('drops the rows that only this tab had', () => {
    const shown = [user('hi', { id: 1 }), reply('Error: Nerve is shutting down')];
    const stored = [user('hi', { id: 1 })];

    expect(mergeCatchUp(stored, shown)).toBe(stored);
  });
});

describe('rowsBeforePage', () => {
  it('gives the loaded stored rows before the first row of the page', () => {
    const shown = [user('a', { id: 1 }), reply('b', { id: 2 }), user('c', { id: 3 }), reply('streamed')];
    const page = [user('c', { id: 3 }), reply('d', { id: 4 })];

    expect(rowsBeforePage(page, shown)).toEqual([user('a', { id: 1 }), reply('b', { id: 2 })]);
  });

  it('is null when no loaded row is the first row of the page', () => {
    const shown = [user('a', { id: 1 }), reply('b', { id: 2 })];

    expect(rowsBeforePage([user('e', { id: 5 })], shown)).toBeNull();
    expect(rowsBeforePage([], shown)).toBeNull();
  });
});

describe('sameRows', () => {
  it('is true only for the same stored ids in the same order', () => {
    const shown = [user('hi', { id: 1 }), reply('hello', { id: 2 })];

    expect(sameRows([user('hi', { id: 1 }), reply('hello', { id: 2 })], shown)).toBe(true);
    expect(sameRows([user('hi', { id: 1 })], shown)).toBe(false);
    expect(sameRows([user('hi', { id: 1 }), reply('hello', { id: 3 })], shown)).toBe(false);
  });

  it('is false when the screen has a row without an id', () => {
    const shown = [user('hi', { id: 1 }), reply('streamed')];

    expect(sameRows([user('hi', { id: 1 }), reply('stored', { id: 2 })], shown)).toBe(false);
  });
});

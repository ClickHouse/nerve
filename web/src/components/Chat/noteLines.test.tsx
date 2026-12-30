import { render as renderAlone, screen } from '@testing-library/react';
import type { ReactElement } from 'react';
import { describe, expect, it } from 'vitest';

import type { ChatMessage } from '../../types/chat';
import { messageParts } from './noteLines';
import { UserMessage } from './UserMessage';
import { AppMessageView } from './view/AppMessageView';

// The message components take the environment of the app from its provider.
const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

const KEY = '0a1b2c3d';
const note = (words: string) => `[nerve:${KEY} ${words}]`;

describe('messageParts', () => {
  it('leaves a text without a note line as one part, unchanged', () => {
    const text = '\n  two lines\nof a person  \n\n';
    expect(messageParts(text)).toEqual([{ type: 'text', text }]);
    expect(messageParts('')).toEqual([]);
  });

  it('gives each note line and the text between them, in order', () => {
    const text = [
      note('question ask-1 answered'), '> Which colour?', 'Blue',
      '', note('cut'), '', '', 'more text', '  indented', '', note('end'),
    ].join('\n');
    expect(messageParts(text)).toEqual([
      { type: 'note', kind: 'question', facts: 'ask-1 answered', line: note('question ask-1 answered') },
      { type: 'text', text: '> Which colour?\nBlue' },
      { type: 'note', kind: 'cut', facts: '', line: note('cut') },
      { type: 'text', text: 'more text\n  indented' },
      { type: 'note', kind: 'end', facts: '', line: note('end') },
    ]);
  });

  it('takes the longest note and every character that a note can hold', () => {
    const words = `written by @Name_1 (a-b), c.d: ${'x'.repeat(129)}`;
    expect(words).toHaveLength(160);
    expect(messageParts(note(words))).toEqual([
      { type: 'note', kind: 'written', facts: words.slice('written '.length), line: note(words) },
    ]);
  });

  it.each([
    ['a defused opening', `[nerve\\:${KEY} time 10:00]`],
    ['a full-width colon', `[nerve\uff1a${KEY} time 10:00]`],
    ['text in front of the note', `see ${note('time 10:00')}`],
    ['text behind the note', `${note('time 10:00')} and more`],
    ['a blank in front of the note', ` ${note('time 10:00')}`],
    ['a carriage return behind the note', `${note('time 10:00')}\r`],
    ['a key in capitals', '[nerve:0A1B2C3D time 10:00]'],
    ['a key of seven characters', '[nerve:0a1b2c3 time 10:00]'],
    ['a key of nine characters', '[nerve:0a1b2c3d4 time 10:00]'],
    ['no words', `[nerve:${KEY} ]`],
    ['words that start with a blank', `[nerve:${KEY}  time 10:00]`],
    ['words that start with a number', note('10:00 time')],
    ['no blank after the key', `[nerve:${KEY}]`],
    ['words over the limit', note('x'.repeat(161))],
    ['a character that a note cannot hold', note('file a/b.txt')],
    ['a bracket inside', note('time [now]')],
    ['another name', `[system:${KEY} time 10:00]`],
  ])('does not take %s for a note', (_what, line) => {
    const text = `before\n${line}\nafter`;
    expect(messageParts(text)).toEqual([{ type: 'text', text }]);
  });
});

function message(text: string): ChatMessage {
  return { role: 'user', blocks: [{ type: 'text', content: text }] };
}

describe('UserMessage with note lines', () => {
  it('shows a message without a note line as it was typed', () => {
    const text = `first line\n\n[nerve\\:${KEY} cron job-1]\nlast line`;
    const { container } = render(<UserMessage message={message(text)} />);
    expect(screen.queryAllByTestId('note-line')).toEqual([]);
    const shown = container.querySelectorAll('.whitespace-pre-wrap');
    expect(shown).toHaveLength(1);
    expect(shown[0].textContent).toBe(text);
  });

  it('draws each note line as a chip that keeps the stored line', () => {
    const text = [note('question ask-1 answered'), '> Which colour?', 'Blue', note('cut')].join('\n');
    const { container } = render(<UserMessage message={message(text)} />);
    const chips = screen.getAllByTestId('note-line');
    expect(chips.map(chip => chip.textContent)).toEqual(['question ask-1 answered', 'cut']);
    expect(chips.map(chip => chip.getAttribute('title'))).toEqual([note('question ask-1 answered'), note('cut')]);
    const shown = container.querySelectorAll('.whitespace-pre-wrap');
    expect([...shown].map(part => part.textContent)).toEqual(['> Which colour?\nBlue']);
    // The key shows only in the title: the chip itself has the words.
    expect(container.querySelector('[data-role="user"]')?.textContent).not.toContain(KEY);
  });
});

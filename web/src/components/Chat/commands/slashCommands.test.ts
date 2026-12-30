import { describe, expect, it } from 'vitest';
import { matchCommands, matchOptions, parseSlash, type SlashCommand, type SlashOption } from './slashCommands';

const command = (name: string): SlashCommand => ({ kind: 'action', name, description: '', run: () => {} });
const option = (label: string, keywords?: string): SlashOption => ({ key: label, label, keywords, group: 'g', pick: () => {} });

describe('parseSlash', () => {
  it.each([
    ['/', { kind: 'name', name: '' }],
    ['/mod', { kind: 'name', name: 'mod' }],
    ['/model ', { kind: 'args', name: 'model', args: '' }],
    ['/model so 5', { kind: 'args', name: 'model', args: 'so 5' }],
    ['/btw one\ntwo', { kind: 'args', name: 'btw', args: 'one\ntwo' }],
    ['/etc/hosts is wrong', { kind: 'args', name: 'etc/hosts', args: 'is wrong' }],
  ])('reads %j', (text, query) => {
    expect(parseSlash(text)).toEqual(query);
  });

  it.each(['', 'model', ' /model', 'see /model'])('takes %j as a message', (text) => {
    expect(parseSlash(text)).toBeNull();
  });
});

describe('matchCommands', () => {
  it('puts the names that start with the text before those that have it inside', () => {
    const names = matchCommands(['code-review', 'context', 'review', 'review-loop'].map(command), 'REV').map(c => c.name);
    expect(names).toEqual(['review', 'review-loop', 'code-review']);
  });
});

describe('matchOptions', () => {
  it('needs every word, in the label or the keywords', () => {
    const options = [option('Sonnet 5.6', 'claude-sonnet-5-6'), option('GPT-6 Sol', 'gpt-6-sol'), option('Haiku 5.5', 'claude-haiku-5-5')];
    expect(matchOptions(options, 'so').map(o => o.label)).toEqual(['Sonnet 5.6', 'GPT-6 Sol']);
    expect(matchOptions(options, 'claude 5.6').map(o => o.label)).toEqual(['Sonnet 5.6']);
    expect(matchOptions(options, '')).toHaveLength(3);
  });
});

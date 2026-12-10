import { afterEach, describe, expect, it } from 'vitest';
import { MAX_RICH_SOURCE_CHARS } from '../components/Chat/rich/kinds';
import {
  CHAT_BLOCK_ID, MAX_CHAT_DATA_BYTES, MAX_SHARE_IMAGES, MAX_SHARE_PICTURES, readChatData, readChatText,
  type ChatView,
} from './chatData';
import sample from './testdata/chat-sample.json';

afterEach(() => {
  document.body.innerHTML = '';
});

const base = { format: 1, title: 'A chat', messages: [] };

function chatOf(value: unknown): ChatView {
  const data = readChatText(JSON.stringify(value));
  if (!('chat' in data)) throw new Error(`no chat: ${data.problem}`);
  return data.chat;
}

function assistant(...blocks: unknown[]) {
  return chatOf({ ...base, messages: [{ role: 'assistant', blocks }] }).messages[0].blocks;
}

describe('the data of the chat page', () => {
  it('reads the sample export', () => {
    const chat = chatOf(sample);
    expect(chat.title).toBe('Cost report for the platform team');
    expect(chat.messages).toHaveLength(4);
    expect(chat.messages[0]).toMatchObject({ role: 'user', actor_id: 'p1' });
    expect(chat.actors.get('p2')).toBe('Bob Example');
    expect(chat.pictures.get('mermaid')?.get('graph TD; A-->B')).toBe('pictures/1.svg');
    expect(chat.leftOut).toEqual({ files: 2, images: 0, widgets: 1 });
  });

  it('reads the data block of the page', () => {
    document.body.innerHTML = `<script type="application/json" id="${CHAT_BLOCK_ID}">${JSON.stringify(base)}</script>`;
    expect(readChatData()).toMatchObject({ chat: { title: 'A chat', scope: 'chat' } });
  });

  it('has no chat without the block, with text that is not JSON, or with another format', () => {
    const none = { problem: 'This page has no shared chat.' };
    expect(readChatData()).toEqual(none);
    for (const text of ['not json', '[]', '{"format": 2, "messages": []}', '{"format": 1}', '{"format": 1, "messages": {}}']) {
      expect(readChatText(text)).toEqual(none);
    }
  });

  it('refuses a block one byte over 20 MiB, also of characters of several bytes, before it parses', () => {
    const tooLarge = { problem: 'The shared chat is larger than 20 MiB. A page shows at most that.' };
    const ascii = JSON.stringify({ ...base, title: 'x'.repeat(MAX_CHAT_DATA_BYTES) });
    expect(readChatText(ascii)).toEqual(tooLarge);
    // 3 bytes each; the JSON around them makes the text one byte too long.
    const frame = JSON.stringify({ ...base, title: '' });
    const euros = '€'.repeat(Math.floor((MAX_CHAT_DATA_BYTES - frame.length) / 3));
    const fits = JSON.stringify({ ...base, title: euros + 'x'.repeat((MAX_CHAT_DATA_BYTES - frame.length) % 3) });
    expect(new TextEncoder().encode(fits).length).toBe(MAX_CHAT_DATA_BYTES);
    expect(readChatText(fits)).toHaveProperty('chat');
    expect(readChatText(`${fits} `)).toEqual(tooLarge);
  });

  it('keeps the fields of each known block and drops every other field', () => {
    expect(assistant(
      { type: 'text', content: 'Hi', extra: 'dropped' },
      {
        type: 'tool_call', toolUseId: 't1', tool: 'Bash', input: { command: 'cat notes.txt' }, status: 'complete',
        isError: true, result: 'the output', workflow: { name: 'x' }, agentId: 'a1', mcpApp: { uri: 'ui://x' },
      },
      { type: 'image', url: 'images/1.png', filename: 'a.png', media_type: 'image/png', size: 5 },
      { type: 'file', url: '/api/files/uploads/f1', filename: 'a.pdf', note: 'not_included' },
      { type: 'wakeup', at: 'now' },
      { type: 'tool_call', toolUseId: 't2', tool: 'mcp__nerve__publish_artifact', input: { title: 'x' }, status: 'complete', result: 'Published' },
      { type: 'tool_call', toolUseId: 't3', tool: 'mcp__other__publish_artifact', input: {}, status: 'complete', result: 'Published' },
    )).toEqual([
      { type: 'text', content: 'Hi' },
      { type: 'tool_call', toolUseId: 't1', tool: 'Bash', input: {}, status: 'complete', isError: true },
      { type: 'image', url: 'images/1.png', filename: 'a.png', media_type: 'image/png' },
      { type: 'file', url: '', filename: 'a.pdf', note: 'not_included' },
      { type: 'wakeup' },
      { type: 'tool_call', toolUseId: 't2', tool: 'mcp__nerve__publish_artifact', input: {}, status: 'complete', result: 'Published' },
      { type: 'tool_call', toolUseId: 't3', tool: 'mcp__other__publish_artifact', input: {}, status: 'complete' },
    ]);
  });

  it('drops a block of a type that it does not know, and a known block without its fields', () => {
    expect(assistant(
      { type: 'thinking', content: 'what the model thought' },
      { type: 'auto' },
      { type: 'model_change', to: 'x' },
      { type: 'library_decision', proposal: 'p', item: 'i', state: 'approved', comment: '' },
      { type: 'mystery', content: 'x' },
      'text',
      null,
      { type: 'text', content: 5 },
      { type: 'tool_call', toolUseId: 't1', tool: 'Bash', status: 'done' },
      { type: 'tool_call', tool: 'Bash', status: 'complete' },
      { type: 'file' },
      { type: 'text', content: 'kept' },
    )).toEqual([{ type: 'text', content: 'kept' }]);
  });

  it('keeps the note of a file, and takes any other value as not included', () => {
    const file = (note: unknown) => ({ type: 'file', url: '', filename: 'a.pdf', note });
    expect(assistant(file('not_included'), file('missing'), file('outside'), file('deleted'), file(7), { type: 'file', filename: 'b.pdf' })
      .map(block => (block.type === 'file' ? block.note : block.type)))
      .toEqual(['not_included', 'missing', 'outside', 'not_included', 'not_included', 'not_included']);
  });

  it('shows only images of the bundle by their fixed names', () => {
    const image = (url: string) => ({ type: 'image', url, filename: 'a.png', media_type: 'image/png' });
    expect(assistant(
      image('images/1.png'),
      image('images/12.webp'),
      image('https://example.test/a.png'),
      image('/api/files/uploads/f1'),
      image('images/../index.html'),
      image('images/0.png'),
      image('images/1.html'),
      image('javascript:alert(1)'),
    ).map(block => (block.type === 'image' ? block.url : block.type))).toEqual(['images/1.png', 'images/12.webp']);
  });

  it(`shows at most ${MAX_SHARE_IMAGES} images and the others as file lines`, () => {
    const images = Array.from({ length: MAX_SHARE_IMAGES + 2 }, (_, i) => (
      { type: 'image', url: `images/${i + 1}.png`, filename: `${i + 1}.png`, media_type: 'image/png' }
    ));
    const blocks = assistant(...images);
    expect(blocks.filter(block => block.type === 'image')).toHaveLength(MAX_SHARE_IMAGES);
    expect(blocks.slice(-2)).toEqual([
      { type: 'file', url: '', filename: `${MAX_SHARE_IMAGES + 1}.png`, note: 'not_included' },
      { type: 'file', url: '', filename: `${MAX_SHARE_IMAGES + 2}.png`, note: 'not_included' },
    ]);
  });

  it('keeps an actor only on a user message, and drops a message of another role', () => {
    const chat = chatOf({
      ...base,
      messages: [
        { role: 'user', actor: 'p1', created_at: '2026-12-01T10:00:00Z', blocks: [] },
        { role: 'assistant', actor: 'p1', blocks: [] },
        { role: 'system', blocks: [{ type: 'text', content: 'dropped' }] },
        { role: 'user', created_at: 5 },
      ],
    });
    expect(chat.messages).toEqual([
      { role: 'user', actor_id: 'p1', created_at: '2026-12-01T10:00:00Z', blocks: [] },
      { role: 'assistant', blocks: [] },
      { role: 'user', blocks: [] },
    ]);
  });

  it('keeps only pictures of the bundle, of a known kind, by kind and source', () => {
    const chat = chatOf({
      ...base,
      pictures: [
        { kind: 'mermaid', source: 'graph A', src: 'pictures/1.svg' },
        { kind: 'vega-lite', source: '{}', src: 'pictures/2.svg' },
        { kind: 'mermaid', source: 'graph A', src: 'pictures/3.svg' },
        { kind: 'widget', source: '<b>', src: 'pictures/4.svg' },
        { kind: 'svg', source: '<svg/>', src: 'https://example.test/p.svg' },
        { kind: 'svg', source: '<svg/>', src: 'pictures/5.png' },
        { kind: 'mermaid', source: 'x'.repeat(MAX_RICH_SOURCE_CHARS + 1), src: 'pictures/6.svg' },
      ],
    });
    expect([...chat.pictures].map(([kind, of]) => [kind, [...of]])).toEqual([
      ['mermaid', [['graph A', 'pictures/1.svg']]],
      ['vega-lite', [['{}', 'pictures/2.svg']]],
    ]);
  });

  it(`uses at most ${MAX_SHARE_PICTURES} pictures`, () => {
    const pictures = Array.from({ length: MAX_SHARE_PICTURES + 1 }, (_, i) => (
      { kind: 'svg', source: `<svg id="${i}"/>`, src: `pictures/${i + 1}.svg` }
    ));
    expect(chatOf({ ...base, pictures }).pictures.get('svg')?.size).toBe(MAX_SHARE_PICTURES);
  });

  it('takes a missing or wrong header field as absent', () => {
    const chat = chatOf({
      format: 1, messages: [], title: 5, agent: null, scope: 'all', actors: ['p1'], leftOut: { files: -1, images: 2.5, widgets: '3' },
    });
    expect(chat).toMatchObject({ title: '', agent: '', sharedBy: '', sharedAt: '', scope: 'chat' });
    expect(chat.actors.size).toBe(0);
    expect(chat.leftOut).toEqual({ files: 0, images: 0, widgets: 0 });
    expect(chatOf({ ...base, scope: 'answer', actors: { p1: 'Alice', p2: 7, p3: ' ' } })).toMatchObject({ scope: 'answer' });
    expect([...chatOf({ ...base, actors: { p1: 'Alice', p2: 7, p3: ' ' } }).actors]).toEqual([['p1', 'Alice']]);
  });
});

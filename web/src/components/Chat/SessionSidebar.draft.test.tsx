import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Session } from '../../types/chat';

/**
 * The "Unsent draft" marker of a session row: a chat whose composer holds
 * something that was not sent, text or quote cards. The open chat has none,
 * because its draft is in the composer.
 */

vi.mock('../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../api/client')>()),
  api: new Proxy({} as Record<string, unknown>, {
    get: (target, key: string) => (target[key] ??= key === 'listActors'
      ? vi.fn(async () => ({ actors: [] }))
      : vi.fn(async () => ({}))),
  }),
}));
vi.mock('../../api/websocket', () => ({
  ws: {
    switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(), disconnect: vi.fn(), onMessage: vi.fn(() => () => {}),
    subscribeAgent: vi.fn(() => 'sent'), unsubscribeAgent: vi.fn(() => 'sent'), onOpen: vi.fn(() => () => {}),
  },
}));

const { useChatStore } = await import('../../stores/chatStore');
const { SessionSidebar } = await import('./SessionSidebar');

const chat = (id: string): Session => ({
  id, title: id, source: 'web', updated_at: new Date().toISOString(), starred: true, is_running: false,
});

/** Whether the row of the session titled `title` shows the marker. */
function marked(title: string): boolean {
  const row = screen.getByText(title).closest('a');
  if (!row) throw new Error(`no row for ${title}`);
  return row.querySelector('[title="Unsent draft"]') !== null;
}

beforeEach(() => {
  useChatStore.setState({
    sessions: [], searchResults: null, archivedSessions: null, systemSessions: null,
    archivedCount: 0, systemCount: 0, reads: {}, readsBaseline: 0, virtualSession: null, activeSession: 'open',
    drafts: { typed: 'half a thought', blank: '   ', open: 'half a thought' },
    quoteDrafts: { quoted: [{ id: 'q1', text: 'a line', action: 'note', instruction: '' }] },
  });
});

describe('the unsent draft marker of a session row', () => {
  it('shows for unsent text and for quote cards, and not on the open chat', () => {
    const titles = ['typed', 'quoted', 'blank', 'empty', 'open'];
    render(
      <MemoryRouter>
        <SessionSidebar
          sessions={titles.map(chat)} activeSession="open" agentStatus={{ state: 'idle' }}
          onCreate={() => {}} onDelete={() => {}}
        />
      </MemoryRouter>,
    );

    expect(Object.fromEntries(titles.map(title => [title, marked(title)]))).toEqual({
      typed: true, quoted: true, blank: false, empty: false, open: false,
    });
  });
});

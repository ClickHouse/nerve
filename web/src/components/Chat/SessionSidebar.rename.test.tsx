import { act, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Session } from '../../types/chat';

/**
 * The rename field of a session row. It saves when it loses the focus, also
 * when the chat got a new title while it was open.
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

const renameSession = vi.fn(async () => {});

const sidebar = (title: string) => {
  const session: Session = {
    id: 'c1', title, source: 'web', updated_at: new Date().toISOString(), starred: true, is_running: false,
  };
  return (
    <MemoryRouter>
      <SessionSidebar
        sessions={[session]} activeSession="open" agentStatus={{ state: 'idle' }}
        onCreate={() => {}} onDelete={() => {}}
      />
    </MemoryRouter>
  );
};

/** Open the field on the first words of a message, and then give the chat its real title. */
function openField(): HTMLElement {
  const { rerender } = render(sidebar('My first message is...'));
  fireEvent.click(screen.getByRole('button', { name: 'Actions for My first message is...' }));
  fireEvent.click(screen.getByRole('button', { name: 'Rename' }));
  act(() => rerender(sidebar('Release checklist')));
  return screen.getByRole('textbox', { name: 'Rename this session' });
}

beforeEach(() => {
  renameSession.mockClear();
  useChatStore.setState({
    sessions: [], searchResults: null, archivedSessions: null, systemSessions: null,
    archivedCount: 0, systemCount: 0, reads: {}, readsBaseline: 0, virtualSession: null, activeSession: 'open',
    renameSession,
  });
});

describe('the rename field of a session row', () => {
  it('sends nothing when nobody edited it', () => {
    fireEvent.blur(openField());

    expect(renameSession).not.toHaveBeenCalled();
    expect(screen.getByText('Release checklist')).toBeInTheDocument();
  });

  it('sends the text that a person wrote', () => {
    const field = openField();
    fireEvent.change(field, { target: { value: ' Launch plan ' } });
    fireEvent.blur(field);

    expect(renameSession).toHaveBeenCalledExactlyOnceWith('c1', 'Launch plan');
  });
});

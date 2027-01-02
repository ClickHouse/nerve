import { act, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ChatPageState } from '../../hooks/useChatPage';

const mocks = vi.hoisted(() => ({ calls: {} as Record<string, unknown> }));

vi.mock('../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../api/client')>()),
  api: new Proxy(mocks.calls, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));
vi.mock('../../api/websocket', () => ({
  ws: {
    switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(), disconnect: vi.fn(),
    subscribeAgent: vi.fn(() => 'sent'), unsubscribeAgent: vi.fn(() => 'sent'), onOpen: vi.fn(() => () => {}),
    onMessage: vi.fn(() => () => {}), takePendingMessages: vi.fn(() => []),
  },
}));

const { useChatStore } = await import('../../stores/chatStore');
const { ExperimentalChat } = await import('./ExperimentalChat');

const row = (id: string, title: string) => ({
  id, title, source: 'web', updated_at: '2026-08-05T02:00:00Z', backend: 'claude', sdk_session_id: 'f'.repeat(32),
});

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
  Object.assign(mocks.calls, {
    listSessions: vi.fn(async () => ({
      sessions: [row('a1b2c3d4', 'Triage the inbox')], archived_count: 0, system_count: 0, has_more: false, next_offset: 1,
    })),
    getMessages: vi.fn(async () => ({ messages: [] })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
  });
  useChatStore.setState({
    sessions: [], activeSession: '', missingSession: null, messages: [], virtualSession: null, drafts: {},
    loadModels: vi.fn(async () => {}),
  });
});

const Page = ({ page }: { page: ChatPageState }) => <h1>{page.chatTitle}</h1>;
const at = (ready: boolean) => (
  <MemoryRouter initialEntries={['/chat']}>
    <Routes><Route path="/chat/:sessionId?" element={<ExperimentalChat ready={ready} Page={Page} />} /></Routes>
  </MemoryRouter>
);

describe('the experimental chat page', () => {
  it('opens the unsent chat while its code loads, before the server names a chat', async () => {
    useChatStore.setState({ virtualSession: row('unsent-1', 'New chat'), drafts: { 'unsent-1': 'half a thought' } });

    const { rerender } = render(at(false));
    expect(screen.getByRole('status')).toHaveTextContent('Loading…');
    await waitFor(() => expect(mocks.calls.listSessions).toHaveBeenCalled());
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
    act(() => useChatStore.getState().handleWSMessage({ type: 'session_switched', session_id: 'a1b2c3d4' } as never));

    rerender(at(true));
    expect(await screen.findByRole('heading', { name: 'New chat' })).toBeInTheDocument();
    expect(useChatStore.getState().activeSession).toBe('unsent-1');
  });
});

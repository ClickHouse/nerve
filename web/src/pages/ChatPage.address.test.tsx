import { act, render as renderAlone, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import type { ReactElement } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The address of a new chat. Until its first message the chat has a temporary
 * id that only this browser knows, and the address names that id. Once the
 * server creates the chat, the address must name the id the server gave it:
 * the temporary one opens nothing after a reload or in a copied link. The
 * same holds when the person discards the unsent chat: the address follows
 * the chat that the page shows in its place.
 */

const mocks = vi.hoisted(() => ({ calls: {} as Record<string, unknown> }));

vi.mock('../api/client', async (orig) => ({
  ...(await orig<typeof import('../api/client')>()),
  api: new Proxy(mocks.calls, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));
vi.mock('../api/websocket', () => ({
  ws: {
    sendMessage: vi.fn(() => 'sent'), switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(), disconnect: vi.fn(),
    subscribeAgent: vi.fn(() => 'sent'), unsubscribeAgent: vi.fn(() => 'sent'), onOpen: vi.fn(() => () => {}),
    onMessage: vi.fn(() => () => {}), stopSession: vi.fn(), takePendingMessages: vi.fn(() => []),
  },
}));

const { ws } = await import('../api/websocket');
const { useChatStore } = await import('../stores/chatStore');
const { ChatPage } = await import('./ChatPage');
const { AppMessageView } = await import('../components/Chat/view/AppMessageView');

const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

const REAL = 'f0e1d2c3';
const EXISTING = 'a1b2c3d4';
const existing = {
  id: EXISTING, title: 'Triage the inbox', source: 'web', updated_at: '2026-08-05T02:00:00Z', backend: 'claude',
};
const created = { id: REAL, title: 'New chat', source: 'web', backend: 'claude' };

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
  Object.assign(mocks.calls, {
    listSessions: vi.fn(async () => ({
      sessions: [existing], archived_count: 0, system_count: 0, has_more: false, next_offset: 1,
    })),
    createSession: vi.fn(async () => created),
    getMessages: vi.fn(async () => ({ messages: [] })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    listActors: vi.fn(async () => ({ actors: [] })),
    listTaskStatuses: vi.fn(async () => ({ statuses: [] })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
  });
  useChatStore.setState({
    sessions: [], activeSession: '', missingSession: null, messages: [], virtualSession: null, adoptedSession: null,
    drafts: {}, isStreaming: false, streamingBlocks: [],
    panels: [], activePanelId: null, panelVisible: false,
    sessionTasks: null, sessionTasksFailed: false,
    loadModels: vi.fn(async () => {}),
  });
});

function Address() {
  return <output data-testid="address">{useLocation().pathname}</output>;
}
const address = () => screen.getByTestId('address').textContent;

/** Open the page on an existing chat, then start a new one with the + button. */
async function startNewChat(): Promise<string> {
  render(
    <MemoryRouter initialEntries={[`/chat/${EXISTING}`]}>
      <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
      <Address />
    </MemoryRouter>,
  );
  await waitFor(() => expect(ws.switchSession).toHaveBeenCalledWith(EXISTING));
  await waitFor(() => expect(useChatStore.getState().loading).toBe(false));
  await userEvent.click(screen.getByRole('button', { name: 'New chat' }));
  const temporary = useChatStore.getState().virtualSession!.id;
  await waitFor(() => expect(address()).toBe(`/chat/${temporary}`));
  return temporary;
}

const composer = () => screen.getByPlaceholderText(/Send a message/) as HTMLTextAreaElement;

describe('the address of a new chat', () => {
  it('names the id the server gave the chat once its first message is sent', async () => {
    const temporary = await startNewChat();
    const listed = vi.mocked(mocks.calls.listSessions as () => unknown).mock.calls.length;

    await userEvent.type(composer(), 'hello{Enter}');

    await waitFor(() => expect(address()).toBe(`/chat/${REAL}`));
    expect(useChatStore.getState().activeSession).toBe(REAL);
    expect(vi.mocked(ws.sendMessage).mock.calls[0].slice(0, 2)).toEqual(['hello', REAL]);
    // The page lists the sessions again for the new address. The turn that
    // just started is not loaded over: the message stays on screen.
    await waitFor(() => expect(mocks.calls.listSessions).toHaveBeenCalledTimes(listed + 1));
    expect(ws.switchSession).not.toHaveBeenCalledWith(REAL);
    expect(ws.switchSession).not.toHaveBeenCalledWith(temporary);
    expect(useChatStore.getState().messages.map(m => m.role)).toEqual(['user']);
    expect(useChatStore.getState().isStreaming).toBe(true);
  });

  it('names it also when something other than a message creates the chat', async () => {
    await startNewChat();

    // An upload and a review loop create the chat the same way.
    await act(async () => { await useChatStore.getState().ensureRealSession(); });

    await waitFor(() => expect(address()).toBe(`/chat/${REAL}`));
    expect(useChatStore.getState().activeSession).toBe(REAL);
  });

  it('stays with the chat the person opened while the new one was being created', async () => {
    await startNewChat();
    let finish!: (session: typeof created) => void;
    mocks.calls.createSession = vi.fn(() => new Promise<typeof created>((resolve) => { finish = resolve; }));

    await userEvent.type(composer(), 'hello{Enter}');
    await waitFor(() => expect(mocks.calls.createSession).toHaveBeenCalled());
    await userEvent.click(screen.getByRole('link', { name: /Triage the inbox/ }));
    await waitFor(() => expect(address()).toBe(`/chat/${EXISTING}`));
    await act(async () => { finish(created); });

    await waitFor(() => expect(ws.sendMessage).toHaveBeenCalled());
    expect(address()).toBe(`/chat/${EXISTING}`);
    expect(useChatStore.getState().activeSession).toBe(EXISTING);
  });

  it('follows the chat that the page shows after the new one is discarded', async () => {
    await startNewChat();

    await userEvent.click(screen.getByRole('button', { name: 'Discard new chat' }));

    await waitFor(() => expect(address()).toBe(`/chat/${EXISTING}`));
    expect(useChatStore.getState().activeSession).toBe(EXISTING);
    expect(useChatStore.getState().virtualSession).toBeNull();
  });

  it('names no chat when the discarded one was the only chat', async () => {
    mocks.calls.listSessions = vi.fn(async () => ({
      sessions: [], archived_count: 0, system_count: 0, has_more: false, next_offset: 0,
    }));
    render(
      <MemoryRouter initialEntries={['/chat']}>
        <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
        <Address />
      </MemoryRouter>,
    );
    await waitFor(() => expect(mocks.calls.listSessions).toHaveBeenCalled());
    await userEvent.click(screen.getByRole('button', { name: 'New chat' }));
    const temporary = useChatStore.getState().virtualSession!.id;
    await waitFor(() => expect(address()).toBe(`/chat/${temporary}`));

    await userEvent.click(screen.getByRole('button', { name: 'Discard new chat' }));

    await waitFor(() => expect(address()).toBe('/chat'));
    expect(useChatStore.getState().activeSession).toBe('');
  });
});

import { act, render as renderAlone, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ReactElement } from 'react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * Cmd+K on another page opens the chat page and asks for its session search.
 * The chat that opens with the page does not take the focus from the search.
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

const { useChatStore } = await import('../stores/chatStore');
const { ChatPage } = await import('./ChatPage');
const { AppMessageView } = await import('../components/Chat/view/AppMessageView');

const row = (id: string, title: string) => ({ id, title, source: 'web', updated_at: '2026-08-05T02:00:00Z', backend: 'claude' });
const NEWEST = row('a1b2c3d4', 'Triage the inbox');
const OLDER = row('e5f6a7b8', 'Plan the trip');

beforeEach(() => {
  for (const key of Object.keys(mocks.calls)) delete mocks.calls[key];
  Object.assign(mocks.calls, {
    listSessions: vi.fn(async () => ({ sessions: [NEWEST, OLDER], archived_count: 0, system_count: 0, has_more: false, next_offset: 2 })),
    getMessages: vi.fn(async () => ({ messages: [] })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
    listActors: vi.fn(async () => ({ actors: [] })),
    listTaskStatuses: vi.fn(async () => ({ statuses: [] })),
  });
  useChatStore.setState({
    sessions: [], activeSession: '', missingSession: null, messages: [], virtualSession: null, drafts: {},
    panels: [], activePanelId: null, panelVisible: false, searchFocusNonce: 0,
    sessionTasks: null, sessionTasksFailed: false,
    loadModels: vi.fn(async () => {}),
  });
});

const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });
const openPage = () => render(
  <MemoryRouter initialEntries={['/chat']}>
    <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
  </MemoryRouter>,
);
/** The chat is open, and what the page does one tick later is done. */
async function chatIsOpen() {
  await waitFor(() => expect(useChatStore.getState().activeSession).not.toBe(''));
  await act(async () => { await new Promise((resolve) => setTimeout(resolve, 20)); });
}
const search = () => screen.getByPlaceholderText('Search sessions');
const composer = () => screen.getByPlaceholderText(/Send a message/);
const askForSearch = () => act(() => useChatStore.getState().requestSearchFocus());

describe('the focus of a chat page that opens', () => {
  it('goes to the message box', async () => {
    openPage();
    await chatIsOpen();
    expect(composer()).toHaveFocus();
  });

  it('stays in the search that was asked for before the chat is there', async () => {
    openPage();
    askForSearch();
    await chatIsOpen();
    expect(search()).toHaveFocus();
  });

  it('goes to the search that was asked for before the page is there', async () => {
    askForSearch();
    openPage();
    await chatIsOpen();
    expect(search()).toHaveFocus();
  });

  it('goes to the search while a chat is open already', async () => {
    useChatStore.setState({ sessions: [NEWEST, OLDER], activeSession: NEWEST.id });
    openPage();
    askForSearch();
    await chatIsOpen();
    expect(search()).toHaveFocus();
  });

  it('goes to the message box at the next visit: a search is asked for once', async () => {
    askForSearch();
    const visit = openPage();
    await chatIsOpen();
    visit.unmount();

    openPage();
    await chatIsOpen();
    expect(composer()).toHaveFocus();
  });

  it('goes to the message box of a chat that is opened from the search', async () => {
    openPage();
    askForSearch();
    await chatIsOpen();

    await act(async () => { await useChatStore.getState().createSession(); });
    await chatIsOpen();
    expect(composer()).toHaveFocus();
  });

  it('goes to the message box of a chat that is chosen in the list', async () => {
    openPage();
    askForSearch();
    await chatIsOpen();
    await userEvent.click(screen.getByRole('link', { name: /Plan the trip/ }));
    await chatIsOpen();
    expect(composer()).toHaveFocus();
  });

  it('goes to the message box of the first chat when the person comes back to it', async () => {
    openPage();
    await chatIsOpen();
    await userEvent.click(screen.getByRole('link', { name: /Plan the trip/ }));
    await chatIsOpen();
    askForSearch();
    expect(search()).toHaveFocus();

    act(() => { void useChatStore.getState().switchSession(NEWEST.id); });
    await chatIsOpen();
    expect(composer()).toHaveFocus();
  });
});

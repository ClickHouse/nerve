import { act, fireEvent, render as renderAlone, screen, waitFor } from '@testing-library/react';
import type { ReactElement } from 'react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * Fork in the chat header and on ⌘⇧F. A chat with a native conversation
 * offers it, unless GET /api/models says that its backend cannot fork
 * (Antigravity: the server refuses the fork).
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
const { backendCanFork, useChatStore } = await import('../stores/chatStore');
const { ChatPage } = await import('./ChatPage');
const { AppMessageView } = await import('../components/Chat/view/AppMessageView');
const { isMac } = await import('../utils/keyboard');

const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

const SESSION = 'a1b2c3d4';
const OPTIONS = [
  { id: 'claude', label: 'Claude', model: 'claude-opus-5', fork: true },
  { id: 'codex', label: 'Codex', model: 'gpt-5.6-sol', fork: true },
  { id: 'antigravity', label: 'Antigravity', model: 'gemini-4-neon', fork: false },
];

beforeEach(() => {
  vi.clearAllMocks();
  Object.assign(mocks.calls, {
    getMessages: vi.fn(async () => ({ messages: [] })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    listActors: vi.fn(async () => ({ actors: [] })),
    listTaskStatuses: vi.fn(async () => ({ statuses: [] })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
    forkSession: vi.fn(async () => ({ id: 'fork-1' })),
  });
  useChatStore.setState({
    sessions: [], activeSession: '', missingSession: null, messages: [], virtualSession: null, drafts: {},
    panels: [], activePanelId: null, panelVisible: false, servingModel: null,
    sessionTasks: null, sessionTasksFailed: false,
    backendOptions: OPTIONS,
    loadModels: vi.fn(async () => {}),
  });
});

async function open(backend: string, model: string) {
  const row = {
    id: SESSION, title: 'Triage the inbox', source: 'web', updated_at: '2026-12-11T02:00:00Z',
    backend, model, sdk_session_id: 'f'.repeat(32),
  };
  mocks.calls.getSession = vi.fn(async () => row);
  mocks.calls.listSessions = vi.fn(async () => ({
    sessions: [row], archived_count: 0, system_count: 0, has_more: false, next_offset: 1,
  }));
  render(
    <MemoryRouter initialEntries={[`/chat/${SESSION}`]}>
      <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
    </MemoryRouter>,
  );
  await waitFor(() => expect(ws.switchSession).toHaveBeenCalledWith(SESSION));
  await waitFor(() => expect(useChatStore.getState().loading).toBe(false));
}

const forkButton = () => screen.queryByTitle(/^Fork this chat/);
const pressForkShortcut = () => fireEvent.keyDown(document, {
  key: 'f', shiftKey: true, [isMac ? 'metaKey' : 'ctrlKey']: true,
});

describe('Fork in the chat header', () => {
  it('is offered for a chat on a backend that can fork', async () => {
    await open('claude', 'claude-opus-5');

    await waitFor(() => expect(forkButton()).not.toBeNull());
    pressForkShortcut();
    await waitFor(() => expect(mocks.calls.forkSession).toHaveBeenCalledWith(SESSION, undefined));
  });

  it('is not offered once the agent history of the chat expired, and the chat says so', async () => {
    await open('claude', 'claude-opus-5');
    await waitFor(() => expect(forkButton()).not.toBeNull());

    act(() => useChatStore.getState().handleWSMessage({
      type: 'session_status', session_id: SESSION, is_running: false, history_expired: true,
    }));

    expect(forkButton()).toBeNull();
    expect(screen.getByText(/history of this chat has expired/)).toBeInTheDocument();
    pressForkShortcut();
    expect(mocks.calls.forkSession).not.toHaveBeenCalled();
  });

  it('is not offered for an Antigravity chat, on the button or the shortcut', async () => {
    await open('antigravity', 'gemini-4-neon');

    expect(forkButton()).toBeNull();
    pressForkShortcut();
    expect(mocks.calls.forkSession).not.toHaveBeenCalled();
  });
});

describe('backendCanFork', () => {
  it('reads the fork flag of the backend option', () => {
    expect(backendCanFork(OPTIONS, 'antigravity')).toBe(false);
    expect(backendCanFork(OPTIONS, 'codex')).toBe(true);
    // A session row without a backend is a Claude chat.
    expect(backendCanFork(OPTIONS, null)).toBe(true);
  });

  it('allows a fork until the options load', () => {
    expect(backendCanFork([], 'antigravity')).toBe(true);
  });
});

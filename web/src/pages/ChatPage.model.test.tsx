import { act, render as renderAlone, screen, waitFor } from '@testing-library/react';
import type { ReactElement } from 'react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The model badge in the chat header. It names the session's model. While
 * the provider answers with another model (the chat's "Model downgraded"
 * marker), the badge names that one. It names the session's model again
 * with the "Model changed" marker, and when the person picks a model.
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

// The message components take the environment of the app from its provider.
const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

const SESSION = 'a1b2c3d4';
const OWN = 'claude-fable-5';
const FALLBACK = 'claude-opus-4-8-20260115';
const SERVED = `Served by ${FALLBACK} in place of this chat's model, ${OWN}`;
const row = {
  id: SESSION, title: 'Triage the inbox', source: 'web', updated_at: '2026-08-05T02:00:00Z',
  backend: 'claude', model: OWN,
};

beforeEach(() => {
  vi.clearAllMocks();
  Object.assign(mocks.calls, {
    getMessages: vi.fn(async () => ({ messages: [] })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    listActors: vi.fn(async () => ({ actors: [] })),
    listTaskStatuses: vi.fn(async () => ({ statuses: [] })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
    getSession: vi.fn(async () => row),
    updateSession: vi.fn(async () => ({})),
  });
  useChatStore.setState({
    sessions: [], activeSession: '', missingSession: null, messages: [], virtualSession: null, drafts: {},
    panels: [], activePanelId: null, panelVisible: false, servingModel: null,
    sessionTasks: null, sessionTasksFailed: false,
    loadModels: vi.fn(async () => {}),
  });
});

/** Open the chat of a session on `OWN`. With `listed: false` no loaded list
 *  has the session (an older chat opened by its link): the page reads its row
 *  once, by id. */
async function open({ listed = true } = {}) {
  mocks.calls.listSessions = vi.fn(async () => ({
    sessions: listed ? [row] : [], archived_count: 0, system_count: 0, has_more: false, next_offset: 1,
  }));
  render(
    <MemoryRouter initialEntries={[`/chat/${SESSION}`]}>
      <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
    </MemoryRouter>,
  );
  await waitFor(() => expect(ws.switchSession).toHaveBeenCalledWith(SESSION));
  await waitFor(() => expect(useChatStore.getState().loading).toBe(false));
  await screen.findByText('Fable 5');
}

/** What the server says when it binds the socket to the session. */
const status = (serving: string | null) => act(() => useChatStore.getState().handleWSMessage({
  type: 'session_status', session_id: SESSION, is_running: false, serving_model: serving,
}));

const modelChanged = (from: string, to: string, downgrade: boolean) =>
  act(() => useChatStore.getState().handleWSMessage({
    type: 'model_changed', session_id: SESSION, from_model: from, to_model: to, downgrade,
  }));

describe('the model badge in the chat header', () => {
  it('names the model of the session', async () => {
    await open();
    status(null);

    expect(screen.getByText('Fable 5')).not.toHaveAttribute('title');
  });

  it('names the model that answers in place of it', async () => {
    await open();
    status(FALLBACK);

    expect(screen.getByText('Opus 4.8')).toHaveAttribute('title', SERVED);
    expect(screen.queryByText('Fable 5')).toBeNull();
  });

  it('follows the markers of a model change in the chat', async () => {
    await open();

    modelChanged(OWN, FALLBACK, true);
    expect(screen.getByText('Opus 4.8')).toHaveAttribute('title', SERVED);
    expect(screen.queryByText('Fable 5')).toBeNull();

    modelChanged(FALLBACK, `${OWN}-20260601`, false);
    expect(screen.getByText('Fable 5')).not.toHaveAttribute('title');
    expect(screen.queryByText('Opus 4.8')).toBeNull();
  });

  it('does the same in a chat that no loaded list has', async () => {
    await open({ listed: false });

    status(FALLBACK);
    expect(screen.getByText('Opus 4.8')).toHaveAttribute('title', SERVED);

    modelChanged(FALLBACK, OWN, false);
    expect(screen.getByText('Fable 5')).not.toHaveAttribute('title');

    // A pick ends the fallback there too.
    status(FALLBACK);
    await act(() => useChatStore.getState().setSessionModel(SESSION, 'claude-opus-5'));
    expect(screen.queryByTitle(SERVED)).toBeNull();
  });

  it('shows a model that the person picks at once', async () => {
    await open();
    status(FALLBACK);

    await act(() => useChatStore.getState().setSessionModel(SESSION, 'claude-opus-5'));

    expect(mocks.calls.updateSession).toHaveBeenCalledWith(SESSION, { model: 'claude-opus-5' });
    expect(screen.getByText('Opus 5')).not.toHaveAttribute('title');
  });

  it('goes back when the server refuses the pick', async () => {
    await open();
    status(FALLBACK);
    mocks.calls.updateSession = vi.fn(async () => { throw new Error('refused'); });
    vi.spyOn(console, 'error').mockImplementation(() => {});

    await act(() => useChatStore.getState().setSessionModel(SESSION, 'claude-opus-5'));

    expect(screen.getByText('Opus 4.8')).toHaveAttribute('title', SERVED);
  });

  it('starts over in another chat', async () => {
    await open();
    status(FALLBACK);

    await act(() => useChatStore.getState().switchSession('b2c3d4e5'));

    expect(useChatStore.getState().servingModel).toBeNull();
  });

  it('starts over in the chat that "Run later" makes', async () => {
    // The view moves to the new chat without a switch, so without a status.
    await open();
    status(FALLBACK);
    mocks.calls.createSession = vi.fn(async () => ({ ...row, id: 'c3d4e5f6' }));
    mocks.calls.runLater = vi.fn(async () => ({ ack: 'Scheduled.' }));

    await act(async () => { await useChatStore.getState().runLater('check the build', '1h'); });

    expect(useChatStore.getState().activeSession).toBe('c3d4e5f6');
    expect(useChatStore.getState().servingModel).toBeNull();
  });
});

describe('the effort beside the model', () => {
  /** Open a Codex chat that holds Persistent mode, on this model. Only
   *  `m-long` takes the mode. */
  async function openHolding(model: string) {
    mocks.calls.listSessions = vi.fn(async () => ({
      sessions: [{ ...row, backend: 'codex', model, effort: 'persistent' }],
      archived_count: 0, system_count: 0, has_more: false, next_offset: 1,
    }));
    useChatStore.setState({
      backendOptions: [{ id: 'codex', label: 'Codex', model: 'm-long', persistent_models: ['m-long'] }],
    });
    render(
      <MemoryRouter initialEntries={[`/chat/${SESSION}`]}>
        <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
      </MemoryRouter>,
    );
    await waitFor(() => expect(useChatStore.getState().loading).toBe(false));
  }

  it('names Persistent mode on a model that runs it', async () => {
    await openHolding('m-long');

    expect(await screen.findByText('m-long · persistent')).toBeInTheDocument();
  });

  it('leaves the mode out on a model without it: the chat runs at the default effort', async () => {
    await openHolding('m-plain');

    expect(await screen.findByText('m-plain', { selector: 'span' })).toBeInTheDocument();
    expect(screen.queryByText(/m-plain · /)).toBeNull();
  });
});

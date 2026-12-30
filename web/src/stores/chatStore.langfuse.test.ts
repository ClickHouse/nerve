// @vitest-environment jsdom
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * A session's Langfuse tracing switch in the store: the PATCH that stores it,
 * and the `session_langfuse` event that tells every tab.
 */

// The store reads localStorage at module init (see chatStore.test.ts).
function installStorage(): void {
  const data = new Map<string, string>();
  const storage = {
    getItem: (k: string) => (data.has(k) ? data.get(k)! : null),
    setItem: (k: string, v: string) => void data.set(k, String(v)),
    removeItem: (k: string) => void data.delete(k),
    clear: () => data.clear(),
    key: (i: number) => [...data.keys()][i] ?? null,
    get length() { return data.size; },
  };
  for (const target of [globalThis, globalThis.window]) {
    if (target) Object.defineProperty(target, 'localStorage', { value: storage, configurable: true, writable: true });
  }
}
installStorage();

vi.mock('../api/client', () => ({
  api: {
    updateSession: vi.fn(),
    listNotifications: vi.fn(async () => ({ notifications: [], pending_count: 0 })),
    getViewer: vi.fn(async () => { throw new Error('401'); }),
  },
  apiErrorCode: () => null,
  getToken: vi.fn(),
  setUnauthorizedHandler: vi.fn(),
}));
vi.mock('../api/websocket', () => ({
  ws: {
    switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(),
    takePendingMessages: vi.fn(() => []),
    sendMessage: vi.fn(() => 'sent'), stopSession: vi.fn(),
    subscribeAgent: vi.fn(), unsubscribeAgent: vi.fn(),
    onOpen: vi.fn(() => () => {}),
  },
}));

const { api } = await import('../api/client');
const { useChatStore } = await import('./chatStore');
const updateSession = vi.mocked(api.updateSession);

const row = (id: string, langfuse_trace = false) => ({
  id, title: id, source: 'web', updated_at: '2026-12-01T00:00:00Z', langfuse_trace,
});

beforeEach(() => {
  updateSession.mockReset();
  useChatStore.setState({
    sessions: [row('s1'), row('s2')],
    archivedSessions: [row('a1')],
    systemSessions: null,
    activeSession: 's1',
    messages: [],
  });
});

describe('setSessionLangfuseTrace', () => {
  it('stores the switch and takes the answer of the server', async () => {
    updateSession.mockResolvedValue({ ...row('s1', true) });

    await expect(useChatStore.getState().setSessionLangfuseTrace('s1', true)).resolves.toBe(true);

    expect(updateSession).toHaveBeenCalledWith('s1', { langfuse_trace: true });
    const sessions = useChatStore.getState().sessions;
    expect(sessions.find(s => s.id === 's1')?.langfuse_trace).toBe(true);
    expect(sessions.find(s => s.id === 's2')?.langfuse_trace).toBe(false);
  });

  it('resolves to false and says why in the chat when the server refuses', async () => {
    updateSession.mockRejectedValue(new Error('Langfuse traces Claude sessions only'));

    await expect(useChatStore.getState().setSessionLangfuseTrace('s1', true)).resolves.toBe(false);

    const state = useChatStore.getState();
    expect(state.sessions.find(s => s.id === 's1')?.langfuse_trace).toBe(false);
    const last = state.messages[state.messages.length - 1];
    expect(last?.blocks[0]).toMatchObject({ type: 'text' });
    expect((last?.blocks[0] as { content: string }).content).toMatch(/^Error: /);
  });
});

describe('session_langfuse event', () => {
  it('updates the row in every list', () => {
    useChatStore.getState().handleWSMessage({ type: 'session_langfuse', session_id: 'a1', langfuse_trace: true });
    useChatStore.getState().handleWSMessage({ type: 'session_langfuse', session_id: 's2', langfuse_trace: true });

    const state = useChatStore.getState();
    expect(state.archivedSessions?.find(s => s.id === 'a1')?.langfuse_trace).toBe(true);
    expect(state.sessions.find(s => s.id === 's2')?.langfuse_trace).toBe(true);
    expect(state.sessions.find(s => s.id === 's1')?.langfuse_trace).toBe(false);
  });

  it('turns a row off', () => {
    useChatStore.setState({ sessions: [row('s1', true)] });
    useChatStore.getState().handleWSMessage({ type: 'session_langfuse', session_id: 's1', langfuse_trace: false });
    expect(useChatStore.getState().sessions[0].langfuse_trace).toBe(false);
  });
});

import { act, fireEvent, renderHook, screen, waitFor } from '@testing-library/react';
import { Link, MemoryRouter, Route, Routes, useLocation, useNavigate } from 'react-router-dom';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The behavior of a chat page, without the look of one: which chat the
 * address opens, and where the address goes when the chat changes.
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
const { useTitleStore } = await import('../stores/titleStore');
const { useChatPage } = await import('./useChatPage');
const { MOBILE_QUERY } = await import('./useMediaQuery');
const { isMac } = await import('../utils/keyboard');

const row = (id: string, title: string) => ({
  id, title, source: 'web', updated_at: '2026-08-05T02:00:00Z', backend: 'claude', sdk_session_id: 'f'.repeat(32),
});
const NEWEST = row('a1b2c3d4', 'Triage the inbox');
const OLDER = row('b2c3d4e5', '# Implement: tidy the date helpers');
const REAL = 'f0e1d2c3';

/** The sessions the server has. */
let stored: ReturnType<typeof row>[] = [];

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
  stored = [NEWEST, OLDER];
  Object.assign(mocks.calls, {
    listSessions: vi.fn(async () => ({
      sessions: stored, archived_count: 0, system_count: 0, has_more: false, next_offset: stored.length,
    })),
    getSession: vi.fn(async (id: string) => row(id, 'A chat from long ago')),
    createSession: vi.fn(async () => row(REAL, 'New chat')),
    deleteSession: vi.fn(async (id: string) => { stored = stored.filter(s => s.id !== id); return {}; }),
    forkSession: vi.fn(async (source: string, at?: string) => {
      const fork = {
        ...row('fork-1', 'Triage the inbox (fork)'), parent_session_id: source, forked_from_message: at ?? null,
      };
      stored = [fork, ...stored];
      return fork;
    }),
    getMessages: vi.fn(async () => ({ messages: [] })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
  });
  useChatStore.setState({
    sessions: [], archivedSessions: null, systemSessions: null, activeSession: '', missingSession: null, messages: [],
    virtualSession: null, adoptedSession: null, drafts: {}, isStreaming: false, streamingBlocks: [],
    panels: [], activePanelId: null, panelVisible: false, mobileSidebarOpen: false, historyExpired: false,
    sessionTasks: null, sessionTasksFailed: false,
    loadModels: vi.fn(async () => {}),
  });
});

afterEach(() => { vi.restoreAllMocks(); });

/** The router around the page, which starts at `entry` with the tasks page before it in the history. */
const routerAt = (entry: string | { pathname: string; state: unknown }) => ({ children }: { children: ReactNode }) => (
  <MemoryRouter initialEntries={['/tasks', entry]} initialIndex={1}>
    <Link to={`/chat/${OLDER.id}`}>older</Link>
    <Routes>
      <Route path="/chat/:sessionId?" element={children} />
      <Route path="/tasks" element={null} />
    </Routes>
    <Address />
  </MemoryRouter>
);

function Address() {
  const navigate = useNavigate();
  return (
    <>
      <output data-testid="address">{useLocation().pathname}</output>
      <button onClick={() => { void navigate(-1); }}>back</button>
    </>
  );
}
const address = () => screen.getByTestId('address').textContent;
const goBack = () => fireEvent.click(screen.getByText('back'));

/** Open `entry`. Answers what the hook returned last, and how to close the page. */
async function open(entry: string | { pathname: string; state: unknown }) {
  const { result, unmount } = renderHook(() => useChatPage(), { wrapper: routerAt(entry) });
  await waitFor(() => expect(mocks.calls.listSessions).toHaveBeenCalled());
  await settled();
  return { page: () => result.current, unmount };
}
const settled = async () => {
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
  await waitFor(() => expect(useChatStore.getState().loading).toBe(false));
};

describe('the address and the chat', () => {
  it('opens the chat that the address names', async () => {
    const { page } = await open(`/chat/${OLDER.id}`);

    expect(ws.switchSession).toHaveBeenCalledTimes(1);
    expect(ws.switchSession).toHaveBeenCalledWith(OLDER.id);
    expect(page().activeSession).toBe(OLDER.id);
    expect(page().activeSessionRow?.id).toBe(OLDER.id);
    expect(mocks.calls.getSession).not.toHaveBeenCalled();
  });

  it('reads the row of a chat that no loaded list has', async () => {
    const { page } = await open('/chat/c3d4e5f6');

    expect(mocks.calls.getSession).toHaveBeenCalledTimes(1);
    expect(page().activeSessionRow?.title).toBe('A chat from long ago');
    expect(page().chatTitle).toBe('A chat from long ago');
  });

  it('opens the newest chat when the address names none, and leaves the address as it is', async () => {
    const { page } = await open('/chat');

    expect(page().activeSession).toBe(NEWEST.id);
    expect(address()).toBe('/chat');
  });

  it('opens an unsent chat before the newest one', async () => {
    useChatStore.setState({
      virtualSession: { ...row('unsent-1', 'New chat') }, drafts: { 'unsent-1': 'half a thought' },
    });

    const { page } = await open('/chat');

    expect(page().activeSession).toBe('unsent-1');
    expect(page().chatTitle).toBe('New chat');
  });

  it('starts a new chat for a suggested first message', async () => {
    const { page } = await open({ pathname: '/chat', state: { suggestedMessage: 'Say hello' } });

    expect(page().suggestedMessage).toBe('Say hello');
    expect(page().activeSession).toBe(useChatStore.getState().virtualSession?.id);
    expect(page().activeSession).not.toBe('');
  });

  it('follows the address to another chat and closes the drawer over it', async () => {
    const { page } = await open(`/chat/${NEWEST.id}`);
    act(() => useChatStore.getState().setMobileSidebarOpen(true));

    fireEvent.click(screen.getByText('older'));
    await settled();

    expect(ws.switchSession).toHaveBeenLastCalledWith(OLDER.id);
    expect(page().activeSession).toBe(OLDER.id);
    expect(useChatStore.getState().mobileSidebarOpen).toBe(false);
  });

  it('stays with the last address when the list of an earlier one comes late', async () => {
    const { page } = await open('/chat/c3d4e5f6');
    const list = vi.mocked(mocks.calls.listSessions as () => Promise<object>);
    const answer = await list();
    let late!: () => void;
    list.mockImplementationOnce(() => new Promise(resolve => { late = () => resolve(answer); }));

    fireEvent.click(screen.getByText('older'));
    goBack();
    await settled();
    expect(page().activeSession).toBe('c3d4e5f6');

    await act(async () => { late(); });
    await settled();
    expect(address()).toBe('/chat/c3d4e5f6');
    expect(page().activeSession).toBe('c3d4e5f6');
  });

  it('closes the drawer when the page leaves the phone layout', async () => {
    let phone = true;
    let changed = () => {};
    const stub = window.matchMedia;
    vi.spyOn(window, 'matchMedia').mockImplementation((query) => ({
      ...stub(query), matches: query === MOBILE_QUERY && phone,
      addEventListener: (_type: string, listener: unknown) => { if (query === MOBILE_QUERY) changed = listener as () => void; },
    }));
    const { page } = await open(`/chat/${NEWEST.id}`);
    act(() => page().toggleSessionList());
    expect(page().sessionListOpen).toBe(true);
    expect(useChatStore.getState().mobileSidebarOpen).toBe(true);

    act(() => { phone = false; changed(); });

    expect(page().isMobile).toBe(false);
    expect(useChatStore.getState().mobileSidebarOpen).toBe(false);
  });

  it('does not load the chat again that is open with its messages', async () => {
    useChatStore.setState({
      activeSession: NEWEST.id, messages: [{ id: 1, role: 'user', blocks: [{ type: 'text', content: 'hello' }] }],
    });

    const { page } = await open(`/chat/${NEWEST.id}`);

    expect(ws.switchSession).not.toHaveBeenCalled();
    expect(page().messages).toHaveLength(1);
  });

  it('gives the title of the chat to the browser tab until the page goes', async () => {
    const { unmount } = await open(`/chat/${OLDER.id}`);
    expect(useTitleStore.getState().sessionTitle).toBe('tidy the date helpers');

    unmount();
    expect(useTitleStore.getState().sessionTitle).toBeNull();
  });
});

describe('a new chat', () => {
  it('has its own address, and the address takes the real id when the server creates it', async () => {
    const { page } = await open(`/chat/${NEWEST.id}`);
    await act(async () => { await page().handleCreateSession(); });
    const temporary = useChatStore.getState().virtualSession!.id;
    expect(address()).toBe(`/chat/${temporary}`);

    await act(async () => { await useChatStore.getState().ensureRealSession(); });
    await settled();

    expect(address()).toBe(`/chat/${REAL}`);
    expect(page().activeSession).toBe(REAL);
    // Each of the two addresses took the place of the one before it.
    goBack();
    expect(address()).toBe('/tasks');
  });

  it('leaves the address alone when another chat is on screen by then', async () => {
    await open(`/chat/${NEWEST.id}`);

    act(() => useChatStore.setState({ adoptedSession: { temporary: NEWEST.id, real: REAL } }));
    await settled();

    expect(address()).toBe(`/chat/${NEWEST.id}`);
  });
});

describe('a fork', () => {
  it('opens at its own address, and Back returns to its source', async () => {
    const { page } = await open(`/chat/${NEWEST.id}`);
    expect(page().canForkSession).toBe(true);

    await act(async () => { await page().handleFork(); });
    await settled();

    expect(mocks.calls.forkSession).toHaveBeenCalledWith(NEWEST.id, undefined);
    expect(address()).toBe('/chat/fork-1');
    expect(page().activeSession).toBe('fork-1');

    goBack();
    await settled();
    expect(address()).toBe(`/chat/${NEWEST.id}`);
    // A fork of the whole chat marks no message.
    expect(page().messageForks?.size ?? 0).toBe(0);
  });

  it('can leave from one message', async () => {
    const { page } = await open(`/chat/${NEWEST.id}`);

    act(() => page().handleForkMessage(12));
    await settled();

    expect(mocks.calls.forkSession).toHaveBeenCalledWith(NEWEST.id, '12');
    expect(address()).toBe('/chat/fork-1');

    goBack();
    await settled();
    // The source marks the message that the fork left from.
    expect(page().messageForks?.get('12')).toEqual([{ id: 'fork-1', title: 'Triage the inbox (fork)' }]);
  });

  it('stays with the chat when the server refuses it', async () => {
    const alert = vi.spyOn(window, 'alert').mockImplementation(() => {});
    mocks.calls.forkSession = vi.fn(async () => { throw new Error('409: {"detail":"no conversation yet"}'); });
    const { page } = await open(`/chat/${NEWEST.id}`);

    await act(async () => { await page().handleFork(); });

    expect(alert).toHaveBeenCalledWith('Could not fork this chat: no conversation yet');
    expect(address()).toBe(`/chat/${NEWEST.id}`);
  });

  it('does not exist for a chat that the server does not have yet', async () => {
    const { page } = await open(`/chat/${NEWEST.id}`);
    await act(async () => { await page().handleCreateSession(); });

    await act(async () => { await page().handleFork(); });

    expect(page().canForkSession).toBe(false);
    expect(mocks.calls.forkSession).not.toHaveBeenCalled();
  });
});

describe('a deleted chat', () => {
  it('gives the page and the address to the newest chat that is left', async () => {
    const { page } = await open(`/chat/${NEWEST.id}`);

    await act(async () => { await page().handleDeleteSession(NEWEST.id); });
    await settled();

    expect(mocks.calls.deleteSession).toHaveBeenCalledWith(NEWEST.id);
    expect(page().activeSession).toBe(OLDER.id);
    expect(address()).toBe(`/chat/${OLDER.id}`);
    // Back does not return to the address of the deleted chat.
    goBack();
    expect(address()).toBe('/tasks');
  });

  it('leaves the open chat alone when it is another one', async () => {
    const { page } = await open(`/chat/${NEWEST.id}`);

    await act(async () => { await page().handleDeleteSession(OLDER.id); });

    expect(mocks.calls.deleteSession).toHaveBeenCalledWith(OLDER.id);
    expect(page().sessions.map(s => s.id)).toEqual([NEWEST.id]);
    expect(page().activeSession).toBe(NEWEST.id);
    expect(address()).toBe(`/chat/${NEWEST.id}`);
  });

  it('is deleted by the shortcut only after a question', async () => {
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const { page } = await open(`/chat/${NEWEST.id}`);
    const press = () => fireEvent.keyDown(document, {
      key: 'Backspace', shiftKey: true, [isMac ? 'metaKey' : 'ctrlKey']: true,
    });

    press();
    expect(confirm).toHaveBeenCalledWith('Delete this conversation?');
    expect(mocks.calls.deleteSession).not.toHaveBeenCalled();

    confirm.mockReturnValue(true);
    press();
    await settled();
    expect(mocks.calls.deleteSession).toHaveBeenCalledWith(NEWEST.id);
    expect(page().activeSession).toBe(OLDER.id);
    expect(address()).toBe(`/chat/${OLDER.id}`);
    // Back does not return to the address of the deleted chat.
    goBack();
    expect(address()).toBe('/tasks');
  });

  describe('with the shortcut', () => {
    beforeEach(() => { vi.spyOn(window, 'confirm').mockReturnValue(true); });
    const press = () => fireEvent.keyDown(document, {
      key: 'Backspace', shiftKey: true, [isMac ? 'metaKey' : 'ctrlKey']: true,
    });

    it('puts no chat into an address that named none', async () => {
      const { page } = await open('/chat');
      expect(page().activeSession).toBe(NEWEST.id);

      press();
      await settled();
      expect(page().activeSession).toBe(OLDER.id);
      expect(address()).toBe('/chat');
    });

    it('does not put the last chat into the address again', async () => {
      stored = [NEWEST];
      await open('/chat');

      press();
      await settled();
      expect(mocks.calls.deleteSession).toHaveBeenCalledWith(NEWEST.id);
      expect(address()).toBe('/chat');
    });

    it('names no chat in the address after the last one', async () => {
      stored = [NEWEST];
      await open(`/chat/${NEWEST.id}`);

      press();
      await settled();
      expect(address()).toBe('/chat');
    });

    it('keeps the address when the server does not delete the chat', async () => {
      vi.spyOn(console, 'error').mockImplementation(() => {});
      vi.mocked(mocks.calls.deleteSession as () => Promise<object>).mockRejectedValue(new Error('500: no'));
      await open(`/chat/${NEWEST.id}`);

      press();
      await settled();
      expect(mocks.calls.deleteSession).toHaveBeenCalledWith(NEWEST.id);
      expect(address()).toBe(`/chat/${NEWEST.id}`);
    });

    it('leaves the person where they went while it ran', async () => {
      let done!: () => void;
      vi.mocked(mocks.calls.deleteSession as (id: string) => Promise<object>).mockImplementation(async (id) => {
        await new Promise<void>(resolve => { done = resolve; });
        stored = stored.filter(s => s.id !== id);
        return {};
      });
      await open(`/chat/${NEWEST.id}`);

      press();
      goBack();
      expect(address()).toBe('/tasks');
      await act(async () => { done(); });
      await settled();
      expect(address()).toBe('/tasks');
    });
  });
});

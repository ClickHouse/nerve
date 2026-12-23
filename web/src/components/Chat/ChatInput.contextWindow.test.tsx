import { act, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The composer's per-chat context window: how full the chat's context gets
 * before the conversation is compacted. It binds like the effort: a new
 * (virtual) chat keeps its pick in the store until the session is created,
 * so its first message already runs with it; an existing chat PATCHes its
 * own row. Only a backend that takes a size offers it, and it locks while
 * agents run, because a change restarts the runtime.
 */

vi.mock('../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../api/client')>()),
  api: new Proxy({} as Record<string, unknown>, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));
vi.mock('../../api/websocket', () => ({
  ws: {
    sendMessage: vi.fn(() => 'sent'), switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(),
    subscribeAgent: vi.fn(() => 'sent'), unsubscribeAgent: vi.fn(() => 'sent'), onOpen: vi.fn(() => () => {}),
    takePendingMessages: vi.fn(() => []),
  },
}));

const { api } = await import('../../api/client');
const { ApiError } = await import('../../api/hosted');
const { useAgentStore } = await import('../../stores/agentStore');
const { useChatStore } = await import('../../stores/chatStore');
const { FX_COMPLETED, FX_SESSION_ID, FX_WAVE, makeAgentStoreSeed } = await import('../../test/agentFixtures');
const { ChatInput } = await import('./ChatInput');

const VIRTUAL_ID = 'virtual-chat';
const NOW = '2026-11-05T12:00:00Z';

async function renderComposer() {
  const view = render(<ChatInput onSend={vi.fn()} onStop={vi.fn(async () => {})} isStreaming={false} />);
  await act(async () => {});
  return view;
}

const picker = () => screen.getByRole('combobox', { name: 'Context window' }) as HTMLSelectElement;
const noPicker = () => expect(screen.queryByRole('combobox', { name: 'Context window' })).toBeNull();
const option = (name: string) => within(picker()).getByRole('option', { name }) as HTMLOptionElement;

/** Point the active real chat at a session with `context_window` on its row. */
function realChat(context_window: number | null = null, extra: Record<string, unknown> = {}) {
  useChatStore.setState({
    activeSession: FX_SESSION_ID,
    virtualSession: null,
    sessions: [{
      id: FX_SESSION_ID, title: 'Wave', source: 'web', updated_at: NOW, backend: 'claude', model: 'model-a',
      context_window, ...extra,
    }],
  });
}

function newChat(extra: Record<string, unknown> = {}) {
  useChatStore.setState({
    virtualSession: { id: VIRTUAL_ID, title: '', source: 'web', status: 'created', updated_at: NOW, is_running: false },
    activeSession: VIRTUAL_ID, messages: [], sessions: [], ...extra,
  });
}

beforeEach(() => {
  vi.mocked(api.updateSession).mockReset();
  vi.mocked(api.updateSession).mockImplementation(async (id, data) => ({ id, ...data }));
  vi.mocked(api.createSession).mockReset();
  useChatStore.setState({
    drafts: {}, messages: [{ role: 'user', blocks: [{ type: 'text', content: 'go' }] }],
    archivedSessions: null, systemSessions: null, quoteDrafts: {},
    availableModels: [
      { id: 'model-a', provider: 'anthropic', backend: 'claude' },
      { id: 'model-x', provider: 'openai', backend: 'codex' },
    ],
    modelDefaults: { claude: 'model-a', codex: 'model-x' },
    // Claude takes a size, Codex takes none.
    backendOptions: [
      { id: 'claude', label: 'Claude', model: 'model-a', context_window: true },
      { id: 'codex', label: 'Codex', model: 'model-x', context_window: false },
    ],
    backendDefault: 'claude', newChatBackend: null,
    newChatModels: {}, newChatEffort: null, newChatReviewLoop: null,
    contextWindowDefault: null, newChatContextWindow: null,
    effortDefault: null, effortLevels: {},
    loadModels: vi.fn(async () => {}),
  });
  realChat();
  // A finished agent only: nothing is live.
  useAgentStore.setState(makeAgentStoreSeed([FX_COMPLETED]));
});

describe('ChatInput context window', () => {
  it('starts on the default and offers the sizes', async () => {
    await renderComposer();
    expect(picker()).toBeEnabled();
    expect(picker()).toHaveValue('');
    expect(option('Default context').selected).toBe(true);
    expect(within(picker()).getAllByRole('option').map(o => o.textContent)).toEqual([
      'Default context', '200K context', '400K context', '600K context', '800K context', '1M context',
    ]);
    expect(picker()).toHaveAttribute(
      'title',
      'Context window for this chat: how full its context gets before the conversation is compacted (other chats keep theirs)',
    );
  });

  it('leaves a chat that exists to the popover of the header on a phone', async () => {
    // Below the md breakpoint the choice of a chat that exists is not shown:
    // its row of controls stays on one line. A new chat keeps it.
    await renderComposer();
    expect(picker()).toHaveClass('hidden', 'md:block');
  });

  it('names the configured default', async () => {
    useChatStore.setState({ contextWindowDefault: 800_000 });
    await renderComposer();
    expect(option('Default context (800K)').selected).toBe(true);
  });

  it("keeps a new chat's pick in the store, and sends it when the session is created", async () => {
    const user = userEvent.setup();
    newChat();
    await renderComposer();

    expect(picker()).not.toHaveClass('hidden');
    await user.selectOptions(picker(), '600K context');
    expect(useChatStore.getState().newChatContextWindow).toBe(600_000);
    expect(picker()).toHaveValue('600000');
    expect(api.updateSession).not.toHaveBeenCalled();

    vi.mocked(api.createSession).mockResolvedValueOnce({
      id: 'real-1', title: 'New chat', source: 'web', backend: 'claude', context_window: 600_000,
    });
    await act(async () => { await useChatStore.getState().ensureRealSession(); });

    expect(vi.mocked(api.createSession).mock.calls[0][7]).toBe(600_000);
    // The chat is a session now, and shows the size of its row.
    expect(useChatStore.getState().activeSession).toBe('real-1');
    expect(picker()).toHaveValue('600000');
  });

  it("goes back to the default in a new chat", async () => {
    const user = userEvent.setup();
    newChat({ newChatContextWindow: 1_000_000 });
    await renderComposer();
    expect(picker()).toHaveValue('1000000');

    await user.selectOptions(picker(), 'Default context');
    expect(useChatStore.getState().newChatContextWindow).toBeNull();
  });

  it('offers no size in a new chat on a backend that takes none', async () => {
    newChat({ newChatBackend: 'codex', newChatContextWindow: 600_000 });
    await renderComposer();
    noPicker();
  });

  it("PATCHes an existing chat's own row", async () => {
    const user = userEvent.setup();
    await renderComposer();

    await user.selectOptions(picker(), '1M context');
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, { context_window: 1_000_000 });
    expect(useChatStore.getState().sessions[0].context_window).toBe(1_000_000);
    expect(picker()).toHaveValue('1000000');

    await user.selectOptions(picker(), 'Default context');
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, { context_window: null });
    expect(useChatStore.getState().sessions[0].context_window).toBeNull();
    expect(useChatStore.getState().newChatContextWindow).toBeNull();
  });

  it('keeps the size and says why when the server refuses the change', async () => {
    const user = userEvent.setup();
    realChat(400_000);
    vi.mocked(api.updateSession).mockRejectedValue(new ApiError(409, JSON.stringify({
      detail: { code: 'live_background_agents', message: '2 background agent(s) are still running.', live: 2 },
    })));
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    await renderComposer();

    await user.selectOptions(picker(), '1M context');

    expect(picker()).toHaveValue('400000');
    expect(useChatStore.getState().messages.at(-1)?.blocks[0])
      .toMatchObject({ content: 'Error: 2 background agent(s) are still running.' });
    error.mockRestore();
  });

  it('keeps a size that is not one of the offered sizes', async () => {
    realChat(300_000);
    await renderComposer();
    expect(option('300K context').selected).toBe(true);
    expect(within(picker()).getAllByRole('option')).toHaveLength(7);
  });

  it('locks while agents run', async () => {
    useAgentStore.setState(makeAgentStoreSeed(FX_WAVE));
    await renderComposer();
    expect(picker()).toBeDisabled();
    expect(picker()).toHaveAttribute(
      'title', 'Changing the context window restarts the runtime and would stop 5 running agents',
    );
  });

  it('offers no size where the backend takes none', async () => {
    realChat(null, { backend: 'codex', model: 'model-x' });
    await renderComposer();
    noPicker();
  });

  it("offers no size in the session of a cron job, which follows its job", async () => {
    realChat(null, { source: 'cron' });
    await renderComposer();
    noPicker();
  });

  it('offers no size for a session whose row no loaded list has', async () => {
    // A link to a cron session while the System group is closed, or to an
    // older chat: its size is not known here, and the header's popover reads it.
    useChatStore.setState({ activeSession: 'cron:nightly:20261105-120000', virtualSession: null, sessions: [] });
    await renderComposer();
    noPicker();
    expect(screen.getByRole('combobox', { name: 'Effort' })).toBeInTheDocument();
  });
});

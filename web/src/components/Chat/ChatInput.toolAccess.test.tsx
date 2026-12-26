import { ClickUIProvider } from '@clickhouse/click-ui';
import { act, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ToolAccess } from '../../types/chat';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/** The composer's per-chat choice of MCP servers and tools. */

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
const { useCronStore } = await import('../../stores/cronStore');
const { FX_COMPLETED, FX_SESSION_ID, FX_WAVE, makeAgentStoreSeed } = await import('../../test/agentFixtures');
const { ChatInput } = await import('./ChatInput');

const VIRTUAL_ID = 'virtual-chat';
const NOW = '2026-11-05T12:00:00Z';

async function renderComposer() {
  const view = render(
    <ClickUIProvider theme="dark" persistTheme={false}>
      <ChatInput onSend={vi.fn()} onStop={vi.fn(async () => {})} isStreaming={false} />
    </ClickUIProvider>,
  );
  await act(async () => {});
  return view;
}

/** Point the active real chat at a session with `tool_access` on its row. */
function realChat(tool_access: ToolAccess | null = null, extra: Record<string, unknown> = {}) {
  useChatStore.setState({
    activeSession: FX_SESSION_ID,
    virtualSession: null,
    sessions: [{
      id: FX_SESSION_ID, title: 'Wave', source: 'web', updated_at: NOW, backend: 'claude', model: 'model-a',
      tool_access, ...extra,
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
  vi.mocked(api.listCronMcpServers).mockResolvedValue({ servers: [{ name: 'chrome', type: 'http' }, { name: 'mail', type: 'stdio' }] });
  vi.mocked(api.listCronMcpServerTools).mockResolvedValue({ tools: [
    { name: 'browser_click', description: 'Perform click on a web page' },
    { name: 'browser_run_code_unsafe', description: 'Run a Playwright code snippet. Unsafe.' },
  ], error: null });
  useCronStore.setState({ serverTools: {} });
  vi.mocked(api.listCronTools).mockResolvedValue({ tools: [
    { name: 'Read', source: 'built-in', description: 'Reads files.' },
    { name: 'notify', source: 'nerve', description: 'Send an async notification to the user.' },
  ] });
  useChatStore.setState({
    drafts: {}, messages: [{ role: 'user', blocks: [{ type: 'text', content: 'go' }] }],
    archivedSessions: null, systemSessions: null, quoteDrafts: {},
    availableModels: [
      { id: 'model-a', provider: 'anthropic', backend: 'claude' },
      { id: 'model-x', provider: 'openai', backend: 'codex' },
    ],
    modelDefaults: { claude: 'model-a', codex: 'model-x' },
    backendOptions: [
      { id: 'claude', label: 'Claude', model: 'model-a', tool_limit: true },
      { id: 'codex', label: 'Codex', model: 'model-x', tool_limit: false },
    ],
    backendDefault: 'claude', newChatBackend: null,
    newChatModels: {}, newChatEffort: null, newChatReviewLoop: null,
    contextWindowDefault: null, newChatToolAccess: null,
    effortDefault: null, effortLevels: {},
    loadModels: vi.fn(async () => {}),
  });
  realChat();
  // A finished agent only: nothing is live.
  useAgentStore.setState(makeAgentStoreSeed([FX_COMPLETED]));
});

const button = () => screen.getByRole('button', { name: 'Tools of this chat' });
const toggle = (name: RegExp | string) => screen.findByRole('switch', { name });

describe('ChatInput tool access', () => {
  it('limits a new chat before its first message', async () => {
    const user = userEvent.setup();
    newChat();
    await renderComposer();
    await user.click(button());
    await user.click(await toggle('chrome'));
    await user.click(await toggle(/Strict/));
    expect(useChatStore.getState().newChatToolAccess).toEqual({ mcp_exclude: ['chrome'], tools_only: [] });
    expect(screen.getByText(/its MCP servers and nothing else\./)).toBeInTheDocument();
    expect(api.updateSession).not.toHaveBeenCalled();

    vi.mocked(api.createSession).mockResolvedValueOnce({ id: 'real-1', title: 'New chat', source: 'web', backend: 'claude' });
    await act(async () => { await useChatStore.getState().ensureRealSession(); });
    expect(vi.mocked(api.createSession).mock.calls[0][8]).toEqual({ mcp_exclude: ['chrome'], tools_only: [] });
    expect(useChatStore.getState().newChatToolAccess).toBeNull();
  });

  it("PATCHes an existing chat's own row, and lifts the last limit with null", async () => {
    const user = userEvent.setup();
    realChat({ mcp_only: ['mail'] });
    await renderComposer();
    await user.click(button());
    expect(await toggle('mail')).toBeChecked();
    expect(await toggle('chrome')).not.toBeChecked();

    await user.click(await toggle(/Strict/));
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, { tool_access: { mcp_only: ['mail'], tools_only: [] } });
    await user.click(await toggle(/Strict/));
    await user.click(await toggle('chrome'));
    await user.selectOptions(screen.getByLabelText('Servers added later'), 'On');
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, { tool_access: null });
  });

  it('adds a tool to a strict chat from the search field, and takes it off', async () => {
    const user = userEvent.setup();
    realChat({ tools_only: [] });
    await renderComposer();
    await user.click(button());
    const field = await screen.findByRole('combobox', { name: 'Add a tool' });
    await vi.waitFor(() => expect(field).not.toBeDisabled());
    await user.type(field, 'read');
    await user.click(within(screen.getByRole('listbox')).getByRole('option', { name: /Read/ }));
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, { tool_access: { tools_only: ['Read'] } });

    await user.click(await screen.findByRole('button', { name: 'Remove Read' }));
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, { tool_access: { tools_only: [] } });
  });

  it('keeps the tools of a server that are off when the servers or the strict list change', async () => {
    const user = userEvent.setup();
    const off = { chrome: ['browser_run_code_unsafe'] };
    realChat({ mcp_tools_exclude: off });
    await renderComposer();
    await user.click(button());
    expect(await screen.findByRole('button', { name: 'Tools of chrome' })).toHaveTextContent('1 off');
    await user.click(await toggle('mail'));
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, {
      tool_access: { mcp_exclude: ['mail'], mcp_tools_exclude: off },
    });
    await user.click(await toggle(/Strict/));
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, {
      tool_access: { mcp_exclude: ['mail'], tools_only: [], mcp_tools_exclude: off },
    });
  });

  it('turns off a tool of a server and keeps the servers and the strict list', async () => {
    const user = userEvent.setup();
    realChat({ mcp_only: ['chrome'], tools_only: ['Read'] });
    await renderComposer();
    await user.click(button());
    // A server that is off has no tools to turn off.
    expect(screen.queryByRole('button', { name: 'Tools of mail' })).toBeNull();
    await user.click(await screen.findByRole('button', { name: 'Tools of chrome' }));
    const field = await screen.findByRole('combobox', { name: 'Turn off a tool of chrome' });
    await vi.waitFor(() => expect(field).not.toBeDisabled());
    await user.type(field, 'unsafe');
    await user.click(within(screen.getByRole('listbox')).getByRole('option', { name: /browser_run_code_unsafe/ }));
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, {
      tool_access: { mcp_only: ['chrome'], tools_only: ['Read'], mcp_tools_exclude: { chrome: ['browser_run_code_unsafe'] } },
    });

    await user.click(await screen.findByRole('button', { name: 'Remove browser_run_code_unsafe' }));
    expect(api.updateSession).toHaveBeenLastCalledWith(FX_SESSION_ID, {
      tool_access: { mcp_only: ['chrome'], tools_only: ['Read'] },
    });
  });

  it('says why the server refused a change', async () => {
    const user = userEvent.setup();
    vi.mocked(api.updateSession).mockRejectedValue(new ApiError(400, JSON.stringify({ detail: 'No such thing.' })));
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    await renderComposer();
    await user.click(button());
    await user.click(await toggle(/Strict/));
    expect(await screen.findByRole('alert')).toHaveTextContent('No such thing.');
    expect(await toggle(/Strict/)).not.toBeChecked();
    error.mockRestore();
  });

  it('offers no strict mode on a backend without it, but lifts one', async () => {
    const user = userEvent.setup();
    newChat({ newChatBackend: 'codex' });
    await renderComposer();
    await user.click(button());
    expect(await toggle(/Strict/)).toBeDisabled();
    act(() => useChatStore.setState({ newChatToolAccess: { tools_only: [] } }));
    expect(await toggle(/Strict/)).toBeEnabled();
  });

  it('locks while agents run', async () => {
    useAgentStore.setState(makeAgentStoreSeed(FX_WAVE));
    await renderComposer();
    expect(button()).toBeDisabled();
  });

  it('is not there in the session of a cron job, which follows its job', async () => {
    realChat({ mcp_only: ['mail'] }, { source: 'cron' });
    await renderComposer();
    expect(screen.queryByRole('button', { name: 'Tools of this chat' })).toBeNull();
  });
});

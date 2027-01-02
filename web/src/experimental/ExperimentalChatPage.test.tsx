import { act, fireEvent, render as renderAlone, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ReactElement } from 'react';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The chat page of the experimental UI: its top bar, its menu, and the
 * states that it shares with `ChatPage`.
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

const { useHostedStore } = await import('../api/hosted');
const { AppMessageView } = await import('../components/Chat/view/AppMessageView');
const { ExperimentalChat } = await import('../components/Layout/ExperimentalChat');
const { resetWidgetChats } = await import('../components/Chat/widgets/storage');
const { resetArtifactConfig, useArtifactStore } = await import('../stores/artifactStore');
const { useActorStore } = await import('../stores/actorStore');
const { useAgentStore } = await import('../stores/agentStore');
const { AGENTS_PANEL_ID, useChatStore } = await import('../stores/chatStore');
const { resetMcpAppsConfig } = await import('../stores/mcpAppsStore');
const { FX_SESSION_ID, FX_WAVE, makeSnapshot } = await import('../test/agentFixtures');
const { ExperimentalChatPage } = await import('./ExperimentalChatPage');

const ID = FX_SESSION_ID;
const ANSWER = 'The launch is on Monday.';
const VIEWER_URL = 'https://artifacts.example.test/t/1/a/2';

let row: Record<string, unknown>;
let messages: unknown[];

beforeEach(() => {
  row = {
    id: ID, title: 'Plan the launch', source: 'web', updated_at: '2026-08-05T02:00:00Z',
    backend: 'claude', model: 'claude-opus-4-8', sdk_session_id: 'native-1',
  };
  messages = [
    { id: 1, role: 'user', content: 'When is the launch?', created_at: '2026-08-05T02:00:00Z' },
    { id: 2, role: 'assistant', content: ANSWER, blocks: [{ type: 'text', content: ANSWER }], created_at: '2026-08-05T02:00:01Z' },
  ];
  for (const key of Object.keys(mocks.calls)) delete mocks.calls[key];
  Object.assign(mocks.calls, {
    listSessions: vi.fn(async () => ({ sessions: [row], archived_count: 0, system_count: 0, has_more: false, next_offset: 1 })),
    getMessages: vi.fn(async () => ({ messages })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
    listActors: vi.fn(async () => ({ actors: [] })),
    listTaskStatuses: vi.fn(async () => ({ statuses: [] })),
    getObservabilityStatus: vi.fn(async () => ({ langfuse: { enabled: false, host: null, project_id: null } })),
    listChatShares: vi.fn(async () => ({ shares: [] })),
    getMcpAppsConfig: vi.fn(async () => ({ enabled: true })),
    getWidgetStates: vi.fn(async () => ({ widgets: [], limits: {} })),
  });
  useAgentStore.getState().reset(null);
  useChatStore.setState({
    sessions: [], activeSession: '', missingSession: null, messages: [], virtualSession: null, drafts: {},
    panels: [], activePanelId: null, panelVisible: false, isStreaming: false, streamingBlocks: [],
    agentStatus: { state: 'idle' }, servingModel: null, backendStatus: null, contextUsage: null, historyExpired: false,
    sessionTasks: null, sessionTasksFailed: false,
    backendOptions: [{ id: 'claude', available: true, can_fork: true }] as never,
    loadModels: vi.fn(async () => {}),
  });
  resetMcpAppsConfig();
  resetWidgetChats();
});

afterEach(() => {
  resetArtifactConfig();
  useHostedStore.setState({ mode: 'local' });
  useActorStore.setState({ actors: {} });
  window.history.pushState({}, '', '/');
});

function Address() {
  return <output aria-label="Address">{useLocation().pathname}</output>;
}
const address = () => screen.getByLabelText('Address').textContent;

const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

async function open(path = `/chat/${ID}`) {
  window.history.pushState({}, '', path);
  render(
    <MemoryRouter initialEntries={[path]}>
      <Routes><Route path="/chat/:sessionId?" element={<ExperimentalChat ready Page={ExperimentalChatPage} />} /></Routes>
      <Address />
    </MemoryRouter>,
  );
  await waitFor(() => expect(useChatStore.getState().loading).toBe(false));
  await act(async () => {});
}

const bar = () => within(screen.getByRole('banner'));
const menuButton = () => bar().queryByRole('button', { name: 'Chat menu' });
async function openMenu() {
  await userEvent.click(menuButton()!);
}
const event = (message: Record<string, unknown>) => act(() => {
  useChatStore.getState().handleWSMessage({ session_id: ID, ...message } as never);
});

describe('the name of the chat in the top bar', () => {
  it('stands with the model while nothing happens', async () => {
    await open();
    expect(bar().getByRole('heading', { name: 'Plan the launch' })).toBeInTheDocument();
    expect(bar().getByText('Opus 4.8')).toBeInTheDocument();
  });

  it('stands with the status of a running turn', async () => {
    await open();
    event({ type: 'thinking', content: 'Hm.' });
    expect(await bar().findByText('Thinking...')).toBeInTheDocument();
    event({ type: 'tool_use', tool: 'Bash', input: { command: 'ls' }, tool_use_id: 't1' });
    expect(await bar().findByText('Using Bash...')).toBeInTheDocument();
  });

  it('says that another model answers, beside the status', async () => {
    await open();
    event({ type: 'session_status', is_running: false, serving_model: 'claude-sonnet-4-5' });
    event({ type: 'thinking', content: 'Hm.' });
    expect(await bar().findByText('Thinking...')).toBeInTheDocument();
    expect(bar().getByText('Sonnet 4.5 answers')).toBeInTheDocument();
  });

  it('says that a review loop needs a decision', async () => {
    row.review_loop = { id: 'rl-1', status: 'awaiting_user', iteration: 2, max_iterations: 5, failure_reason: 'no_progress' };
    await open();
    expect(bar().getByText('2/5: needs a decision')).toBeInTheDocument();
  });
});

describe('the lists of the chat in the top bar', () => {
  it('are not there without files, tasks and agents', async () => {
    await open();
    for (const name of [/^Files/, /^Tasks/, /^Agents/]) expect(bar().queryByRole('button', { name })).toBeNull();
  });

  it('open and close their list in the side panel', async () => {
    mocks.calls.getModifiedFiles = vi.fn(async () => ({
      files: [
        { path: '/work/a.ts', short_path: 'a.ts', status: 'modified', stats: { additions: 1, deletions: 0 }, created_at: '' },
        { path: '/work/b.ts', short_path: 'b.ts', status: 'created', stats: { additions: 1, deletions: 0 }, created_at: '' },
      ],
      summary: { total_files: 2 },
    }));
    mocks.calls.getSessionTasks = vi.fn(async () => ({ tasks: [{ id: 't1', title: 'Write the post', status: 'pending', relations: [] }] }));
    await open();
    event({ type: 'session_status', is_running: false, agents: makeSnapshot(FX_WAVE) });

    const files = await screen.findByRole('button', { name: 'Files, 2' });
    const tasks = screen.getByRole('button', { name: 'Tasks, 1' });
    const agents = screen.getByRole('button', { name: `Agents, ${FX_WAVE.length}` });
    for (const button of [files, tasks, agents]) expect(button).toHaveAttribute('aria-pressed', 'false');

    await userEvent.click(files);
    expect(files).toHaveAttribute('aria-pressed', 'true');

    await userEvent.click(agents);
    expect(useChatStore.getState()).toMatchObject({ panelVisible: true, activePanelId: AGENTS_PANEL_ID });
    expect(files).toHaveAttribute('aria-pressed', 'false');
    expect(agents).toHaveAttribute('aria-pressed', 'true');
    expect(await screen.findByRole('list', { name: 'Agents' })).toBeInTheDocument();

    await userEvent.click(agents);
    expect(useChatStore.getState().panelVisible).toBe(false);
    expect(agents).toHaveAttribute('aria-pressed', 'false');
  });
});

describe('the menu of the chat', () => {
  it('names the model, the backend and the effort', async () => {
    row.effort = 'high';
    await open();
    expect(menuButton()).toHaveAttribute('aria-expanded', 'false');
    await openMenu();
    expect(menuButton()).toHaveAttribute('aria-expanded', 'true');
    const facts = screen.getByRole('button', { name: 'Fork this chat' }).parentElement!;
    expect(within(facts).getByText('Model').nextSibling).toHaveTextContent('Opus 4.8');
    expect(within(facts).getByText('Effort').nextSibling).toHaveTextContent('high');
    expect(within(facts).getByText('Backend').nextSibling).toHaveTextContent('Claude');
    expect(within(facts).queryByText('Started by')).toBeNull();
  });

  it('names the person who started the chat, the model in place of its own, the review loop and the Codex limit', async () => {
    Object.assign(row, {
      created_by_actor_id: 'actor-2',
      review_loop: { id: 'rl-1', status: 'failed', iteration: 5, max_iterations: 5, failure_reason: 'max_iterations' },
    });
    useActorStore.setState({ actors: { 'actor-2': { id: 'actor-2', kind: 'human', display_name: 'Ben' } } as never });
    await open();
    event({ type: 'session_status', is_running: false, serving_model: 'claude-sonnet-4-5' });
    event({ type: 'backend_status', subtype: 'codex_rate_limits', data: { rateLimits: { primary: { usedPercent: 42 } } } });
    await openMenu();
    const value = (name: string) => screen.getByText(name, { selector: 'dt' }).nextSibling;
    expect(value('Started by')).toHaveTextContent('Ben');
    expect(value('Model')).toHaveTextContent('Sonnet 4.5 in place of Opus 4.8');
    expect(value('Review loop')).toHaveTextContent('5/5: failed (max iterations)');
    expect(value('Codex limit')).toHaveTextContent('42% used');
  });

  it('forks the chat and opens the fork', async () => {
    mocks.calls.forkSession = vi.fn(async () => ({ id: 'fork-1', title: 'Plan the launch (fork)' }));
    await open();
    await openMenu();
    await userEvent.click(screen.getByRole('button', { name: 'Fork this chat' }));
    expect(mocks.calls.forkSession).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(address()).toBe('/chat/fork-1'));
    expect(screen.queryByRole('button', { name: 'Fork this chat' })).toBeNull();
  });

  it('shares the chat, and gives the focus back to the menu button', async () => {
    useHostedStore.setState({ mode: 'external' });
    useArtifactStore.setState({ publish: true, viewerOrigin: null });
    mocks.calls.prepareChatShare = vi.fn(async () => ({
      title: 'Plan the launch', existing: null, counts: { messages: 2, images: 0, pictures: 0, tool_calls: 0 },
      left_out: { files: 0, images: 0, widgets: 0 }, names: [], warnings: [], pictures: [],
      limits: { max_pictures: 200, max_picture_bytes: 1, max_picture_total_bytes: 1 },
    }));
    await open();
    await openMenu();
    expect(screen.queryByRole('link', { name: 'Open the shared chat' })).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Share this chat' }));
    expect(await screen.findByRole('dialog', { name: 'Share chat' })).toBeInTheDocument();
    expect(mocks.calls.prepareChatShare).toHaveBeenCalledWith(ID, null);
    await userEvent.keyboard('{Escape}');
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    expect(menuButton()).toHaveFocus();
  });

  it('links to the shared chat and offers a new version of it', async () => {
    useHostedStore.setState({ mode: 'external' });
    useArtifactStore.setState({ publish: true, viewerOrigin: null });
    mocks.calls.listChatShares = vi.fn(async () => ({
      shares: [{
        message_id: null, artifact_id: 'art-1', version: 3, viewer_url: VIEWER_URL, title: 'Plan the launch',
        updated_at: '2026-08-05T03:00:00Z',
      }],
    }));
    await open();
    await openMenu();
    expect(await screen.findByRole('button', { name: 'Update share' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Open the shared chat' })).toHaveAttribute('href', VIEWER_URL);
    expect(screen.getByText('version 3')).toBeInTheDocument();
  });

  it('turns the tracing of the chat on, and then links to the traces', async () => {
    row.langfuse_trace = false;
    mocks.calls.getObservabilityStatus = vi.fn(async () => ({
      langfuse: { enabled: true, host: 'https://lf.example', project_id: 'proj-1', mode: 'opt_in' },
    }));
    mocks.calls.updateSession = vi.fn(async () => ({ langfuse_trace: true }));
    await open();
    await openMenu();
    const tracing = await screen.findByRole('switch', { name: 'Langfuse tracing' });
    expect(screen.queryByRole('link', { name: 'Open the traces' })).toBeNull();
    await userEvent.click(tracing);
    expect(mocks.calls.updateSession).toHaveBeenCalledWith(ID, { langfuse_trace: true });
    expect(tracing).toBeChecked();
    expect(screen.getByRole('link', { name: 'Open the traces' }))
      .toHaveAttribute('href', `https://lf.example/project/proj-1/sessions/${ID}`);
  });

  it('closes on Escape without stopping the turn, and on a press outside', async () => {
    await open();
    await openMenu();
    const reachedThePage = vi.fn();
    document.addEventListener('keydown', reachedThePage);
    await userEvent.keyboard('{Escape}');
    document.removeEventListener('keydown', reachedThePage);
    expect(menuButton()).toHaveAttribute('aria-expanded', 'false');
    expect(menuButton()).toHaveFocus();
    expect(reachedThePage).not.toHaveBeenCalled();

    await openMenu();
    fireEvent.mouseDown(screen.getByText(ANSWER));
    expect(menuButton()).toHaveAttribute('aria-expanded', 'false');
  });
});

describe('the states of the page', () => {
  it('a new chat has no actions yet, only what will answer', async () => {
    (row as { id: string }).id = 'other';
    mocks.calls.listSessions = vi.fn(async () => ({ sessions: [], archived_count: 0, system_count: 0, has_more: false, next_offset: 0 }));
    await open('/chat');
    await act(async () => { await useChatStore.getState().createSession(); });
    expect(bar().getByRole('heading', { name: 'New chat' })).toBeInTheDocument();
    await openMenu();
    expect(screen.queryByRole('button', { name: 'Fork this chat' })).toBeNull();
    expect(screen.getByText('Backend', { selector: 'dt' }).nextSibling).toHaveTextContent('Claude');
  });

  it('a chat that does not exist says so and has no menu', async () => {
    mocks.calls.listSessions = vi.fn(async () => ({ sessions: [], archived_count: 0, system_count: 0, has_more: false, next_offset: 0 }));
    mocks.calls.getMessages = vi.fn(async () => ({ messages: [] }));
    await open('/chat/gone1234');
    event({ type: 'session_not_found', session_id: 'gone1234' });
    expect(bar().getByRole('heading', { name: 'Session not found' })).toBeInTheDocument();
    expect(screen.getByText('This session does not exist')).toBeInTheDocument();
    expect(menuButton()).toBeNull();
  });

  it('tells a widget of an answer which chat it is in', async () => {
    const widget = 'Here it is.\n\n```widget\n<button id="more">Count</button>\n```\n';
    messages = [{ id: 2, role: 'assistant', content: widget, blocks: [{ type: 'text', content: widget }], created_at: '2026-08-05T02:00:01Z' }];
    await open();
    await waitFor(() => expect(document.querySelector('[data-widget]')).not.toBeNull());
    await waitFor(() => expect(mocks.calls.getWidgetStates).toHaveBeenCalled());
    const asked = (mocks.calls.getWidgetStates as ReturnType<typeof vi.fn>).mock.calls.map(([chat]) => chat);
    expect(new Set(asked)).toEqual(new Set([ID]));
  });
});

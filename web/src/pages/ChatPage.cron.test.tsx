import { ClickUIProvider } from '@clickhouse/click-ui';
import { render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The chat of a cron run: the bar with the job and its runs stands above the
 * transcript and replaces the origin line, and the job's prompt is folded.
 * Another chat has neither.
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
const { useCronBoardStore } = await import('../stores/cronBoardStore');
const { ChatPage } = await import('./ChatPage');
const { AppMessageView } = await import('../components/Chat/view/AppMessageView');

const RUN = 'cron:digest:20300101-080000-0a1b2c3d';
const WEB = 'a1b2c3d4';
const PROMPT = 'Collect the reports of the day. '.repeat(40).trim();
const sessions = [
  {
    id: RUN, title: 'Cron: digest', source: 'cron', updated_at: '2030-01-01T08:01:00Z', backend: 'claude',
    trigger: 'cron', origin_label: 'Started by cron job digest', origin_detail: { cron_job: 'digest' },
  },
  { id: WEB, title: 'Plan the week', source: 'web', updated_at: '2030-01-01T07:00:00Z', backend: 'claude' },
];

beforeEach(() => {
  vi.clearAllMocks();
  Object.assign(mocks.calls, {
    listSessions: vi.fn(async () => ({
      sessions, archived_count: 0, system_count: 0, has_more: false, next_offset: 2,
    })),
    getMessages: vi.fn(async () => ({
      messages: [
        { id: 1, role: 'user', content: PROMPT, created_at: '2030-01-01T08:00:00Z' },
        { id: 2, role: 'assistant', content: 'Two reports sent.', blocks: [{ type: 'text', content: 'Two reports sent.' }], created_at: '2030-01-01T08:01:00Z' },
      ],
    })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    listActors: vi.fn(async () => ({ actors: [] })),
    listTaskStatuses: vi.fn(async () => ({ statuses: [] })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
    listCronJobs: vi.fn(async () => ({
      jobs: [{
        id: 'digest', type: 'cron', kind: 'agent', schedule: '2h', description: '', enabled: true,
        prompt_file: 'prompts/digest.md', next_run: null, last_run: null, last_finished: null, failures: 0,
        stats_7d: { runs: 1, success: 1, error: 0, missed: 0 },
      }],
    })),
    getCronLogs: vi.fn(async () => ({
      logs: [{
        id: 7, job_id: 'digest', started_at: '2030-01-01 08:00:00', finished_at: '2030-01-01T08:01:00+00:00',
        status: 'success', output: null, error: null, session_id: RUN, summary: 'Two reports sent',
        session_cost_usd: 0.4,
      }],
      total: 1, empty: 0,
    })),
  });
  useChatStore.setState({
    sessions: [], activeSession: '', missingSession: null, messages: [], virtualSession: null, drafts: {},
    panels: [], activePanelId: null, panelVisible: false,
    sessionTasks: null, sessionTasksFailed: false,
    loadModels: vi.fn(async () => {}),
  });
  useCronBoardStore.setState({ jobs: [], loaded: false, chats: {}, busy: null, error: null });
});

async function open(sessionId: string) {
  // The messages take the app's environment, and the session list its tooltips, from their providers.
  render(
    <ClickUIProvider theme="dark" persistTheme={false}>
      <AppMessageView>
        <MemoryRouter initialEntries={[`/chat/${encodeURIComponent(sessionId)}`]}>
          <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
        </MemoryRouter>
      </AppMessageView>
    </ClickUIProvider>,
  );
  await waitFor(() => expect(ws.switchSession).toHaveBeenCalledWith(sessionId));
  await waitFor(() => expect(useChatStore.getState().loading).toBe(false));
  await screen.findByText('Two reports sent.');
}

describe('the chat of a cron run', () => {
  it('has the bar of its job above the transcript, in place of the origin line', async () => {
    await open(RUN);

    const bar = await screen.findByTestId('cron-run-bar');
    await waitFor(() => expect(bar).toHaveTextContent('Succeeded'));
    expect(bar).toHaveTextContent('Every 2h');
    expect(mocks.calls.getCronLogs).toHaveBeenCalledWith('digest', 60);
    expect(screen.queryByTestId('session-origin')).toBeNull();
  });

  it('folds the prompt of the job under the name of its file', async () => {
    await open(RUN);

    expect(await screen.findByRole('button', { name: 'Job prompt · prompts/digest.md · 240 words' }))
      .toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByText(PROMPT)).toBeNull();
  });

  it('is told by the id of the session when no list has its row', async () => {
    (mocks.calls.listSessions as ReturnType<typeof vi.fn>).mockResolvedValue({
      sessions: [sessions[1]], archived_count: 0, system_count: 1, has_more: false, next_offset: 1,
    });

    await open(RUN);

    expect(await screen.findByTestId('cron-run-bar')).toBeInTheDocument();
  });
});

describe('another chat', () => {
  it('has no bar and shows a long message whole', async () => {
    await open(WEB);

    expect(screen.queryByTestId('cron-run-bar')).toBeNull();
    expect(screen.queryByTestId('folded-prompt')).toBeNull();
    expect(screen.getByText(PROMPT)).toBeInTheDocument();
  });
});

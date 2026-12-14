import { render as renderAlone, screen, waitFor, within } from '@testing-library/react';
import type { ReactElement } from 'react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ChatShare } from '../types/chatShares';

/**
 * The share actions of a chat: Share chat / Update share in the header,
 * Share this answer in the toolbar of an answer, and the "Shared" markers.
 * They exist only in hosted mode with `artifacts.publish`.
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
const { useHostedStore } = await import('../api/hosted');
const { useArtifactStore, resetArtifactConfig } = await import('../stores/artifactStore');
const { ChatPage } = await import('./ChatPage');
const { AppMessageView } = await import('../components/Chat/view/AppMessageView');

// The message components take the environment of the app from its provider.
const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

const SESSION_ID = 'a1b2c3d4';
const VIEWER = 'https://artifacts.example.test/t/0b9d6c1e-5c3f-4e43-9f0a-1d2c3b4a5f60/a';
const ANSWER = 'The launch is on Monday.';
const session = {
  id: SESSION_ID, title: 'Plan the launch', source: 'web', updated_at: '2026-08-05T02:00:00Z', backend: 'claude',
  sdk_session_id: 'native-1',
};

function share(messageId: number | null, version: number, artifact: string): ChatShare {
  return {
    message_id: messageId, artifact_id: artifact, version, viewer_url: `${VIEWER}/${artifact}`,
    title: messageId === null ? 'Plan the launch' : 'The launch day', updated_at: '2026-08-05T03:00:00Z',
  };
}

const CHAT_ARTIFACT = '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d';
const ANSWER_ARTIFACT = '1f2e3d4c-5b6a-4978-8a9b-0c1d2e3f4a5b';

let shares: ChatShare[];

beforeEach(() => {
  shares = [];
  for (const key of Object.keys(mocks.calls)) delete mocks.calls[key];
  Object.assign(mocks.calls, {
    listSessions: vi.fn(async () => ({
      sessions: [session], archived_count: 0, system_count: 0, has_more: false, next_offset: 1,
    })),
    getMessages: vi.fn(async () => ({
      messages: [
        { id: 1, role: 'user', content: 'When is the launch?', created_at: '2026-08-05T02:00:00Z' },
        { id: 2, role: 'assistant', content: ANSWER, blocks: [{ type: 'text', content: ANSWER }], created_at: '2026-08-05T02:00:01Z' },
      ],
    })),
    getModifiedFiles: vi.fn(async () => ({ files: [], summary: {} })),
    listActors: vi.fn(async () => ({ actors: [] })),
    listTaskStatuses: vi.fn(async () => ({ statuses: [] })),
    getSessionTasks: vi.fn(async () => ({ tasks: [] })),
    listChatShares: vi.fn(async () => ({ shares })),
  });
  useChatStore.setState({
    sessions: [], activeSession: '', messages: [], virtualSession: null, drafts: {},
    panels: [], activePanelId: null, panelVisible: false,
    sessionTasks: null, sessionTasksFailed: false,
    loadModels: vi.fn(async () => {}),
  });
});

afterEach(() => {
  resetArtifactConfig();
  useHostedStore.setState({ mode: 'local' });
});

function publishOn() {
  useHostedStore.setState({ mode: 'external' });
  useArtifactStore.setState({ publish: true, viewerOrigin: null });
}

async function renderPage() {
  render(
    <MemoryRouter initialEntries={[`/chat/${SESSION_ID}`]}>
      <Routes><Route path="/chat/:sessionId?" element={<ChatPage />} /></Routes>
    </MemoryRouter>,
  );
  await screen.findByText(ANSWER);
}

const answerRow = () => screen.getByText(ANSWER).closest('.chat-row') as HTMLElement;

describe('the share actions of a chat', () => {
  it('are absent without artifacts.publish', async () => {
    useHostedStore.setState({ mode: 'external' });
    await renderPage();
    expect(screen.queryByRole('button', { name: 'Share chat' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Share this answer' })).toBeNull();
    expect(mocks.calls.listChatShares).not.toHaveBeenCalled();
  });

  it('are absent in local mode with the switch on', async () => {
    useArtifactStore.setState({ publish: true });
    await renderPage();
    expect(screen.queryByRole('button', { name: 'Share chat' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Share this answer' })).toBeNull();
    expect(mocks.calls.listChatShares).not.toHaveBeenCalled();
  });

  it('show Share chat and Share this answer for a chat without shares', async () => {
    publishOn();
    await renderPage();
    await waitFor(() => expect(mocks.calls.listChatShares).toHaveBeenCalledWith(SESSION_ID));
    expect(screen.getByRole('button', { name: 'Share chat' })).toBeInTheDocument();
    expect(within(answerRow()).getByRole('button', { name: 'Share this answer' })).toBeInTheDocument();
    // A user message is not an answer.
    const question = screen.getByText('When is the launch?').closest('.chat-row') as HTMLElement;
    expect(within(question).queryByRole('button', { name: 'Share this answer' })).toBeNull();
    expect(screen.queryByRole('link', { name: /^Shared/ })).toBeNull();
  });

  it('mark the shared chat and the shared answer with their version and link', async () => {
    publishOn();
    shares = [share(null, 3, CHAT_ARTIFACT), share(2, 1, ANSWER_ARTIFACT)];
    await renderPage();
    const chatMarker = await screen.findByRole('link', { name: 'Shared · v3' });
    expect(chatMarker).toHaveAttribute('href', `${VIEWER}/${CHAT_ARTIFACT}`);
    expect(chatMarker).toHaveAttribute('target', '_blank');
    expect(screen.getByRole('button', { name: 'Update share' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Share chat' })).toBeNull();
    expect(within(answerRow()).getByRole('link', { name: 'Shared · v1' }))
      .toHaveAttribute('href', `${VIEWER}/${ANSWER_ARTIFACT}`);
  });

  it('share one answer from its toolbar', async () => {
    publishOn();
    const prepareChatShare = vi.fn(async () => ({
      title: 'Plan the launch', existing: null,
      counts: { messages: 2, images: 0, pictures: 0, tool_calls: 0 },
      left_out: { files: 0, images: 0, widgets: 0 }, names: [], warnings: [], pictures: [],
      limits: { max_pictures: 200, max_picture_bytes: 2097152, max_picture_total_bytes: 33554432 },
    }));
    const shareChat = vi.fn(async () => ({
      message_id: 2, artifact_id: ANSWER_ARTIFACT, version: 1, viewer_url: `${VIEWER}/${ANSWER_ARTIFACT}`,
      expires_at: '2026-09-04T00:00:00Z', title: 'Plan the launch', changed_after: false, new_artifact: false,
    }));
    Object.assign(mocks.calls, { prepareChatShare, shareChat });
    await renderPage();
    await userEvent.click(within(answerRow()).getByRole('button', { name: 'Share this answer' }));
    expect(await screen.findByRole('dialog', { name: 'Share this answer' })).toBeInTheDocument();
    expect(prepareChatShare).toHaveBeenCalledWith(SESSION_ID, 2);
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    expect(await screen.findByRole('dialog', { name: 'Shared' })).toBeInTheDocument();
    expect(shareChat).toHaveBeenCalledWith(SESSION_ID, { message_id: 2, title: 'Plan the launch', pictures: [] });
    await userEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(screen.queryByRole('dialog')).toBeNull();
    // The answer shows its share, and the chat still has none.
    expect(within(answerRow()).getByRole('link', { name: 'Shared · v1' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Share chat' })).toBeInTheDocument();
  });

  it('share the chat from the header, then say Update share', async () => {
    publishOn();
    Object.assign(mocks.calls, {
      prepareChatShare: vi.fn(async () => ({
        title: 'Plan the launch', existing: null,
        counts: { messages: 2, images: 0, pictures: 0, tool_calls: 0 },
        left_out: { files: 0, images: 0, widgets: 0 }, names: [], warnings: [], pictures: [],
        limits: { max_pictures: 200, max_picture_bytes: 2097152, max_picture_total_bytes: 33554432 },
      })),
      shareChat: vi.fn(async () => ({
        message_id: null, artifact_id: CHAT_ARTIFACT, version: 1, viewer_url: `${VIEWER}/${CHAT_ARTIFACT}`,
        expires_at: '2026-09-04T00:00:00Z', title: 'Plan the launch', changed_after: false, new_artifact: false,
      })),
    });
    await renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Share chat' }));
    expect(await screen.findByRole('dialog', { name: 'Share chat' })).toBeInTheDocument();
    expect(mocks.calls.prepareChatShare).toHaveBeenCalledWith(SESSION_ID, null);
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    await userEvent.click(await screen.findByRole('button', { name: 'Close' }));
    expect(screen.getByRole('button', { name: 'Update share' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Shared · v1' })).toHaveAttribute('href', `${VIEWER}/${CHAT_ARTIFACT}`);
  });
});

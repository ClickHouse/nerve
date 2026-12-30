import { act, fireEvent, render as renderAlone, screen } from '@testing-library/react';
import type { ReactElement } from 'react';
import type { ChatMessage } from '../../types/chat';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('../../api/client', async () => {
  const actual = await vi.importActual<typeof import('../../api/client')>('../../api/client');
  return {
    ...actual,
    api: {
      authStatus: vi.fn(), getViewer: vi.fn(), login: vi.fn(),
      listActors: vi.fn(async () => ({ actors: [] })),
    },
    setUnauthorizedHandler: vi.fn(),
  };
});
vi.mock('../../stores/helpers/draftStorage', async (orig) => ({
  ...(await orig<Record<string, unknown>>()), clearAllDrafts: vi.fn(),
}));
vi.mock('../../stores/helpers/readStorage', async (orig) => ({
  ...(await orig<Record<string, unknown>>()), clearAllReads: vi.fn(),
}));
vi.mock('../../api/websocket', () => ({
  ws: { sendMessage: vi.fn(() => 'sent'), switchSession: vi.fn(), send: vi.fn(), connect: vi.fn() },
}));

const { useSetupStore } = await import('../../stores/setupStore');
const { useChatStore } = await import('../../stores/chatStore');
const { useAgentStore } = await import('../../stores/agentStore');
const { useActorStore } = await import('../../stores/actorStore');
const { useAuthStore } = await import('../../stores/authStore');
const { makeState, step, withStep } = await import('../../test/setupFixtures');
const { makeQueueEntry } = await import('../../test/agentFixtures');
const { MessageList } = await import('./MessageList');
const { ImageViewerHost } = await import('../ImageViewer/ImageViewerHost');
const { AppMessageView } = await import('./view/AppMessageView');

// The message components take the environment of the app from its provider.
const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

function renderEmpty() {
  return render(
    <MemoryRouter>
      <MessageList messages={[]} isStreaming={false} />
    </MemoryRouter>,
  );
}

beforeEach(() => {
  useSetupStore.getState().reset();
  useAgentStore.setState({ queue: [] });
});

describe('empty transcript', () => {
  it('invites a conversation while the setup state is unknown', () => {
    renderEmpty();
    expect(screen.getByText('Start a conversation')).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'Finish setup' })).not.toBeInTheDocument();
  });

  it('points at the provider step while no model provider is configured', () => {
    useSetupStore.setState({ state: makeState() });
    renderEmpty();
    const status = screen.getByRole('status');
    expect(status).toHaveTextContent('Connect a model to start a conversation');
    expect(screen.getByRole('link', { name: 'Finish setup' })).toHaveAttribute('href', '/setup/provider');
    expect(screen.queryByText('Start a conversation')).not.toBeInTheDocument();
  });

  it('gives the reason and no link when a lockdown closed the Model step', () => {
    const reason = 'Configuration is managed from the config repository on this instance; changes arrive by PR and sync. Configure this step from the config repository.';
    useSetupStore.setState({
      state: withStep(makeState({ lockdown: true, writable: false }), step('provider', {
        status: 'blocked', blocked_kind: 'lockdown', blocked_reason: reason, read_only: true, read_only_reason: reason,
      })),
    });
    renderEmpty();
    const status = screen.getByRole('status');
    expect(status).toHaveTextContent('No model is connected');
    expect(status).toHaveTextContent(reason);
    expect(screen.queryByRole('link', { name: 'Finish setup' })).not.toBeInTheDocument();
    expect(screen.queryByText('Connect a model to start a conversation')).not.toBeInTheDocument();
  });

  it('goes back to the default once a provider is configured', () => {
    useSetupStore.setState({ state: withStep(makeState(), step('provider', { status: 'done' })) });
    renderEmpty();
    expect(screen.getByText('Start a conversation')).toBeInTheDocument();
  });
});

describe('origin line', () => {
  it('leads the transcript of a session that a cron job started', () => {
    useChatStore.setState({
      activeSession: 'cron:nightly:1', archivedSessions: null, systemSessions: null,
      sessions: [{
        id: 'cron:nightly:1', title: 'Cron: nightly', source: 'cron', updated_at: '2026-01-01T00:00:00Z',
        trigger: 'cron', origin_label: 'Started by cron job nightly', origin_detail: { cron_job: 'nightly' },
      }],
    });
    render(
      <MemoryRouter>
        <MessageList
          messages={[{ role: 'user', blocks: [{ type: 'text', content: 'tidy up' }] }]}
          isStreaming={false}
        />
      </MemoryRouter>,
    );
    const line = screen.getByTestId('session-origin');
    expect(line).toHaveTextContent('From cron job nightly');
    expect(line.compareDocumentPosition(screen.getByText('tidy up')))
      .toBe(Node.DOCUMENT_POSITION_FOLLOWING);
  });

  it('uses the row that the page read for a session that no list has', () => {
    useChatStore.setState({
      activeSession: 'cron:nightly:2', sessions: [], archivedSessions: null, systemSessions: null,
    });
    render(
      <MemoryRouter>
        <MessageList
          messages={[{ role: 'user', blocks: [{ type: 'text', content: 'tidy up' }] }]}
          isStreaming={false}
          unlistedSession={{
            id: 'cron:nightly:2', title: 'Cron: nightly', source: 'cron',
            updated_at: '2026-01-01T00:00:00Z', trigger: 'cron',
            origin_label: 'Started by cron job nightly', origin_detail: { cron_job: 'nightly' },
          }}
        />
      </MemoryRouter>,
    );
    expect(screen.getByTestId('session-origin')).toHaveTextContent('From cron job nightly');
  });
});

describe('the chat of a cron run', () => {
  // The prompt of a job: the same long text at the top of every run.
  const PROMPT = 'Check the reports. '.repeat(60).trim();
  const REMINDER = 'Scheduled run: continue with the same task as before.';

  function renderCronChat() {
    useChatStore.setState({
      activeSession: 'cron:nightly:1', archivedSessions: null, systemSessions: null,
      sessions: [{
        id: 'cron:nightly:1', title: 'Cron: nightly', source: 'cron', updated_at: '2026-01-01T00:00:00Z',
        trigger: 'cron', origin_label: 'Started by cron job nightly', origin_detail: { cron_job: 'nightly' },
      }],
    });
    return render(
      <MemoryRouter>
        <MessageList
          cronPrompt="Job prompt · prompts/nightly.md"
          isStreaming={false}
          messages={[
            { role: 'user', blocks: [{ type: 'text', content: PROMPT }] },
            { role: 'assistant', blocks: [{ type: 'text', content: 'Two reports are late.' }] },
            { role: 'user', blocks: [{ type: 'text', content: REMINDER }] },
          ]}
        />
      </MemoryRouter>,
    );
  }

  it('folds the prompt of the job under its label, and shows it on a click', () => {
    renderCronChat();

    const fold = screen.getByRole('button', { name: 'Job prompt · prompts/nightly.md · 180 words' });
    expect(fold).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByText(PROMPT)).toBeNull();
    // The answer is what the chat opens on.
    expect(screen.getByText('Two reports are late.')).toBeInTheDocument();

    fireEvent.click(fold);

    expect(fold).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByText(PROMPT)).toBeInTheDocument();
  });

  it('shows a short message as it is', () => {
    renderCronChat();

    expect(screen.getByText(REMINDER)).toBeInTheDocument();
    expect(screen.getAllByTestId('folded-prompt')).toHaveLength(1);
  });

  it('leaves the origin to the bar above the transcript', () => {
    renderCronChat();

    expect(screen.queryByTestId('session-origin')).toBeNull();
  });

  it('folds what Nerve sent, never the long message of a person', () => {
    const actor = (id: string, kind: 'human' | 'system') => ({ id, kind, display_name: id, username: null });
    useAuthStore.setState({ viewer: actor('ann', 'human') } as never);
    useActorStore.setState({
      actors: { nerve: actor('nerve', 'system'), ann: actor('ann', 'human'), bob: actor('bob', 'human') },
    });
    const text = (content: string) => [{ type: 'text' as const, content }];
    render(
      <MemoryRouter>
        <MessageList
          cronPrompt="Job prompt"
          isStreaming={false}
          messages={[
            { role: 'user', actor_id: 'nerve', blocks: text(PROMPT) },
            { role: 'user', actor_id: 'ann', blocks: text(`From Ann. ${PROMPT}`) },
            { role: 'user', actor_id: 'bob', blocks: text(`From Bob. ${PROMPT}`) },
          ]}
        />
      </MemoryRouter>,
    );

    expect(screen.getAllByTestId('folded-prompt')).toHaveLength(1);
    expect(screen.queryByText(PROMPT)).toBeNull();
    expect(screen.getByText(`From Ann. ${PROMPT}`)).toBeInTheDocument();
    expect(screen.getByText(`From Bob. ${PROMPT}`)).toBeInTheDocument();
  });

  it('takes a sender that is not known yet for Nerve, unless it is the viewer', () => {
    useAuthStore.setState({ viewer: { id: 'ann', kind: 'human', display_name: 'Ann', username: null } } as never);
    useActorStore.setState({ actors: {} });
    const text = (content: string) => [{ type: 'text' as const, content }];
    render(
      <MemoryRouter>
        <MessageList
          cronPrompt="Job prompt"
          isStreaming={false}
          messages={[
            { role: 'user', actor_id: 'nerve', blocks: text(PROMPT) },
            { role: 'user', actor_id: 'ann', blocks: text(`From Ann. ${PROMPT}`) },
          ]}
        />
      </MemoryRouter>,
    );

    expect(screen.getAllByTestId('folded-prompt')).toHaveLength(1);
    expect(screen.getByText(`From Ann. ${PROMPT}`)).toBeInTheDocument();
  });

  it('shows a long message with an attachment as it is', () => {
    render(
      <MemoryRouter>
        <MessageList
          cronPrompt="Job prompt"
          isStreaming={false}
          messages={[{
            role: 'user',
            blocks: [
              { type: 'text', content: PROMPT },
              { type: 'file', filename: 'report.pdf', url: '/files/report.pdf' },
            ],
          }]}
        />
      </MemoryRouter>,
    );

    expect(screen.queryByTestId('folded-prompt')).toBeNull();
    expect(screen.getByText('report.pdf')).toBeInTheDocument();
  });

  it('folds nothing in another chat, however long a message is', () => {
    render(
      <MemoryRouter>
        <MessageList messages={[{ role: 'user', blocks: [{ type: 'text', content: PROMPT }] }]} isStreaming={false} />
      </MemoryRouter>,
    );

    expect(screen.getByText(PROMPT)).toBeInTheDocument();
    expect(screen.queryByTestId('folded-prompt')).toBeNull();
  });
});

describe('a message waiting in the turn queue', () => {
  const bubble = (content: string, client_msg_id: string | null) => ({
    role: 'user' as const, blocks: [{ type: 'text' as const, content }],
    created_at: '2026-02-27T02:06:00Z', client_msg_id,
  });

  function renderList(messages: ReturnType<typeof bubble>[]) {
    return render(
      <MemoryRouter>
        <MessageList messages={messages} isStreaming />
      </MemoryRouter>,
    );
  }

  it('has no bubble while it waits (another tab sent it), and one when it starts', () => {
    useAgentStore.setState({ queue: [makeQueueEntry({ client_msg_id: 'c-other-tab' })] });
    renderList([bubble('earlier message', null), bubble('from the other tab', 'c-other-tab')]);
    expect(screen.getByText('earlier message')).toBeInTheDocument();
    expect(screen.queryByText('from the other tab')).toBeNull();

    act(() => useAgentStore.setState({ queue: [] }));
    expect(screen.getByText('from the other tab')).toBeInTheDocument();
  });

  it('always shows history, which has no client id', () => {
    useAgentStore.setState({ queue: [makeQueueEntry({ client_msg_id: null })] });
    renderList([bubble('stored message', null)]);
    expect(screen.getByText('stored message')).toBeInTheDocument();
  });

  it('has no bubble either before the server lists it, while the turn runs', () => {
    // The tab gets the message a moment before the server lists it.
    useAgentStore.setState({ queue: [], steering: [] });
    const messages = [bubble('earlier message', null), { ...bubble('an answer', 'a1'), awaitsPlace: true }];
    const { rerender } = renderList(messages);
    expect(screen.getByText('earlier message')).toBeInTheDocument();
    expect(screen.queryByText('an answer')).toBeNull();

    // No turn runs: nothing will place it, so it shows.
    rerender(
      <MemoryRouter>
        <MessageList messages={messages} isStreaming={false} />
      </MemoryRouter>,
    );
    expect(screen.getByText('an answer')).toBeInTheDocument();
  });
});

describe('long history rendering', () => {
  it('mounts a bounded recent window and reveals earlier messages on request', () => {
    const messages: ChatMessage[] = Array.from({ length: 35 }, (_, i) => ({
      id: i + 1,
      role: 'user',
      blocks: [{ type: 'text', content: `Test turn ${i}` }],
    }));
    const view = (history: ChatMessage[]) => (
      <MemoryRouter>
        <MessageList messages={history} isStreaming={false} />
      </MemoryRouter>
    );
    const { rerender } = render(view(messages));

    expect(screen.queryByText('Test turn 0')).not.toBeInTheDocument();
    expect(screen.getByText('Test turn 5')).toBeInTheDocument();
    expect(screen.getByText('Test turn 34')).toBeInTheDocument();

    // A new turn must not evict an existing row while the reader is scrolled up.
    const appended: ChatMessage[] = [
      ...messages, { id: 36, role: 'user', blocks: [{ type: 'text', content: 'Test turn 35' }] },
    ];
    rerender(view(appended));
    expect(screen.getByText('Test turn 5')).toBeInTheDocument();
    expect(screen.getByText('Test turn 35')).toBeInTheDocument();
    expect(screen.queryByText('Test turn 4')).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Show earlier messages (5 loaded)' })).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Show earlier messages (5 loaded)' }));
    expect(screen.getByText('Test turn 0')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Show earlier messages/ })).not.toBeInTheDocument();

    // Revealed history stays available as more turns arrive too.
    rerender(view([
      ...appended, { id: 37, role: 'user', blocks: [{ type: 'text', content: 'Test turn 36' }] },
    ]));
    expect(screen.getByText('Test turn 0')).toBeInTheDocument();
    expect(screen.getByText('Test turn 36')).toBeInTheDocument();
  });

  it('shows the loaded messages before it reads the earlier page of the server', async () => {
    const history: ChatMessage[] = Array.from({ length: 31 }, (_, i) => ({
      id: i + 1, role: 'user', blocks: [{ type: 'text', content: `Loaded turn ${i}` }],
    }));
    const original = useChatStore.getState().loadEarlierMessages;
    const loadEarlierMessages = vi.fn(async () => false);
    useChatStore.setState({ activeSession: 'paged-2', messagesHasMore: true, loadingEarlier: false, loadEarlierMessages });
    try {
      render(<MemoryRouter><MessageList messages={history} isStreaming={false} /></MemoryRouter>);

      fireEvent.click(screen.getByRole('button', { name: 'Show earlier messages (1 loaded)' }));
      expect(screen.getByText('Loaded turn 0')).toBeInTheDocument();
      expect(loadEarlierMessages).not.toHaveBeenCalled();

      await act(async () => {
        fireEvent.click(screen.getByRole('button', { name: 'Show earlier messages' }));
      });
      expect(loadEarlierMessages).toHaveBeenCalledOnce();
    } finally {
      useChatStore.setState({ messagesHasMore: false, loadingEarlier: false, loadEarlierMessages: original });
    }
  });

  it('reads the earlier page of the server when every loaded message shows', async () => {
    const turn = (id: number): ChatMessage =>
      ({ id, role: 'user', blocks: [{ type: 'text', content: `Paged turn ${id}` }] });
    const original = useChatStore.getState().loadEarlierMessages;
    const loadEarlierMessages = vi.fn(async () => true);
    useChatStore.setState({ activeSession: 'paged', messagesHasMore: true, loadingEarlier: false, loadEarlierMessages });
    const view = (history: ChatMessage[]) => (
      <MemoryRouter>
        <MessageList messages={history} isStreaming={false} />
      </MemoryRouter>
    );
    try {
      const { rerender } = render(view([turn(4), turn(5)]));

      await act(async () => {
        fireEvent.click(screen.getByRole('button', { name: 'Show earlier messages' }));
      });
      expect(loadEarlierMessages).toHaveBeenCalledOnce();

      act(() => useChatStore.setState({ loadingEarlier: true }));
      expect(screen.getByRole('button', { name: 'Loading earlier messages…' })).toBeDisabled();

      act(() => useChatStore.setState({ loadingEarlier: false, messagesHasMore: false }));
      rerender(view([turn(1), turn(2), turn(3), turn(4), turn(5)]));
      expect(screen.getByText('Paged turn 1')).toBeInTheDocument();
      expect(screen.getByText('Paged turn 5')).toBeInTheDocument();
      expect(screen.queryByRole('button', { name: /earlier messages/ })).not.toBeInTheDocument();
    } finally {
      useChatStore.setState({ messagesHasMore: false, loadingEarlier: false, loadEarlierMessages: original });
    }
  });
});

describe('the place of the reader while an earlier page loads', () => {
  it('stays when a catch-up gives new rows before the page arrives', async () => {
    const turn = (id: number, text = `Anchor turn ${id}`): ChatMessage =>
      ({ id, role: 'user', blocks: [{ type: 'text', content: text }] });
    const original = useChatStore.getState().loadEarlierMessages;
    let finish: (added: boolean) => void = () => {};
    const loadEarlierMessages = vi.fn(() => new Promise<boolean>((done) => { finish = done; }));
    useChatStore.setState({ activeSession: 'anchor', messagesHasMore: true, loadingEarlier: false, loadEarlierMessages });
    // The first row of the screen is at 100 px; it moves to 400 px when the
    // earlier rows mount above it.
    let rowTop = 100;
    const rect = vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect')
      .mockImplementation(() => ({ top: rowTop }) as DOMRect);
    const view = (history: ChatMessage[]) => (
      <MemoryRouter>
        <MessageList messages={history} isStreaming={false} />
      </MemoryRouter>
    );
    try {
      const { rerender } = render(view([turn(4), turn(5)]));
      const list = screen.getByText('Anchor turn 4').closest('.chat-row')!.parentElement!;
      list.scrollTop = 0;

      fireEvent.click(screen.getByRole('button', { name: 'Show earlier messages' }));
      // A catch-up: new objects for the same rows, and one new row.
      rerender(view([turn(4), turn(5, 'Anchor turn 5, stored'), turn(6)]));
      rowTop = 400;
      rerender(view([turn(1), turn(2), turn(3), turn(4), turn(5, 'Anchor turn 5, stored'), turn(6)]));
      await act(async () => finish(true));

      expect(list.scrollTop).toBe(300);
    } finally {
      rect.mockRestore();
      useChatStore.setState({ messagesHasMore: false, loadingEarlier: false, loadEarlierMessages: original });
    }
  });
});

describe('images of the chat', () => {
  it('are one set in the image viewer, across messages', async () => {
    class LoadedImage {
      naturalWidth = 640;
      naturalHeight = 480;
      onload: (() => void) | null = null;
      set src(_: string) {
        queueMicrotask(() => this.onload?.());
      }
    }
    vi.stubGlobal('Image', LoadedImage);
    const withImage = (id: number, filename: string): ChatMessage => ({
      id, role: 'user',
      blocks: [{ type: 'image', url: `/api/uploads/${filename}`, filename, media_type: 'image/png' }],
    });
    try {
      render(
        <MemoryRouter>
          <ImageViewerHost />
          <MessageList messages={[withImage(1, 'first.png'), withImage(2, 'second.png')]} isStreaming={false} />
        </MemoryRouter>,
      );
      await act(async () => {
        fireEvent.click(screen.getByRole('link', { name: 'first.png' }), { button: 0 });
      });
      expect(await screen.findByRole('dialog', { name: 'first.png' })).toHaveTextContent('1 / 2');
      fireEvent.click(screen.getByRole('button', { name: 'Next picture' }));
      expect(await screen.findByRole('dialog', { name: 'second.png' })).toHaveTextContent('2 / 2');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('keeps the end of the chat in view when the composer takes height from the list', () => {
    let resized: () => void = () => {};
    vi.stubGlobal('ResizeObserver', class {
      constructor(callback: () => void) { resized = callback; }
      observe() {}
      disconnect() {}
    });
    try {
      render(
        <MemoryRouter>
          <MessageList messages={[{ id: 1, role: 'user', blocks: [{ type: 'text', content: 'Resize turn' }] }]} isStreaming={false} />
        </MemoryRouter>,
      );
      const list = screen.getByText('Resize turn').closest('.chat-row')!.parentElement!;
      let height = 600;
      Object.defineProperty(list, 'scrollHeight', { value: 2000 });
      Object.defineProperty(list, 'clientHeight', { get: () => height });
      const scrollTo = (top: number) => { list.scrollTop = top; fireEvent.scroll(list); };

      scrollTo(1400);
      height = 300;
      resized();
      expect(list.scrollTop).toBe(2000);

      // A reader who scrolled up stays in place.
      scrollTo(500);
      height = 200;
      resized();
      expect(list.scrollTop).toBe(500);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

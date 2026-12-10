import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ChatSharePreparation, ChatShareResult } from '../../../types/chatShares';

const prepareChatShare = vi.fn();
const shareChat = vi.fn();
vi.mock('../../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../../api/client')>()),
  api: {
    prepareChatShare: (...args: unknown[]) => prepareChatShare(...args),
    shareChat: (...args: unknown[]) => shareChat(...args),
  },
}));
const copyToClipboard = vi.fn();
vi.mock('../../../utils/clipboard', () => ({
  copyToClipboard: (...args: unknown[]) => copyToClipboard(...args),
}));

/**
 * The renderers of the app, faked: a load waits for `loading`, each draw for
 * `release`, and the draw of a source for its entry in `waits`, when set.
 */
const drawing = vi.hoisted(() => ({
  loading: null as Promise<void> | null,
  release: null as Promise<void> | null,
  waits: new Map<string, Promise<void>>(),
  loads: [] as string[],
  sources: [] as string[],
  stages: new Map<string, HTMLElement>(),
}));
vi.mock('../rich/loaders', () => ({
  loadRichRenderer: async (kind: string) => {
    drawing.loads.push(kind);
    if (drawing.loading) await drawing.loading;
    return async (stage: HTMLElement, source: string) => {
      drawing.sources.push(source);
      drawing.stages.set(source, stage);
      if (drawing.release) await drawing.release;
      await drawing.waits.get(source);
      if (source === 'broken') throw new Error('Parse error on line 1');
      stage.innerHTML = `<svg width="40" height="20"><text>${source}</text></svg>`;
      return { cleanup: () => { stage.innerHTML = ''; }, naturalSize: { width: 40, height: 20 } };
    };
  },
}));

const { ApiError } = await import('../../../api/hosted');
const { NEW_ARTIFACT_TEXT, ShareDialog, UPDATE_TEXT } = await import('./ShareDialog');

const SESSION = 's-1';
const VIEWER = 'https://artifacts.example.test/t/0b9d6c1e-5c3f-4e43-9f0a-1d2c3b4a5f60/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d';

function preparation(over: Partial<ChatSharePreparation> = {}): ChatSharePreparation {
  return {
    title: 'Plan the launch',
    existing: null,
    counts: { messages: 12, images: 3, pictures: 2, tool_calls: 40 },
    left_out: { files: 1, images: 0, widgets: 1 },
    names: ['Alice', 'Bob'],
    warnings: [],
    pictures: [{ kind: 'mermaid', source: 'graph TD; A-->B' }, { kind: 'vega-lite', source: '{"mark":"bar"}' }],
    limits: { max_pictures: 200, max_picture_bytes: 2097152, max_picture_total_bytes: 33554432 },
    ...over,
  };
}

function shared(over: Partial<ChatShareResult> = {}): ChatShareResult {
  return {
    message_id: null, artifact_id: '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d', version: 1, viewer_url: VIEWER,
    expires_at: '2027-01-08T10:00:00Z', title: 'Plan the launch', changed_after: false, new_artifact: false,
    ...over,
  };
}

function refusal(status: number, code: string, message: string) {
  return new ApiError(status, JSON.stringify({ detail: { code, message } }));
}

const onClose = vi.fn();
const onShared = vi.fn();

function open(messageId: number | null = null) {
  return render(<ShareDialog sessionId={SESSION} messageId={messageId} onClose={onClose} onShared={onShared} />);
}

beforeEach(() => {
  prepareChatShare.mockReset();
  shareChat.mockReset();
  copyToClipboard.mockReset();
  onClose.mockReset();
  onShared.mockReset();
  drawing.loading = null;
  drawing.release = null;
  drawing.waits = new Map();
  drawing.loads = [];
  drawing.sources = [];
  drawing.stages = new Map();
});

describe('the share dialog', () => {
  it('says what goes in, what is left out and whose names people see', async () => {
    prepareChatShare.mockResolvedValue(preparation());
    open();
    expect(screen.getByRole('status')).toHaveTextContent('Reading the chat...');
    const dialog = await screen.findByRole('dialog', { name: 'Share chat' });
    expect(prepareChatShare).toHaveBeenCalledWith(SESSION, null);
    expect(await screen.findByLabelText('Title')).toHaveValue('Plan the launch');
    expect(dialog).toHaveTextContent(
      'In the share: 12 messages, 3 images, 2 diagrams and charts and 40 tool calls (only the name and the state of each).',
    );
    expect(dialog).toHaveTextContent(
      'Not in the share: the input and output of tools, thinking, images inside the text, 1 file (only its name shows) and 1 widget.',
    );
    expect(dialog).toHaveTextContent('People who open the share see the names: Alice, Bob.');
    expect(dialog).toHaveTextContent('Only members of this agent will see it.');
    expect(dialog).not.toHaveTextContent('looks like a credential');
    expect(screen.getByRole('button', { name: 'Share' })).toBeEnabled();
  });

  it('warns of texts that look like a credential', async () => {
    prepareChatShare.mockResolvedValue(preparation({
      names: [],
      warnings: [
        { kind: 'github_token', label: 'GitHub token', count: 1 },
        { kind: 'jwt', label: 'JSON Web Token', count: 2 },
      ],
    }));
    open();
    const dialog = await screen.findByRole('dialog');
    await screen.findByLabelText('Title');
    expect(dialog).toHaveTextContent(
      'Some text looks like a credential (GitHub token: 1, JSON Web Token: 2). People who open the share can read it.',
    );
    expect(dialog).not.toHaveTextContent('see the names');
  });

  it('draws the pictures one at a time with progress, then shares them with the title', async () => {
    prepareChatShare.mockResolvedValue(preparation());
    shareChat.mockResolvedValue(shared());
    let release: () => void = () => {};
    drawing.release = new Promise<void>(resolve => { release = resolve; });
    open();
    const field = await screen.findByLabelText('Title');
    await userEvent.clear(field);
    await userEvent.type(field, '  Launch plan ');
    await userEvent.click(screen.getByRole('button', { name: 'Share' }));

    expect(await screen.findByText('Drawing diagrams 1 of 2')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Sharing/ })).toBeDisabled();
    expect(screen.getByLabelText('Title')).toBeDisabled();
    expect(shareChat).not.toHaveBeenCalled();
    release();

    expect(await screen.findByRole('dialog', { name: 'Shared' })).toHaveTextContent(
      'Plan the launch is shared as version 1. Only members of this agent can see it.',
    );
    expect(drawing.sources).toEqual(['graph TD; A-->B', '{"mark":"bar"}']);
    expect(drawing.loads).toEqual(['mermaid', 'vega-lite']);
    expect(shareChat).toHaveBeenCalledTimes(1);
    const [session, body] = shareChat.mock.calls[0];
    expect(session).toBe(SESSION);
    expect(body.message_id).toBeNull();
    expect(body.title).toBe('Launch plan');
    expect(body.pictures.map((p: { kind: string; source: string }) => [p.kind, p.source])).toEqual([
      ['mermaid', 'graph TD; A-->B'], ['vega-lite', '{"mark":"bar"}'],
    ]);
    for (const picture of body.pictures) expect(picture.svg).toMatch(/^<svg[\s>]/);
    expect(onShared).toHaveBeenCalledWith(SESSION, shared());
    expect(screen.getByRole('link', { name: /Open/ })).toHaveAttribute('href', VIEWER);
    expect(screen.getByRole('link', { name: /Open/ })).toHaveAttribute('target', '_blank');
    expect(screen.getByText(VIEWER)).toBeInTheDocument();
  });

  it('shares one answer, and says which pictures it could not draw', async () => {
    prepareChatShare.mockResolvedValue(preparation({
      pictures: [{ kind: 'mermaid', source: 'broken' }, { kind: 'mermaid', source: 'graph LR; A-->B' }],
    }));
    shareChat.mockResolvedValue(shared({ message_id: 42 }));
    open(42);
    await screen.findByRole('dialog', { name: 'Share this answer' });
    expect(prepareChatShare).toHaveBeenCalledWith(SESSION, 42);
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    const dialog = await screen.findByRole('dialog', { name: 'Shared' });
    expect(shareChat.mock.calls[0][1].message_id).toBe(42);
    expect(shareChat.mock.calls[0][1].pictures.map((p: { source: string }) => p.source)).toEqual(['graph LR; A-->B']);
    expect(dialog).toHaveTextContent('1 diagram or chart has no picture in the share. It shows as code.');
  });

  it('makes a new version of an earlier share with Update share', async () => {
    prepareChatShare.mockResolvedValue(preparation({
      pictures: [],
      existing: { artifact_id: '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d', version: 2, viewer_url: VIEWER, title: 'Launch plan' },
    }));
    shareChat.mockResolvedValue(shared({ version: 3, title: 'Launch plan' }));
    open();
    const dialog = await screen.findByRole('dialog', { name: 'Share chat' });
    expect(await screen.findByLabelText('Title')).toHaveValue('Launch plan');
    expect(dialog).toHaveTextContent(UPDATE_TEXT);
    expect(dialog).not.toHaveTextContent('Only members of this agent will see it.');
    expect(screen.queryByRole('button', { name: 'Share' })).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Update share' }));
    expect(await screen.findByRole('dialog', { name: 'Shared' })).toHaveTextContent('Launch plan is shared as version 3.');
    expect(shareChat.mock.calls[0][1].pictures).toEqual([]);
    expect(screen.getByRole('dialog')).not.toHaveTextContent(NEW_ARTIFACT_TEXT);
  });

  it('says when the earlier share was gone and this is a new link', async () => {
    prepareChatShare.mockResolvedValue(preparation({
      pictures: [],
      existing: { artifact_id: '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d', version: 2, viewer_url: VIEWER, title: 'Launch plan' },
    }));
    shareChat.mockResolvedValue(shared({ new_artifact: true }));
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Update share' }));
    expect(await screen.findByRole('dialog', { name: 'Shared' })).toHaveTextContent(NEW_ARTIFACT_TEXT);
  });

  it('copies the link', async () => {
    prepareChatShare.mockResolvedValue(preparation({ pictures: [] }));
    shareChat.mockResolvedValue(shared());
    copyToClipboard.mockResolvedValueOnce(true).mockResolvedValueOnce(false);
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    await userEvent.click(await screen.findByRole('button', { name: 'Copy link' }));
    expect(copyToClipboard).toHaveBeenLastCalledWith(VIEWER);
    expect(screen.getByRole('button', { name: 'Copied' })).toBeInTheDocument();
    expect(await screen.findByRole('button', { name: 'Copy link' }, { timeout: 3000 })).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Copy link' }));
    expect(screen.getByRole('alert')).toHaveTextContent('Could not copy the link.');
  });

  it('says the sentence of a refusal of the prepare', async () => {
    prepareChatShare.mockRejectedValue(refusal(403, 'person_required', 'Only a person can share a chat.'));
    open();
    expect(await screen.findByRole('alert')).toHaveTextContent('Only a person can share a chat.');
    expect(screen.queryByRole('button', { name: 'Share' })).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(onClose).toHaveBeenCalled();
  });

  it.each([
    [413, 'The request is larger than 33 MiB. A share takes at most that.'],
    [422, 'The chat has more than 500 images. A share holds at most that. Share one answer instead.'],
  ])('says the sentence of a %i refusal of the share, and can share again', async (status, message) => {
    prepareChatShare.mockResolvedValue(preparation({ pictures: [] }));
    shareChat.mockRejectedValueOnce(refusal(status, 'too_large', message)).mockResolvedValueOnce(shared());
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(message);
    await userEvent.click(screen.getByRole('button', { name: 'Share' }));
    expect(await screen.findByRole('dialog', { name: 'Shared' })).toBeInTheDocument();
  });

  it('says the sentence of a named refusal of the platform, and keeps the dialog open', async () => {
    prepareChatShare.mockResolvedValue(preparation({ pictures: [] }));
    const sentence = 'The bundle is larger than one version of an artifact can be in this tenant.';
    shareChat.mockRejectedValue(refusal(422, 'limit_version_size', sentence));
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(sentence);
    expect(screen.getByRole('dialog', { name: 'Share chat' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Share' })).toBeEnabled();
    expect(onShared).not.toHaveBeenCalled();
  });

  it.each([
    ['Share', preparation()],
    ['Update share', preparation({
      pictures: [],
      existing: { artifact_id: '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d', version: 2, viewer_url: VIEWER, title: 'Launch plan' },
    })],
  ])('sends one share request for a double click on %s', async (label, prepared) => {
    prepareChatShare.mockResolvedValue(prepared);
    let finish: (value: ChatShareResult) => void = () => {};
    shareChat.mockReturnValue(new Promise<ChatShareResult>(resolve => { finish = resolve; }));
    open();
    await userEvent.dblClick(await screen.findByRole('button', { name: label }));
    await waitFor(() => expect(shareChat).toHaveBeenCalledTimes(1));
    finish(shared());
    expect(await screen.findByRole('dialog', { name: 'Shared' })).toBeInTheDocument();
    expect(shareChat).toHaveBeenCalledTimes(1);
    expect(onShared).toHaveBeenCalledTimes(1);
    // Each picture is drawn once.
    expect(drawing.sources).toEqual(prepared.pictures.map(p => p.source));
  });

  it('says a general sentence when the runtime gives none', async () => {
    prepareChatShare.mockResolvedValue(preparation({ pictures: [] }));
    shareChat.mockRejectedValue(new ApiError(422, JSON.stringify({ detail: [{ loc: ['body', 'title'] }] })));
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The share did not end. Try again.');
  });

  it('says that the renderer loads before the first picture', async () => {
    prepareChatShare.mockResolvedValue(preparation());
    shareChat.mockResolvedValue(shared());
    let loaded: () => void = () => {};
    drawing.loading = new Promise<void>(resolve => { loaded = resolve; });
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    expect(await screen.findByText('Loading the diagram renderer')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Share without the other pictures' })).toBeEnabled();
    expect(drawing.sources).toEqual([]);
    loaded();
    expect(await screen.findByRole('dialog', { name: 'Shared' })).toBeInTheDocument();
    expect(drawing.sources).toEqual(['graph TD; A-->B', '{"mark":"bar"}']);
  });

  it('shares at once with the pictures drawn so far on Share without the other pictures', async () => {
    prepareChatShare.mockResolvedValue(preparation({
      pictures: [
        { kind: 'mermaid', source: 'graph TD; A-->B' },
        { kind: 'mermaid', source: 'slow' },
        { kind: 'vega-lite', source: '{"mark":"bar"}' },
      ],
    }));
    shareChat.mockResolvedValue(shared());
    let finish: () => void = () => {};
    drawing.waits.set('slow', new Promise<void>(resolve => { finish = resolve; }));
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    expect(await screen.findByText('Drawing diagrams 2 of 3')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Share without the other pictures' }));

    const dialog = await screen.findByRole('dialog', { name: 'Shared' });
    expect(shareChat).toHaveBeenCalledTimes(1);
    expect(shareChat.mock.calls[0][1].pictures.map((p: { source: string }) => p.source)).toEqual(['graph TD; A-->B']);
    expect(dialog).toHaveTextContent('2 diagrams and charts have no picture in the share. They show as code.');
    // The draw in progress ends later: its picture is not used, and its stage goes.
    const stage = drawing.stages.get('slow')!;
    expect(stage.isConnected).toBe(false);
    finish();
    await waitFor(() => expect(stage.parentNode).toBeNull());
    expect(stage.childNodes).toHaveLength(0);
    expect(drawing.sources).toEqual(['graph TD; A-->B', 'slow']);
    expect(shareChat).toHaveBeenCalledTimes(1);
  });

  it('does not share when the person cancels while the pictures draw', async () => {
    prepareChatShare.mockResolvedValue(preparation());
    let release: () => void = () => {};
    drawing.release = new Promise<void>(resolve => { release = resolve; });
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    await screen.findByText('Drawing diagrams 1 of 2');
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(onClose).toHaveBeenCalled();
    release();
    await waitFor(() => expect(drawing.sources).toEqual(['graph TD; A-->B']));
    await new Promise(resolve => setTimeout(resolve, 20));
    expect(drawing.sources).toEqual(['graph TD; A-->B']);
    expect(shareChat).not.toHaveBeenCalled();
  });

  it('cannot close while the share is sent', async () => {
    prepareChatShare.mockResolvedValue(preparation({ pictures: [] }));
    let finish: (value: ChatShareResult) => void = () => {};
    shareChat.mockReturnValue(new Promise<ChatShareResult>(resolve => { finish = resolve; }));
    open();
    await userEvent.click(await screen.findByRole('button', { name: 'Share' }));
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeDisabled();
    await userEvent.keyboard('{Escape}');
    expect(onClose).not.toHaveBeenCalled();
    finish(shared());
    expect(await screen.findByRole('dialog', { name: 'Shared' })).toBeInTheDocument();
  });
});

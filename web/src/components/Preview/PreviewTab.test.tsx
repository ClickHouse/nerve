import { act, fireEvent, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest';
import type { PreviewBundle } from '../../types/preview';
import type { PreviewHostOptions } from './host';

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
    answerInteraction: vi.fn(),
  },
}));

const { api } = await import('../../api/client');
const { useChatStore } = await import('../../stores/chatStore');
const { usePreviewStore, resetPreviewConfig } = await import('../../stores/previewStore');
const { SidePanel } = await import('../Chat/SidePanel');
const { openPreview, previewTabId, canPreview } = await import('./open');
const { POLL_MS, agoText, fileEventNamesBundle } = await import('./live');
const { MAX_RESTARTS } = await import('./problems');
const { ApiError } = await import('../../api/hosted');
const { MOBILE_QUERY } = await import('../../hooks/useMediaQuery');

const PATH = 'decks/demo/index.html';
const encoder = new TextEncoder();

let entry = '<!doctype html><html><body><h1>Slide one</h1></body></html>';
let fingerprint = 'f1';

function description(): PreviewBundle {
  return {
    path: PATH, root: 'decks/demo', root_path: '/ws/decks/demo', kind: 'folder', entry: 'index.html',
    files: [{ path: 'index.html', size: encoder.encode(entry).length, type: 'text/html' }],
    size: 0, fingerprint, modified: Date.now(),
  };
}

const getBundle = () => vi.mocked(api.getPreviewBundle);
const getFile = () => vi.mocked(api.getPreviewFile);

async function settle() {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0);
  });
}

async function openTab() {
  useChatStore.setState({ activeSession: 'session-1', panels: [], activePanelId: null, panelVisible: false });
  act(() => openPreview(PATH));
  const view = render(<SidePanel />);
  await settle();
  return view;
}

beforeEach(() => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  entry = '<!doctype html><html><body><h1>Slide one</h1></body></html>';
  fingerprint = 'f1';
  getBundle().mockImplementation(async () => description());
  getFile().mockImplementation(async () => encoder.encode(entry).slice().buffer);
  usePreviewStore.setState({ enabled: true, maxBytes: 10 * 1024 * 1024 });
});

afterEach(() => {
  vi.useRealTimers();
  getBundle().mockReset();
  getFile().mockReset();
  resetPreviewConfig();
  document.body.innerHTML = '';
});

describe('opening a preview', () => {
  it('opens one tab for a path and focuses it again', () => {
    useChatStore.setState({ panels: [], activePanelId: null, panelVisible: false });
    openPreview(PATH);
    openPreview(PATH);
    const { panels, activePanelId, panelVisible } = useChatStore.getState();
    expect(panels.filter(p => p.type === 'preview')).toHaveLength(1);
    expect(activePanelId).toBe(previewTabId(PATH));
    expect(panelVisible).toBe(true);
  });

  it.each([
    ['deck/index.html', true], ['page.HTML', true], ['logo.svg', true], ['photo.jpeg', true],
    ['notes.md', true], ['data.CSV', true], ['app.js', false], ['notes.txt', false], ['', false],
  ])('offers a preview for %s: %s', (path, offered) => {
    expect(canPreview(path)).toBe(offered);
  });
});

describe('the Preview tab', () => {
  it('shows the path, the update time and the controls', async () => {
    await openTab();
    expect(screen.getByText(PATH)).toBeInTheDocument();
    expect(screen.getByText(/^Updated \d+ s ago$/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Reload the preview' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Show the source' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Present' })).toBeEnabled();
    expect(screen.getByTitle('Preview')).toBeInTheDocument();
    // Local mode: no Publish button.
    expect(screen.queryByRole('button', { name: 'Publish' })).toBeNull();
  });

  it('has the Publish button in its header in hosted mode with publish on', async () => {
    const { useHostedStore } = await import('../../api/hosted');
    const { useArtifactStore, resetArtifactConfig } = await import('../../stores/artifactStore');
    useHostedStore.setState({ mode: 'external' });
    useArtifactStore.setState({ publish: true });
    try {
      await openTab();
      const header = screen.getByRole('group', { name: 'Preview header' });
      expect(within(header).getByRole('button', { name: 'Publish' })).toBeEnabled();
    } finally {
      resetArtifactConfig();
      useHostedStore.setState({ mode: 'local' });
    }
  });

  it('shows the source of the entry as text', async () => {
    entry = '<!doctype html><html><body><img src=x onerror="window.bad=1"><h1>Slide one</h1></body></html>';
    await openTab();
    await userEvent.click(screen.getByRole('button', { name: 'Show the source' }));
    const source = screen.getByLabelText('Source');
    expect(source.textContent).toBe(entry);
    expect(source.querySelector('img')).toBeNull();
    expect(screen.getByRole('button', { name: 'Show the preview' })).toHaveAttribute('aria-pressed', 'true');
  });

  it('selects only the source with the select-all keys after a click in it', async () => {
    await openTab();
    await userEvent.click(screen.getByRole('button', { name: 'Show the source' }));
    const source = screen.getByLabelText('Source');
    await userEvent.click(source);
    expect(source).toHaveFocus();

    // false: the browser's own select-all does not run.
    expect(fireEvent.keyDown(source, { key: 'a', ctrlKey: true })).toBe(false);
    const selection = window.getSelection()!;
    expect(selection.toString()).toBe(entry);
    expect(source).toContainElement(selection.anchorNode as HTMLElement);

    // Another key keeps its own action.
    expect(fireEvent.keyDown(source, { key: 'c', ctrlKey: true })).toBe(true);
    expect(fireEvent.keyDown(source, { key: 'a' })).toBe(true);
  });

  it('reads the description each poll and builds again only when the fingerprint changed', async () => {
    await openTab();
    expect(getBundle()).toHaveBeenCalledTimes(1);
    expect(getFile()).toHaveBeenCalledTimes(1);
    // The file is read for the description that was just read.
    expect(getFile()).toHaveBeenCalledWith(PATH, 'index.html', 'f1');

    // Nothing changed.
    await act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS); });
    expect(getBundle()).toHaveBeenCalledTimes(2);
    expect(getFile()).toHaveBeenCalledTimes(1);

    // A shell command wrote the file: no event, the poll sees it.
    entry = '<!doctype html><html><body><h1>Slide two</h1></body></html>';
    fingerprint = 'f2';
    await act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS); });
    expect(getFile()).toHaveBeenCalledTimes(2);
    await userEvent.click(screen.getByRole('button', { name: 'Show the source' }));
    expect(screen.getByLabelText('Source').textContent).toContain('Slide two');
  });

  describe('the spinner of the header', () => {
    const spinner = () => screen.getByRole('group', { name: 'Preview header' }).querySelector('.lucide-loader-circle');

    /** The next call of `mock` waits for the returned function. */
    function hold<T>(mock: { mockImplementationOnce: (fn: () => Promise<T>) => unknown }, answer: () => T) {
      let release = () => {};
      mock.mockImplementationOnce(() => new Promise<T>(resolve => { release = () => resolve(answer()); }));
      return async () => {
        release();
        await settle();
      };
    }
    const bytes = () => encoder.encode(entry).slice().buffer;
    const poll = () => act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS); });

    it('is not shown while a poll reads the description and finds no change', async () => {
      await openTab();
      expect(spinner()).toBeNull();
      const answer = hold(getBundle(), description);
      await poll();
      expect(getBundle()).toHaveBeenCalledTimes(2);
      expect(spinner()).toBeNull();
      await answer();
      expect(spinner()).toBeNull();
      expect(getFile()).toHaveBeenCalledTimes(1);
    });

    it('is shown while a changed page is built', async () => {
      await openTab();
      fingerprint = 'f2';
      const answer = hold(getFile(), bytes);
      await poll();
      expect(getFile()).toHaveBeenCalledTimes(2);
      expect(spinner()).not.toBeNull();
      await answer();
      expect(spinner()).toBeNull();
    });

    it('is shown from the click on Reload, also during a poll', async () => {
      await openTab();
      const answer = hold(getBundle(), description);
      await poll();
      expect(spinner()).toBeNull();
      await userEvent.click(screen.getByRole('button', { name: 'Reload the preview' }));
      expect(spinner()).not.toBeNull();
      await answer();
      expect(getFile()).toHaveBeenCalledTimes(2);
      expect(spinner()).toBeNull();
    });

    it('goes after a build, also when each read takes longer than the time between two polls', async () => {
      await openTab();
      getBundle().mockImplementation(
        () => new Promise(resolve => { setTimeout(() => resolve(description()), POLL_MS * 1.25); }),
      );
      await userEvent.click(screen.getByRole('button', { name: 'Reload the preview' }));
      expect(spinner()).not.toBeNull();
      // The build is done, and the check of a poll in between runs.
      await act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS * 1.5); });
      expect(getFile()).toHaveBeenCalledTimes(2);
      expect(getBundle()).toHaveBeenCalledTimes(3);
      expect(spinner()).toBeNull();
    });

    it('is not shown at the first load, when the stage says that it loads', async () => {
      const answer = hold(getFile(), bytes);
      await openTab();
      expect(screen.getByText('Loading the preview...')).toBeInTheDocument();
      expect(spinner()).toBeNull();
      await answer();
      expect(screen.queryByText('Loading the preview...')).toBeNull();
      expect(spinner()).toBeNull();
    });

    it('is shown while Try again reads a path that had a problem', async () => {
      getBundle().mockRejectedValueOnce(new Error('offline'));
      await openTab();
      expect(screen.getByRole('alert')).toBeInTheDocument();
      expect(spinner()).toBeNull();
      const answer = hold(getBundle(), description);
      await userEvent.click(screen.getByRole('button', { name: 'Try again' }));
      expect(spinner()).not.toBeNull();
      await answer();
      expect(screen.queryByRole('alert')).toBeNull();
      expect(spinner()).toBeNull();
    });
  });

  it('reads the description when a file event names a file of the bundle', async () => {
    await openTab();
    expect(getBundle()).toHaveBeenCalledTimes(1);
    fingerprint = 'f2';
    act(() => usePreviewStore.getState().noteFileChange('/ws/decks/demo/index.html'));
    await settle();
    expect(getBundle()).toHaveBeenCalledTimes(2);
    expect(getFile()).toHaveBeenCalledTimes(2);

    act(() => usePreviewStore.getState().noteFileChange('/ws/other/file.html'));
    await settle();
    expect(getBundle()).toHaveBeenCalledTimes(2);
  });

  it('starts again from a new description when a file changed after the description', async () => {
    const stale = new ApiError(409, JSON.stringify({ detail: { code: 'stale_description', message: 'changed' } }));
    getFile().mockRejectedValueOnce(stale);
    await openTab();
    expect(getBundle()).toHaveBeenCalledTimes(2);
    expect(getFile()).toHaveBeenCalledTimes(2);
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getByTitle('Preview')).toBeInTheDocument();
  });

  it('stops after a few restarts for files that change all the time, and tries at the next poll', async () => {
    const stale = new ApiError(409, JSON.stringify({ detail: { code: 'stale_description', message: 'changed' } }));
    getFile().mockRejectedValue(stale);
    await openTab();
    expect(getBundle()).toHaveBeenCalledTimes(MAX_RESTARTS + 1);
    expect(screen.getByRole('alert')).toHaveTextContent('The files change while the preview is read.');
    getFile().mockImplementation(async () => encoder.encode(entry).slice().buffer);
    await act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS); });
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getByTitle('Preview')).toBeInTheDocument();
  });

  it.each([
    ['absent', undefined],
    ['refused', () => Promise.reject(new Error('denied'))],
  ])('does not present when full screen is %s, and says so', async (_how, request) => {
    const { PreviewHost } = await import('./host');
    const sent = vi.spyOn(PreviewHost.prototype, 'send');
    const original = HTMLElement.prototype.requestFullscreen;
    Object.defineProperty(HTMLElement.prototype, 'requestFullscreen', { configurable: true, value: request });
    try {
      await openTab();
      await userEvent.click(screen.getByRole('button', { name: 'Present' }));
      await settle();
      expect(screen.getByRole('status')).toHaveTextContent('Present needs full screen');
      expect(sent.mock.calls.filter(([m]) => m.type === 'present')).toEqual([]);
    } finally {
      Object.defineProperty(HTMLElement.prototype, 'requestFullscreen', { configurable: true, value: original });
      sent.mockRestore();
    }
  });

  it('gives the keyboard to the slides in Present, and the keys move them', async () => {
    const { PreviewHost } = await import('./host');
    const started = vi.spyOn(PreviewHost.prototype, 'start');
    const sent = vi.spyOn(PreviewHost.prototype, 'send');
    const original = HTMLElement.prototype.requestFullscreen;
    Object.defineProperty(HTMLElement.prototype, 'requestFullscreen', {
      configurable: true, value: () => Promise.resolve(),
    });
    try {
      await openTab();
      const host = started.mock.contexts[0] as unknown as { options: PreviewHostOptions };
      act(() => host.options.onContent({ type: 'ready', kind: 'deck', canPrint: true, slides: 6, slide: 1 }));
      await userEvent.click(screen.getByRole('button', { name: 'Present' }));
      // The keyboard is on the stage around the frame, not in the frame.
      const frame = screen.getByTitle('Preview');
      expect(document.activeElement).not.toBe(frame);
      expect(document.activeElement).toContainElement(frame);

      sent.mockClear();
      await userEvent.keyboard('{ArrowRight}{ArrowUp}{End}{Home}[Space]{PageDown}');
      await userEvent.keyboard('{Alt>}{ArrowLeft}{/Alt}{Control>}{End}{/Control}');
      expect(sent.mock.calls.map(([m]) => m)).toEqual(
        ['next', 'prev', 'last', 'first', 'next', 'next'].map(to => ({ type: 'slide', to })),
      );
    } finally {
      Object.defineProperty(HTMLElement.prototype, 'requestFullscreen', { configurable: true, value: original });
      started.mockRestore();
      sent.mockRestore();
    }
  });

  it('shows the stage before it asks for full screen, also when the source is shown', async () => {
    const hiddenAtRequest: Array<HTMLElement['hidden']> = [];
    const original = HTMLElement.prototype.requestFullscreen;
    Object.defineProperty(HTMLElement.prototype, 'requestFullscreen', {
      configurable: true,
      value(this: HTMLElement) {
        hiddenAtRequest.push(this.hidden);
        return Promise.resolve();
      },
    });
    try {
      await openTab();
      await userEvent.click(screen.getByRole('button', { name: 'Show the source' }));
      expect(screen.getByLabelText('Source')).toBeInTheDocument();
      await userEvent.click(screen.getByRole('button', { name: 'Present' }));
      expect(hiddenAtRequest).toEqual([false]);
      expect(screen.queryByLabelText('Source')).toBeNull();
      expect(document.activeElement).toContainElement(screen.getByTitle('Preview'));
    } finally {
      Object.defineProperty(HTMLElement.prototype, 'requestFullscreen', { configurable: true, value: original });
    }
  });

  it('does not poll while the panel is hidden', async () => {
    await openTab();
    act(() => useChatStore.setState({ panelVisible: false }));
    await act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS * 3); });
    expect(getBundle()).toHaveBeenCalledTimes(1);
  });

  it('shows the reason of a refused path', async () => {
    const { ApiError } = await import('../../api/hosted');
    getBundle().mockRejectedValue(new ApiError(422, JSON.stringify({
      detail: { code: 'no_entry', message: 'The folder has no index.html.' },
    })));
    await openTab();
    expect(screen.getByRole('alert')).toHaveTextContent('The folder has no index.html.');
    expect(screen.getByRole('button', { name: 'Try again' })).toBeInTheDocument();
  });

  it('says so when the files are larger than the limit', async () => {
    usePreviewStore.setState({ maxBytes: 10 });
    await openTab();
    expect(screen.getByRole('alert')).toHaveTextContent(/This preview needs .+ of files or more\. The limit is .+ MiB\./);
    expect(getFile()).not.toHaveBeenCalled();
    // The poll reads the description, and does not build the same state again.
    await act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS); });
    expect(getBundle()).toHaveBeenCalledTimes(2);
    expect(screen.getByRole('alert')).toHaveTextContent(/This preview needs/);
    // A change (here: of the files and of the limit) builds again.
    fingerprint = 'f2';
    usePreviewStore.setState({ maxBytes: 10 * 1024 * 1024 });
    await act(async () => { await vi.advanceTimersByTimeAsync(POLL_MS); });
    expect(screen.queryByRole('alert')).toBeNull();
  });
});

describe('the Preview tab on a phone', () => {
  let matchMedia: MockInstance<typeof window.matchMedia>;
  beforeEach(() => {
    const stub = window.matchMedia;
    matchMedia = vi.spyOn(window, 'matchMedia').mockImplementation(
      (query: string) => ({ ...stub(query), matches: query === MOBILE_QUERY }),
    );
  });
  afterEach(() => matchMedia.mockRestore());

  it('covers the chat as a named region and closes with its own button', async () => {
    await openTab();
    const region = screen.getByRole('region', { name: 'Preview' });
    expect(region).toBeVisible();
    expect(screen.getByTitle('Preview')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Close the panel' }));
    expect(useChatStore.getState().panelVisible).toBe(false);
  });
});

describe('helpers', () => {
  it('matches a file event to the bundle', () => {
    const folder = description();
    expect(fileEventNamesBundle(folder, '/ws/decks/demo/index.html')).toBe(true);
    expect(fileEventNamesBundle(folder, '/ws/decks/demo/new.css')).toBe(true);
    expect(fileEventNamesBundle(folder, '/ws/decks/demo-2/index.html')).toBe(false);
    const page = { ...folder, kind: 'page' as const, root_path: '/ws', entry: 'page.html', files: [{ path: 'page.html', size: 1, type: 'text/html' }] };
    expect(fileEventNamesBundle(page, '/ws/page.html')).toBe(true);
    expect(fileEventNamesBundle(page, '/ws/other.html')).toBe(false);
    const table = { ...folder, kind: 'csv' as const, path: 'data/cost.csv', root_path: '/ws/data', entry: 'index.html',
      files: [{ path: 'index.html', size: 1, type: 'text/html' }, { path: 'data.csv', size: 1, type: 'text/csv' }] };
    expect(fileEventNamesBundle(table, '/ws/data/cost.csv')).toBe(true);
    expect(fileEventNamesBundle(table, '/ws/data/other.csv')).toBe(false);
  });

  it('says how long ago', () => {
    expect(agoText(4_000)).toBe('4 s ago');
    expect(agoText(-5)).toBe('0 s ago');
    expect(agoText(3 * 60_000)).toBe('3 min ago');
    expect(agoText(2 * 3_600_000)).toBe('2 h ago');
    expect(agoText(5 * 86_400_000)).toBe('5 d ago');
  });
});

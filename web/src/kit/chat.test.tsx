import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MESSAGE_STEP, SharedChatPage } from './chat';
import { readChatText } from './chatData';
import { testWindow, type TestWindow } from './testWindow';
import sample from './testdata/chat-sample.json';

const CHANNEL = { channel: 'nerve-artifact', v: 1 };
const ARTIFACT = '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d';

/** jsdom loads no image: an image of the viewer loads at once at 640 × 480. */
class FakeImage {
  naturalWidth = 640;
  naturalHeight = 480;
  onload: (() => void) | null = null;
  set src(_value: string) {
    queueMicrotask(() => this.onload?.());
  }
}

let page: TestWindow;

beforeEach(() => {
  page = testWindow();
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  document.documentElement.removeAttribute('data-cui-theme');
});

function show(data: unknown = sample) {
  return render(<SharedChatPage data={readChatText(JSON.stringify(data))} win={page.win} />);
}

/** A chat of `count` messages, each one text block "Message <n>". */
function chatOf(count: number) {
  return {
    ...sample,
    messages: Array.from({ length: count }, (_, i) => ({
      role: i % 2 === 0 ? 'user' : 'assistant',
      blocks: [{ type: 'text', content: `Message ${i + 1}` }],
    })),
  };
}

const rows = () => document.querySelectorAll('.nk-chat-row').length;

/** The image that the figure of a diagram draws its picture with, once the figure asks for it. */
function pictureOf(figure: Element) {
  return waitFor(() => {
    const img = figure.querySelector('.rich-stage img');
    if (!img) throw new Error('no picture yet');
    return img;
  });
}

describe('the chat page', () => {
  it('draws the header: the title, the agent, who shared it and when, and the count', () => {
    show();
    expect(screen.getByRole('heading', { level: 1 })).toHaveTextContent('Cost report for the platform team');
    const header = screen.getByRole('banner');
    expect(header).toHaveTextContent('Nerve');
    expect(within(header).getByText(/^Shared by Alice Example on .*2026$/)).toBeInTheDocument();
    expect(within(header).getByText('4 messages')).toBeInTheDocument();
    expect(header).not.toHaveTextContent('One answer');
  });

  it('says when the page is one answer of a chat', () => {
    show({ ...sample, scope: 'answer', messages: sample.messages.slice(0, 2) });
    expect(within(screen.getByRole('banner')).getByText('One answer of a chat · 2 messages')).toBeInTheDocument();
  });

  it('draws the messages with the components of the chat, and names the people', () => {
    const { container } = show();
    expect(container.querySelectorAll('[data-role="user"]')).toHaveLength(2);
    expect(container.querySelectorAll('[data-role="assistant"]')).toHaveLength(2);
    expect(screen.getByText('Draw the flow of the cost report, please.')).toBeInTheDocument();
    const names = [...container.querySelectorAll('[data-attribution="message"]')].map(n => n.textContent);
    expect(names).toEqual(['Alice Example', 'Bob Example']);
    expect(screen.getByText('The report is ready.')).toBeInTheDocument();
    expect(screen.getByText('Scheduled wakeup')).toBeInTheDocument();
    // The avatar of the agent: the first letter of its name, no icon file.
    expect(container.querySelector('img[src="/favicon.ico"]')).toBeNull();
  });

  it('shows the images of the bundle, and a file by its name and why the share has no copy', () => {
    const { container } = show();
    const src = (selector: string) => [...container.querySelectorAll(selector)].map(img => img.getAttribute('src'));
    expect(src('a[data-lightbox] img')).toEqual(['images/1.png', 'images/2.png']);
    // Every image of the page is a file of the bundle: the image blocks and the picture of the diagram.
    expect(src('.nk-chat img')).toEqual(['images/1.png', 'pictures/1.svg', 'images/2.png']);
    expect(screen.getByAltText('screen.png').closest('a')).toHaveAttribute('data-lightbox', 'images/1.png');
    // A user upload, and a file that the agent sent from outside the workspace.
    for (const [name, note] of [['costs.xlsx', 'File not included in the share.'], ['report.pdf', 'The file could not be included.']]) {
      const file = screen.getByText(name).parentElement!;
      expect(file).toHaveTextContent(`${name}${note}`);
      expect(file.closest('a')).toBeNull();
    }
    expect(container.querySelector('a[download]')).toBeNull();
  });

  it('says for each note of a file why the share has no copy of it', () => {
    const file = (filename: string, note: string) => ({ type: 'file', url: '', filename, note });
    show({
      ...sample,
      messages: [
        { role: 'user', blocks: [file('upload.zip', 'not_included'), file('gone.csv', 'missing')] },
        { role: 'assistant', blocks: [file('far.log', 'outside'), file('odd.txt', 'deleted'), file('gone.png', 'missing')] },
      ],
    });
    const line = (name: string) => screen.getByText(name).parentElement!.textContent;
    expect(line('upload.zip')).toBe('upload.zipFile not included in the share.');
    expect(line('gone.csv')).toBe('gone.csvThe file was not there when the chat was shared.');
    expect(line('far.log')).toBe('far.logThe file could not be included.');
    expect(line('odd.txt')).toBe('odd.txtFile not included in the share.');
    expect(line('gone.png')).toBe('gone.pngThe file was not there when the chat was shared.');
  });

  it('opens an image in the image viewer of the chat, without Open original or Download', async () => {
    vi.stubGlobal('Image', FakeImage);
    show();
    await userEvent.click(screen.getByAltText('screen.png'));
    const viewer = await screen.findByRole('dialog');
    expect(within(viewer).getByText('screen.png')).toBeInTheDocument();
    expect(within(viewer).queryByRole('link')).toBeNull();
  });

  it('rolls up the tool calls, and an opened call is one line: no input, no output', async () => {
    show();
    const line = screen.getByRole('button', { name: /^Ran 1 command, read 1 file, searched once\s*·\s*1 failed/ });
    expect(line).toHaveAttribute('aria-expanded', 'false');
    await userEvent.click(line);
    const calls = [...document.querySelectorAll('[data-tool-call]')].map(c => c.textContent);
    expect(calls).toEqual(['Bashdone', 'Readfailed', 'Grepdid not finish']);
    expect(screen.queryByText(/Input|Result/)).toBeNull();
  });

  it('shows no call as running: a call stored as running did not finish, with no spinner', async () => {
    const grep = (i: number, status: string) => ({ type: 'tool_call', toolUseId: `g${i}`, tool: 'Grep', input: {}, status });
    show({
      ...sample,
      messages: [{
        role: 'assistant',
        blocks: [
          { type: 'text', content: 'Searching.' },
          { type: 'tool_call', toolUseId: 'b1', tool: 'Bash', input: {}, status: 'running' },
          ...[0, 1, 2, 3].map(i => grep(i, 'complete')),
          grep(4, 'running'),
        ],
      }],
    });
    const line = screen.getByRole('button', { name: /^Ran 1 command, searched 5 times$/ });
    expect(screen.queryByText('Running')).toBeNull();
    await userEvent.click(line);
    // The group of the five searches keeps the last 3 in view behind its collapse bar.
    expect(screen.getByRole('button', { name: /Show 2 more/ })).toBeInTheDocument();
    expect(document.querySelector('svg.lucide-loader-circle')).toBeNull();
    expect([...document.querySelectorAll('[data-tool-call]')].map(c => c.textContent))
      .toEqual(['Bashdid not finish', 'Grepdone', 'Grepdone', 'Grepdid not finish']);
  });

  it('reads and writes no storage, also as a page at the top level', async () => {
    // jsdom is a page at the top level, with an origin and working storage.
    const used: string[] = [];
    const kept = (['localStorage', 'sessionStorage'] as const).map(name => {
      const descriptor = Object.getOwnPropertyDescriptor(window, name)!;
      const storage = window[name];
      Object.defineProperty(window, name, {
        configurable: true,
        get: () => {
          used.push(name);
          return storage;
        },
      });
      return [name, descriptor] as const;
    });
    try {
      const { container } = show();
      const figure = container.querySelector<HTMLElement>('[data-rich-kind="mermaid"]')!;
      const picture = await pictureOf(figure);
      act(() => { fireEvent.load(picture); });
      expect(await within(figure).findByRole('img', { name: 'Rendered mermaid' })).toBeInTheDocument();
      await userEvent.click(screen.getByRole('button', { name: /^Ran 1 command/ }));
      expect(used).toEqual([]);
    } finally {
      for (const [name, descriptor] of kept) Object.defineProperty(window, name, descriptor);
    }
  });

  it('never shows the input or the output of a call', async () => {
    show({
      ...sample,
      messages: [{
        role: 'assistant',
        blocks: [{ type: 'tool_call', toolUseId: 't1', tool: 'Bash', input: { command: 'cat notes' }, status: 'complete', result: 'the output' }],
      }],
    });
    expect(document.querySelector('[data-tool-call]')).toHaveTextContent('Bashdone');
    expect(document.body).not.toHaveTextContent('cat notes');
    expect(document.body).not.toHaveTextContent('the output');
  });

  it('shows the picture of a diagram, with its source one click away', async () => {
    const { container } = show();
    const figure = container.querySelector('[data-rich-kind="mermaid"]')!;
    const picture = await pictureOf(figure);
    expect(picture).toHaveAttribute('src', 'pictures/1.svg');
    act(() => { fireEvent.load(picture); });
    expect(await within(figure as HTMLElement).findByRole('img', { name: 'Rendered mermaid' })).toBeInTheDocument();
    await userEvent.click(within(figure as HTMLElement).getByRole('button', { name: 'Source' }));
    expect(figure.querySelector('pre code')).toHaveTextContent('graph TD; A-->B');
    expect(within(figure as HTMLElement).getByRole('button', { name: 'Rendered' })).toBeInTheDocument();
    // No download, no copy: a frame of the kit cannot start one.
    expect(screen.queryByRole('button', { name: /Download SVG|Download PNG|Copy/ })).toBeNull();
  });

  it('shows a diagram block without a picture as code', () => {
    const { container } = show();
    expect(container.querySelector('[data-rich-kind="vega-lite"]')).toBeNull();
    expect(container.querySelector('code.language-vega-lite')).toHaveTextContent('{"mark": "bar"}');
  });

  it('shows the source of a picture whose file does not load', async () => {
    const { container } = show();
    const figure = container.querySelector<HTMLElement>('[data-rich-kind="mermaid"]')!;
    const picture = await pictureOf(figure);
    act(() => { fireEvent.error(picture); });
    expect(await within(figure).findByRole('status')).toHaveTextContent(
      "Couldn't render this mermaid: the picture file did not load. Showing the source.",
    );
    expect(figure.querySelector('pre code')).toHaveTextContent('graph TD; A-->B');
  });

  it('shows a widget as code, with a line that says so', () => {
    const { container } = show();
    expect(container.querySelector('code.language-widget')).toHaveTextContent('<button>Hi</button>');
    expect(screen.getByText('A widget is not shown in a shared chat.')).toBeInTheDocument();
    expect(container.querySelector('iframe')).toBeNull();
  });

  it('shows a link as text with its address, and an image of a text as its alt text', () => {
    const { container } = show();
    expect(screen.getByText('the docs').parentElement).toHaveTextContent('the docs (https://example.test/docs)');
    expect(container.querySelector('a[href^="https:"]')).toBeNull();
    const image = container.querySelector('[data-remote-image]')!;
    expect(image).toHaveTextContent('a chart');
    expect(image).toHaveAttribute('title', 'Not loaded: a shared chat does not show the images of a text');
    expect(container.querySelector('img[src^="https:"]')).toBeNull();
  });

  it('draws a published artifact as the card of the chat; Open asks the host for that artifact only', async () => {
    show();
    const card = screen.getByRole('group', { name: 'Published artifact: Cost report' });
    expect(card).toHaveTextContent('version 3');
    expect(card).toHaveTextContent(`https://artifacts.example.test/t/acme/a/${ARTIFACT}`);
    expect(within(card).queryByRole('link')).toBeNull();
    expect(document.querySelector('iframe')).toBeNull();
    await userEvent.click(within(card).getByRole('button', { name: 'Open' }));
    expect(page.posted.filter(p => p.message.type === 'open')).toEqual([
      { message: { ...CHANNEL, type: 'open', artifact: ARTIFACT }, target: '*' },
    ]);
  });

  it('offers no Open for an artifact address without an artifact ID, and no card for a result that does not parse', () => {
    const publish = (result: string) => ({
      type: 'tool_call', toolUseId: result, tool: 'publish_artifact', input: {}, status: 'complete', result,
    });
    show({
      ...sample,
      messages: [{
        role: 'assistant',
        blocks: [
          publish('Published "Notes" as version 1.\nViewer address: https://artifacts.example.test/t/acme/other'),
          { type: 'text', content: 'between' },
          publish('Not published: the bundle is too large'),
        ],
      }],
    });
    const card = screen.getByRole('group', { name: 'Published artifact: Notes' });
    expect(within(card).queryByRole('button')).toBeNull();
    expect(screen.getAllByRole('group')).toHaveLength(1);
    expect([...document.querySelectorAll('[data-tool-call]')].map(c => c.textContent)).toEqual(['publish_artifactdone']);
  });

  it('says what the share left out', () => {
    show();
    expect(screen.getByRole('contentinfo')).toHaveTextContent('Not in this share: 2 files, 1 widget.');
    show({ ...sample, leftOut: { files: 0, images: 0, widgets: 0 } });
    expect(screen.getAllByRole('contentinfo')).toHaveLength(1);
  });

  it(`draws the first ${MESSAGE_STEP} messages, and ${MESSAGE_STEP} more on request`, async () => {
    show(chatOf(500));
    expect(rows()).toBe(100);
    expect(screen.getByText('Message 100')).toBeInTheDocument();
    expect(screen.queryByText('Message 101')).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Show more messages (400 more)' }));
    expect(rows()).toBe(200);
    for (let left = 300; left > 0; left -= 100) {
      await userEvent.click(screen.getByRole('button', { name: `Show more messages (${left} more)` }));
    }
    expect(rows()).toBe(500);
    expect(screen.queryByRole('button', { name: /Show more messages/ })).toBeNull();
  });

  it('draws the next messages when the end of the list comes near', () => {
    const observed: Element[] = [];
    class FakeObserver {
      private callback: IntersectionObserverCallback;
      constructor(callback: IntersectionObserverCallback) {
        this.callback = callback;
      }
      observe(target: Element) {
        observed.push(target);
        // The sentinel stays in view until the last message is drawn.
        this.callback([{ isIntersecting: true, target } as IntersectionObserverEntry], this as unknown as IntersectionObserver);
      }
      disconnect() {}
    }
    vi.stubGlobal('IntersectionObserver', FakeObserver);
    show(chatOf(500));
    expect(rows()).toBe(500);
    expect(observed).toHaveLength(4);
  });

  it('says ready as a chat page that can print, and asks the host for the download', async () => {
    show();
    expect(page.of('ready')).toEqual([{ ...CHANNEL, type: 'ready', kind: 'chat', canPrint: true }]);
    await userEvent.click(screen.getByRole('button', { name: 'Download' }));
    expect(page.of('download')).toEqual([{ ...CHANNEL, type: 'download' }]);
    expect(document.querySelector('a[download]')).toBeNull();
  });

  it('draws every message before it prints', async () => {
    show(chatOf(500));
    expect(rows()).toBe(100);
    act(() => page.say({ ...CHANNEL, type: 'print' }));
    expect(rows()).toBe(500);
    await waitFor(() => expect(page.print).toHaveBeenCalledTimes(1));
  });

  it('has the image of every picture in the page at once after the browser asks to print', () => {
    // 500 messages, every second one with a diagram; 200 pictures, so some sources repeat.
    const data = chatOf(500);
    data.messages = data.messages.map((message, i) => (message.role === 'assistant'
      ? { ...message, blocks: [{ type: 'text', content: `Step ${i}:\n\n\`\`\`mermaid\ngraph TD; N${i % 200}\n\`\`\`` }] }
      : message));
    data.pictures = Array.from({ length: 200 }, (_, n) => ({ kind: 'mermaid', source: `graph TD; N${n}`, src: `pictures/${n + 1}.svg` }));
    const { container } = show(data);
    expect(container.querySelectorAll('.rich-stage img')).toHaveLength(50);
    act(() => { page.win.dispatchEvent(new Event('beforeprint')); });
    const pictures = [...container.querySelectorAll('[data-rich-kind="mermaid"]')];
    expect(pictures).toHaveLength(250);
    const sources = pictures.map(figure => figure.querySelector('.rich-stage img')?.getAttribute('src'));
    expect(sources).toEqual(Array.from({ length: 250 }, (_, k) => `pictures/${((2 * k + 1) % 200) + 1}.svg`));
    expect(container.querySelector('img[loading="lazy"]')).toBeNull();
    // Every row is drawn: no row skips its layout, so no image waits for it.
    expect(container.querySelector('.nk-chat')).toHaveAttribute('data-all-drawn');
  });

  it('draws every message when the browser prints by itself', () => {
    show(chatOf(500));
    act(() => { page.win.dispatchEvent(new Event('beforeprint')); });
    expect(rows()).toBe(500);
    expect(page.print).not.toHaveBeenCalled();
  });

  it('follows the theme of the system', () => {
    vi.spyOn(window, 'matchMedia').mockImplementation(query => ({
      matches: query === '(prefers-color-scheme: dark)',
      media: query,
      onchange: null,
      addListener: () => {},
      removeListener: () => {},
      addEventListener: () => {},
      removeEventListener: () => {},
      dispatchEvent: () => false,
    }));
    show();
    expect(document.documentElement).toHaveAttribute('data-cui-theme', 'dark');
  });

  it('says why it has no chat, and cannot print', () => {
    render(<SharedChatPage data={readChatText('{}')} win={page.win} />);
    expect(screen.getByText('This page has no shared chat.')).toBeInTheDocument();
    expect(page.of('ready')).toEqual([{ ...CHANNEL, type: 'ready', kind: 'chat', canPrint: false }]);
  });
});

import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { SharedChatPage } from './chat';
import { CHAT_BLOCK_ID, readChatData, readChatText } from './chatData';
import { testWindow } from './testWindow';
import golden from './testdata/chat-export.json';
import entryPage from './testdata/chat-export.html?raw';

/**
 * The export of the runtime, drawn by the chat page. The runtime writes
 * both files from one synthetic chat (`tests/test_chat_share.py`, the
 * golden export): `chat-export.json` is the data, `chat-export.html` the
 * entry page of the bundle with the same data in its data block.
 */

const ARTIFACT = '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d';

/** The entry page of the export as a document, as the browser parses it. */
const parsed = () => new DOMParser().parseFromString(entryPage, 'text/html');

afterEach(() => {
  vi.restoreAllMocks();
  document.documentElement.removeAttribute('data-cui-theme');
});

function show() {
  const page = testWindow();
  const view = render(<SharedChatPage data={readChatData(parsed())} win={page.win} />);
  return { ...view, page };
}

describe('the export of the runtime on the chat page', () => {
  it('reads the data block of the entry page as the exported data', () => {
    const data = readChatData(parsed());
    expect('chat' in data).toBe(true);
    expect(data).toEqual(readChatText(JSON.stringify(golden)));
  });

  it('draws the header, the people and the texts', () => {
    const { container } = show();
    expect(screen.getByRole('heading', { level: 1 })).toHaveTextContent('Q3 review chat');
    const header = screen.getByRole('banner');
    expect(header).toHaveTextContent('Atlas');
    expect(within(header).getByText(/^Shared by Alice on .*2026$/)).toBeInTheDocument();
    expect(within(header).getByText('4 messages')).toBeInTheDocument();
    expect([...container.querySelectorAll('[data-attribution="message"]')].map(n => n.textContent))
      .toEqual(['Alice', 'Bob']);
    expect(screen.getByText('Plan the Q3 review. Here is the whiteboard.')).toBeInTheDocument();
    expect(screen.getByText('Scheduled wakeup')).toBeInTheDocument();
    // A text that the data block holds escaped is text, not markup.
    expect(screen.getByText('</script><!--').tagName).toBe('CODE');
  });

  it('draws each tool call as one line, without its input or its output', async () => {
    show();
    await userEvent.click(screen.getByRole('button', { name: /^Read 1 file, ran 1 command\s*·\s*1 failed/ }));
    expect([...document.querySelectorAll('[data-tool-call]')].map(c => c.textContent))
      .toEqual(['Readdone', 'Bashfailed']);
    expect(screen.queryByText(/Input|Result/)).toBeNull();
  });

  it('shows the images of the bundle, and each file that is not in it by its name', () => {
    const { container } = show();
    // Pictures are images too; the picture test below checks them.
    expect([...container.querySelectorAll('img[src^="images/"]')].map(img => img.getAttribute('src')))
      .toEqual(['images/1.png', 'images/2.svg']);
    expect(screen.getByAltText('whiteboard.png').closest('a')).toHaveAttribute('data-lightbox', 'images/1.png');
    // Each note of the export has its own sentence on the page.
    for (const [name, note] of [
      ['budget.xlsx', 'File not included in the share.'],
      ['lost.png', 'The file was not there when the chat was shared.'],
      ['outside.png', 'The file could not be included.'],
    ]) {
      const file = screen.getByText(name).parentElement!;
      expect(file.textContent).toBe(`${name}${note}`);
      expect(file.closest('a')).toBeNull();
    }
    expect(screen.getByText('Not in this share: 1 file, 2 images, 1 widget.')).toBeInTheDocument();
  });

  it('shows the picture of the diagram that has one, and the other blocks as code', async () => {
    const { container } = show();
    const figures = container.querySelectorAll('[data-rich-kind]');
    expect([...figures].map(f => f.getAttribute('data-rich-kind'))).toEqual(['mermaid']);
    const figure = figures[0] as HTMLElement;
    const picture = await waitFor(() => {
      const img = figure.querySelector('.rich-stage img');
      if (!img) throw new Error('no picture yet');
      return img;
    });
    expect(picture).toHaveAttribute('src', 'pictures/1.svg');
    act(() => { fireEvent.load(picture); });
    expect(await within(figure).findByRole('img', { name: 'Rendered mermaid' })).toBeInTheDocument();
    // No picture: the vegalite block, and the diagram in a list, are code.
    const codes = [...container.querySelectorAll('pre code')].map(code => code.textContent);
    expect(codes).toEqual(expect.arrayContaining(['{"mark": "bar"}', 'graph LR; A-->B', '<button>Vote</button>']));
    expect(screen.getByText('A widget is not shown in a shared chat.')).toBeInTheDocument();
    expect(container.querySelector('[data-remote-image]')).toHaveTextContent('sketch');
  });

  it('draws the published artifact as the card of the chat, and Open asks for it', async () => {
    const { page } = show();
    const card = screen.getByRole('group', { name: 'Published artifact: Q3 review' });
    expect(card).toHaveTextContent('version 2');
    expect(card).toHaveTextContent(`https://artifacts.example.test/t/x/a/${ARTIFACT}`);
    await userEvent.click(within(card).getByRole('button', { name: 'Open' }));
    expect(page.of('open')).toEqual([{ channel: 'nerve-artifact', v: 1, type: 'open', artifact: ARTIFACT }]);
  });
});

describe('the entry page of the runtime', () => {
  afterEach(() => {
    vi.resetModules();
    delete (document as { readyState?: string }).readyState;
    document.head.innerHTML = '';
    document.body.innerHTML = '';
    document.title = '';
  });

  it('names both kit files in its head and draws when its deferred script runs', async () => {
    const doc = parsed();
    const style = doc.head.querySelector('link[rel="stylesheet"]');
    const script = doc.head.querySelector('script[src]');
    expect(style?.getAttribute('href')).toBe('nerve-kit/chat.css');
    expect(script?.getAttribute('src')).toBe('nerve-kit/chat.js');
    expect(script?.hasAttribute('defer')).toBe(true);
    expect([...doc.body.children].map(e => e.id)).toEqual([CHAT_BLOCK_ID, 'nerve-kit-page']);

    // The page as the browser has it when a deferred script runs: parsed,
    // before DOMContentLoaded. The script element itself is left out: the
    // spec loads the entry module in its place.
    for (const node of [...doc.head.children]) if (node !== script) document.head.append(document.importNode(node, true));
    for (const node of [...doc.body.children]) document.body.append(document.importNode(node, true));
    Object.defineProperty(document, 'readyState', { configurable: true, get: () => 'interactive' });

    vi.resetModules();
    await import('./entries/chat');

    const root = document.getElementById('nerve-kit-page')!;
    expect(await within(root).findByRole('heading', { level: 1 })).toHaveTextContent('Q3 review chat');
    expect(root.querySelectorAll('.nk-chat-row')).toHaveLength(4);
    expect(document.title).toBe('Q3 review chat');
  });
});

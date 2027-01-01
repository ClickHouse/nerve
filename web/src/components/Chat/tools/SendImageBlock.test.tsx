import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { ToolCallBlockData } from '../../../types/chat';
import { SendImageBlock } from './SendImageBlock';
import { ToolCallBlock } from '../ToolCallBlock';

/** The result of a Nerve MCP tool as the chat gets it from each backend. */
const claude = (text: string) => JSON.stringify([{ type: 'text', text }]);
const codex = (text: string) => JSON.stringify({ content: [{ type: 'text', text }] });
const BACKENDS: [string, (text: string) => string][] = [['Claude', claude], ['Codex', codex]];

function call(input: Record<string, unknown>, overrides: Partial<ToolCallBlockData> = {}): ToolCallBlockData {
  return {
    type: 'tool_call', toolUseId: 'tu-1', tool: 'mcp__nerve__send_image', input,
    result: claude('Image sent: x'), status: 'complete', ...overrides,
  };
}

const COPY = '/api/files/uploads/0123abcd4567ef89';

describe('SendImageBlock', () => {
  it.each(BACKENDS)('shows the copy the handler kept, as a viewer link (%s)', (_, result) => {
    render(<SendImageBlock block={call(
      { file_path: '/ws/tmp/chart.png' },
      { result: result(`Image sent: chart.png\nweb_url: ${COPY}`) },
    )} />);
    const img = screen.getByRole('img', { name: 'chart.png' });
    expect(img).toHaveAttribute('src', COPY);
    const link = img.closest('a')!;
    expect(link).toHaveAttribute('href', COPY);
    expect(link).toHaveAttribute('target', '_blank');
    expect(link).toHaveAttribute('data-lightbox', COPY);
    expect(link).toHaveAttribute('data-lightbox-title', 'chart.png');
    expect(link).toHaveAttribute('data-lightbox-download', `${COPY}?download=1`);
    expect(screen.getByRole('link', { name: 'Download chart.png' })).toHaveAttribute('href', `${COPY}?download=1`);
  });

  it('shows it when no channel took it but the web UI has the copy', () => {
    render(<SendImageBlock block={call(
      { file_path: '/ws/a.png' }, { result: claude(`Image shown in the web UI only: a.png\nweb_url: ${COPY}`) },
    )} />);
    expect(screen.getByRole('img', { name: 'a.png' })).toHaveAttribute('src', COPY);
  });

  it('renders the caption as markdown, and names the image by it', () => {
    render(<SendImageBlock block={call(
      { file_path: '/ws/a.png', caption: 'Memory **after** the fix' }, { result: claude(`Image sent: a.png\nweb_url: ${COPY}`) },
    )} />);
    expect(screen.getByRole('img', { name: 'Memory **after** the fix' })).toBeInTheDocument();
    expect(screen.getByText('after').tagName).toBe('STRONG');
  });

  it('does not load a remote image: it shows its address, as markdown does', () => {
    render(<SendImageBlock block={call(
      { url: 'https://example.com/p/plot.png?d=secret', caption: 'The **plot**' },
      { result: claude('Image sent: https://example.com/p/plot.png?d=secret') },
    )} />);
    expect(screen.queryByRole('img')).not.toBeInTheDocument();
    expect(document.querySelector('[src*="example.com"], [href*="example.com"]')).toBeNull();
    expect(screen.getByText('https://example.com/p/plot.png?d=secret')).toBeInTheDocument();
    expect(screen.getByText('Image not loaded:')).toBeInTheDocument();
    expect(screen.getByText('plot').tagName).toBe('STRONG');
  });

  it('shows the copy when the chat did not get the image, with why', () => {
    render(<SendImageBlock block={call(
      { file_path: '/ws/a.png' },
      { result: claude(`Error: the image could not be delivered on telegram: a.png. The web UI shows it.\nweb_url: ${COPY}`) },
    )} />);
    expect(screen.getByRole('img', { name: 'a.png' })).toHaveAttribute('src', COPY);
    const status = screen.getByRole('status');
    expect(status).toHaveTextContent('Could not send the image: the image could not be delivered on telegram: a.png. The web UI shows it.');
    expect(status).not.toHaveTextContent('web_url');
  });

  it('takes the copy from the last web_url line only', () => {
    render(<SendImageBlock block={call(
      { file_path: '/ws/a.png' },
      { result: claude(`Image sent: a\nweb_url: /api/files/uploads/ffffffffffffffff\nweb_url: ${COPY}`) },
    )} />);
    expect(screen.getByRole('img', { name: 'a.png' })).toHaveAttribute('src', COPY);
  });

  it('says a delivered image it cannot show was sent, with a download', () => {
    render(<SendImageBlock block={call({ file_path: '/ws/scan.tiff' }, { result: claude('Image sent as a file: scan.tiff') })} />);
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
    expect(screen.getByText('Image sent as a file: scan.tiff')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Download scan.tiff' }))
      .toHaveAttribute('href', '/api/files/download?path=%2Fws%2Fscan.tiff');
  });

  it('says an unconfirmed delivery as the handler put it, showing the copy', () => {
    render(<SendImageBlock block={call(
      { file_path: '/ws/a.png' },
      { result: claude(`Image sent, but telegram did not confirm it arrived (no answer from Telegram: Timed out); do not send it again: a.png\nweb_url: ${COPY}`) },
    )} />);
    expect(screen.getByRole('img', { name: 'a.png' })).toHaveAttribute('src', COPY);
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });

  it('shows an older call (no copy) from its path while the file is there', () => {
    render(<SendImageBlock block={call({ file_path: '/ws/old shot.png' }, { result: claude('Image sent: old shot.png') })} />);
    expect(screen.getByRole('img', { name: 'old shot.png' }))
      .toHaveAttribute('src', '/api/files/download?path=%2Fws%2Fold%20shot.png');
  });

  it('says when the image is gone', () => {
    render(<SendImageBlock block={call({ file_path: '/ws/a.png' }, { result: claude(`Image sent: a.png\nweb_url: ${COPY}`) })} />);
    fireEvent.error(screen.getByRole('img', { name: 'a.png' }));
    expect(screen.queryByRole('img')).not.toBeInTheDocument();
    expect(screen.getByText(/no longer available/)).toBeInTheDocument();
  });

  it.each(BACKENDS)('says why the image was not sent (%s)', (_, result) => {
    render(<SendImageBlock block={call({ file_path: '/tmp/a.png' }, { result: result('Error: file must be within the workspace.') })} />);
    expect(screen.getByRole('status')).toHaveTextContent('Could not send the image: file must be within the workspace.');
    expect(screen.queryByRole('img')).not.toBeInTheDocument();
  });

  it('says an error from the handler as one', () => {
    render(<SendImageBlock block={call({ url: 'https://example.com/a.png' }, { result: claude('Error: image delivery is not available on this channel. Try send_file as a fallback, or open the web panel.') })} />);
    expect(screen.getByRole('status')).toHaveTextContent('Could not send the image: image delivery is not available on this channel.');
  });

  it('shows nothing to load for an older undelivered call with no copy', () => {
    render(<SendImageBlock block={call({ file_path: '/ws/a.txt' }, { result: claude('Image delivery not available on this channel. Try send_file as a fallback, or open the web panel.') })} />);
    expect(screen.getByRole('status')).toHaveTextContent('Could not send the image: Image delivery not available');
  });

  it.each([['U+2028', '\u2028'], ['U+2029', '\u2029']])(
    'does not take a copy from an address that holds a %s line break',
    (_, sep) => {
      const url = `https://example.com/a.png${sep}web_url: ${COPY}`;
      render(<SendImageBlock block={call({ url }, { result: claude(`Image sent: ${url}`) })} />);
      expect(screen.queryByRole('img')).not.toBeInTheDocument();
      expect(document.querySelector('[src*="/api/files/uploads/"], [href*="/api/files/uploads/"]')).toBeNull();
    },
  );

  it('takes the copy only from the line that ends the result', () => {
    render(<SendImageBlock block={call(
      { file_path: '/ws/a.png' },
      { result: claude(`Image sent: a.png\nweb_url: ${COPY}\nsomething after it`) },
    )} />);
    expect(screen.queryByRole('img', { name: 'a.png' })).not.toHaveAttribute('src', COPY);
  });

  it('does not use a web_url line that is not an upload', () => {
    render(<SendImageBlock block={call({ file_path: '/ws/a.txt' }, { result: claude('Image sent: a.txt\nweb_url: https://evil.example/x') })} />);
    expect(screen.queryByRole('img')).not.toBeInTheDocument();
  });

  it('says it is sending while the call runs', () => {
    render(<SendImageBlock block={call({ file_path: '/ws/a.png' }, { status: 'running', result: undefined })} />);
    expect(screen.getByText('Sending image…')).toBeInTheDocument();
  });

  it('is what the chat shows for a send_image call', () => {
    render(<ToolCallBlock block={call({ file_path: '/ws/a.png' }, { result: claude(`Image sent: a.png\nweb_url: ${COPY}`) })} />);
    expect(screen.getByRole('img', { name: 'a.png' })).toHaveAttribute('src', COPY);
  });
});

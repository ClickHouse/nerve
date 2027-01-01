import { fireEvent, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import type { ToolCallBlockData } from '../../../types/chat';
import { ImageViewerHost } from '../../ImageViewer/ImageViewerHost';
import { SendFileBlock } from './SendFileBlock';

/** jsdom loads no image: this one loads at once, with a fixed size. */
class LoadedImage {
  naturalWidth = 640;
  naturalHeight = 480;
  onload: (() => void) | null = null;
  onerror: (() => void) | null = null;
  set src(_: string) {
    queueMicrotask(() => this.onload?.());
  }
}

/** The result of a Nerve MCP tool as the chat gets it from each backend. */
const claude = (text: string) => JSON.stringify([{ type: 'text', text }]);
const codex = (text: string) => JSON.stringify({ content: [{ type: 'text', text }] });
const BACKENDS: [string, (text: string) => string][] = [['Claude', claude], ['Codex', codex]];

function call(filePath: string, overrides: Partial<ToolCallBlockData> = {}): ToolCallBlockData {
  return {
    type: 'tool_call', toolUseId: 'tu-1', tool: 'mcp__nerve__send_file', input: { file_path: filePath },
    result: claude('Sent file: x (1 bytes)'), status: 'complete', ...overrides,
  };
}

const DOWNLOAD = '/api/files/download?path=%2Fws%2Fshots%2Fchart%20one.png';

describe('SendFileBlock', () => {
  it.each(BACKENDS)('shows an image file in the chat, with its name and a download link (%s)', (_, result) => {
    render(<SendFileBlock block={call('/ws/shots/chart one.png', { result: result('Sent file: chart one.png (2,048 bytes)') })} />);
    expect(screen.getByRole('img', { name: 'chart one.png' })).toHaveAttribute('src', DOWNLOAD);
    expect(screen.getByRole('link', { name: 'Download chart one.png' })).toHaveAttribute('href', DOWNLOAD);
  });

  it('opens the image in the image viewer, with its download', async () => {
    vi.stubGlobal('Image', LoadedImage);
    try {
      render(<><ImageViewerHost /><SendFileBlock block={call('/ws/shots/chart one.png')} /></>);
      await userEvent.click(screen.getByRole('link', { name: 'chart one.png' }));
      const dialog = await screen.findByRole('dialog', { name: 'chart one.png' });
      expect(dialog.querySelector('img')).toHaveAttribute('src', DOWNLOAD);
      expect(within(dialog).getByRole('link', { name: 'Download' })).toHaveAttribute('href', DOWNLOAD);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  const COPY = '/api/files/uploads/0123456789abcdef';
  const KEPT = 'Sent file: chart one.png (2,048 bytes). The chat keeps copy 0123456789abcdef.';

  it.each(BACKENDS)('shows the copy that the call kept, with its download (%s)', (_, result) => {
    render(<SendFileBlock block={call('/ws/shots/chart one.png', { result: result(KEPT) })} />);
    expect(screen.getByRole('img', { name: 'chart one.png' })).toHaveAttribute('src', COPY);
    expect(screen.getByRole('link', { name: 'Download chart one.png' })).toHaveAttribute('href', `${COPY}?download=1`);
  });

  it('opens the copy in the image viewer', async () => {
    vi.stubGlobal('Image', LoadedImage);
    try {
      render(<><ImageViewerHost /><SendFileBlock block={call('/ws/shots/chart one.png', { result: claude(KEPT) })} /></>);
      await userEvent.click(screen.getByRole('link', { name: 'chart one.png' }));
      const dialog = await screen.findByRole('dialog', { name: 'chart one.png' });
      expect(dialog.querySelector('img')).toHaveAttribute('src', COPY);
      expect(within(dialog).getByRole('link', { name: 'Download' })).toHaveAttribute('href', `${COPY}?download=1`);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('shows each of two sends of one path as its own copy', () => {
    const first = call('/ws/a.png', { toolUseId: 'tu-1', result: claude('Sent file: a.png (3 bytes). The chat keeps copy 1111111111111111.') });
    const second = call('/ws/a.png', { toolUseId: 'tu-2', result: claude('Sent file: a.png (4 bytes). The chat keeps copy 2222222222222222.') });
    render(<><SendFileBlock block={first} /><SendFileBlock block={second} /></>);
    expect(screen.getAllByRole('img', { name: 'a.png' }).map((img) => img.getAttribute('src'))).toEqual([
      '/api/files/uploads/1111111111111111', '/api/files/uploads/2222222222222222',
    ]);
  });

  it('takes no copy from the file name', () => {
    const name = 'x The chat keeps copy 0123456789abcdef..png';
    render(<SendFileBlock block={call(`/ws/${name}`, { result: claude(`Sent file: ${name} (3 bytes)`) })} />);
    expect(screen.getByRole('img', { name })).toHaveAttribute('src', `/api/files/download?path=${encodeURIComponent(`/ws/${name}`)}`);
  });

  it.each([
    ['report.csv', 'Sent file: report.csv (3,174 bytes)', 'Table, 3.1 KB'],
    ['notes (5 bytes).md', 'File ready: notes (5 bytes).md (12 bytes). Open the web panel to download.', 'Text, 12 B'],
    ['two (75 bytes)\nparts.csv', 'Sent file: two (75 bytes)\nparts.csv (4,000 bytes)', 'Table, 3.9 KB'],
    ['archive.tar.zst', 'Kept (20 bytes)', 'Archive'],
  ])('shows %s as a download card with its kind, and its size when the result has it', (name, result, detail) => {
    render(<SendFileBlock block={call(`/ws/${name}`, { result: claude(result) })} />);
    expect(screen.queryByRole('img')).not.toBeInTheDocument();
    const card = screen.getByRole('link', { name });
    expect(card).toHaveAttribute('download', name);
    expect(card).toHaveAccessibleDescription(detail);
  });

  it('shows a download card when the image does not load', () => {
    render(<SendFileBlock block={call('/ws/gone.webp')} />);
    fireEvent.error(screen.getByRole('img', { name: 'gone.webp' }));
    expect(screen.queryByRole('img')).not.toBeInTheDocument();
    expect(screen.getByRole('link', { name: /gone\.webp/ })).toHaveAttribute('download', 'gone.webp');
  });

  it.each(BACKENDS)('says why the file was not sent, with no link (%s)', (_, result) => {
    render(<SendFileBlock block={call('/tmp/a.png', { result: result('Error: file must be within the workspace.') })} />);
    expect(screen.getByRole('status')).toHaveTextContent('Could not send a.png: file must be within the workspace.');
    expect(screen.queryByRole('link')).not.toBeInTheDocument();
    expect(screen.queryByRole('img')).not.toBeInTheDocument();
  });

  it.each(BACKENDS)('says that a failed call sent nothing, with the text of the reason (%s)', (_, result) => {
    render(<SendFileBlock block={call('/ws/a.png', { result: result('Tool timed out'), isError: true })} />);
    expect(screen.getByRole('status')).toHaveTextContent(/^Could not send a\.png: Tool timed out$/);
  });

  it('says that a failed call sent nothing, with a reason in plain text', () => {
    render(<SendFileBlock block={call('/ws/a.png', { result: 'tool timed out', isError: true })} />);
    expect(screen.getByRole('status')).toHaveTextContent('Could not send a.png: tool timed out');
  });

  it('shows the progress while the call runs', () => {
    render(<SendFileBlock block={call('/ws/a.png', { status: 'running', result: undefined })} />);
    expect(screen.getByText(/Sending file/)).toBeInTheDocument();
  });
});

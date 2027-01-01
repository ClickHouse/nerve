import { useState } from 'react';
import { Download, FileText, Loader2 } from '../../ui/icons';
import { authUrl } from '../../../api/hosted';
import type { ToolCallBlockData } from '../../../types/chat';
import { extractResultText } from '../../../utils/extractResultText';
import { InlinePreview } from '../../Preview/InlinePreview';
import { PreviewButton } from '../../Preview/PreviewButton';
import { imageLinkProps } from '../../../utils/imageLinks';
import { MessageFileCard } from '../MessageFileCard';

/** The file names that show as an image. An `<img>` element runs no script, also for an SVG file. */
const IMAGE_FILE = /\.(png|jpe?g|gif|webp|avif|svg)$/i;
/** The handler gives a refused or missing file as a normal result whose text starts with this. */
const ERROR_RESULT = /^Error:\s*/;
/**
 * The last sentence of a result whose call kept a copy of the image, as it
 * was sent, in the session's uploads (`sent_copy_note` in
 * `nerve/channels/uploads.py`).
 */
const COPY_RESULT = / The chat keeps copy ([0-9a-f]{16})\.$/;

/** The size in the two result texts of a sent file, for example `Sent file: report.csv (2,048 bytes)`. */
const SIZE_RESULT = /^(?:Sent file|File ready): .* \(([\d,]+) bytes\)/s;

/** The reason that a call failed, or null when the file was sent. */
function failure(block: ToolCallBlockData): string | null {
  // The text of the MCP content blocks. A result in plain text stays as it is.
  const result = block.result ? extractResultText(block.result) : '';
  if (block.isError) return result;
  return ERROR_RESULT.test(result) ? result.replace(ERROR_RESULT, '') : null;
}

/** The ID of the copy that the call kept, or null. */
function copyOf(block: ToolCallBlockData): string | null {
  const result = block.result ? extractResultText(block.result) : '';
  return COPY_RESULT.exec(result.trimEnd())?.[1] ?? null;
}

/** The size of the file as it was sent, or null. */
function sizeOf(block: ToolCallBlockData): number | null {
  const size = SIZE_RESULT.exec(block.result ? extractResultText(block.result) : '')?.[1];
  return size ? Number(size.replaceAll(',', '')) : null;
}

/**
 * A `send_file` call. An image file shows in the chat, and a click opens it
 * in the image viewer (`ImageViewerHost`); another file shows as a download
 * card, with its preview under the card when it has one (`InlinePreview`).
 * The image is the copy that the call kept, so a later change of the file
 * does not change the message; a call without a copy shows the file at its
 * path.
 */
export function SendFileBlock({ block }: { block: ToolCallBlockData }) {
  // The file can be gone (moved, or deleted) when an old chat is read again.
  const [broken, setBroken] = useState(false);
  const filePath = typeof block.input?.file_path === 'string' ? block.input.file_path : '';
  const filename = filePath.split('/').pop() || 'file';
  const downloadPath = `/api/files/download?path=${encodeURIComponent(filePath)}`;

  if (block.status === 'running') {
    return (
      <div className="my-1.5 inline-flex items-center gap-2 px-3 py-2 text-sm text-text-muted">
        <Loader2 size={14} className="animate-spin" /> Sending file…
      </div>
    );
  }

  const reason = failure(block);
  if (reason !== null) {
    return (
      <div role="status" className="my-1.5 flex items-start gap-2 px-3 py-2 text-sm text-error">
        <FileText size={14} className="shrink-0 mt-0.5" aria-hidden="true" />
        <span className="min-w-0 break-words">Could not send {filename}{reason && `: ${reason}`}</span>
      </div>
    );
  }

  if (!IMAGE_FILE.test(filename) || broken) {
    return (
      <div className="my-2">
        <div className="flex items-center gap-1">
          <MessageFileCard name={filename} size={sizeOf(block)} link={{ href: authUrl(downloadPath) }} fill />
          <PreviewButton path={filePath} />
        </div>
        <InlinePreview path={filePath} />
      </div>
    );
  }

  const copy = copyOf(block);
  const imagePath = copy ? `/api/files/uploads/${copy}` : downloadPath;
  const imageDownloadPath = copy ? `${imagePath}?download=1` : downloadPath;

  return (
    <figure className="my-2 max-w-full">
      <a
        {...imageLinkProps(imagePath, filename, imageDownloadPath)}
        title="Open at full size"
        className="block w-fit max-w-full rounded-lg overflow-hidden border border-border hover:border-accent/50 transition-colors cursor-zoom-in focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-accent/60"
      >
        <img
          src={authUrl(imagePath)}
          alt={filename}
          loading="lazy"
          onError={() => setBroken(true)}
          className="block max-w-full max-h-80 object-contain"
        />
      </a>
      <figcaption className="mt-1 flex items-center gap-1 min-w-0 text-xs text-text-muted">
        <span className="truncate">{filename}</span>
        <a
          href={authUrl(imageDownloadPath)}
          download={filename}
          aria-label={`Download ${filename}`}
          className="shrink-0 p-1 rounded hover:text-text hover:bg-surface"
        >
          <Download size={12} aria-hidden="true" />
        </a>
        <PreviewButton path={filePath} className="shrink-0" />
      </figcaption>
    </figure>
  );
}

import { useState } from 'react';
import { Download, ImageOff, Loader2 } from '../../ui/icons';
import { authUrl } from '../../../api/hosted';
import type { ToolCallBlockData } from '../../../types/chat';
import { extractResultText } from '../../../utils/extractResultText';
import { MarkdownContent } from '../MarkdownContent';

/**
 * The handler names its copy of a local image on the last line of the
 * result, after a newline. With no `m` flag, `$` is only the end of the
 * text, and only a newline starts the line: the handler refuses a newline
 * in a name or an address, and a U+2028 or U+2029 in an older result's
 * address does not start it.
 */
const WEB_URL = /\nweb_url: (\/api\/files\/uploads\/[A-Za-z0-9]+)$/;
/** A refused call: the handler's errors start with this. */
const ERROR_RESULT = /^Error:\s*/;
/** What the handler said before its errors started with `Error:`, when nothing was delivered. */
const OLD_UNDELIVERED = /^Image delivery not available/;
/** A local image from before the copy existed still shows from its path while the file is there. */
const IMAGE_FILE = /\.(png|jpe?g|gif|webp|avif|svg)$/i;

interface Source {
  /** What the <img> and the viewer show. */
  src: string;
  /** The same file to save. */
  download: string;
  name: string;
}

/** The copy the handler kept. Its line ends the result, so a name or an address earlier in the result can't stand in for it. */
function copyOf(result: string): string | undefined {
  return WEB_URL.exec(result.trimEnd())?.[1];
}

/** An image this app serves: the copy, or the local file of an older call while it is there. */
function sourceOf(filePath: string, copy: string | undefined): Source | null {
  const name = filePath.split('/').pop() || 'image';
  if (copy) return { src: authUrl(copy), download: authUrl(`${copy}?download=1`), name };
  if (filePath && IMAGE_FILE.test(filePath)) {
    const path = authUrl(`/api/files/download?path=${encodeURIComponent(filePath)}`);
    return { src: path, download: path, name };
  }
  return null;
}

/**
 * A `send_image` call: the image in the chat, its caption under it. The
 * image is a link marked for the app's image viewer (`data-lightbox`); with
 * no viewer mounted a click opens it in a tab.
 *
 * Only an image this app serves loads: the copy the handler kept, or an older
 * call's local file. A remote `url` shows as its address, not loaded, as for
 * an image of markdown on another site (see MarkdownImage): the browser loads
 * an image with no click, and the address can carry data in its query.
 */
export function SendImageBlock({ block }: { block: ToolCallBlockData }) {
  const [broken, setBroken] = useState(false);
  const caption = typeof block.input?.caption === 'string' ? block.input.caption : '';

  if (block.status === 'running') {
    return (
      <div className="my-1.5 inline-flex items-center gap-2 px-3 py-2 text-sm text-text-muted">
        <Loader2 size={14} className="animate-spin" /> Sending image…
      </div>
    );
  }

  const result = block.result ? extractResultText(block.result) : '';
  const filePath = typeof block.input?.file_path === 'string' ? block.input.file_path : '';
  const url = typeof block.input?.url === 'string' ? block.input.url : '';
  const failed = Boolean(block.isError) || ERROR_RESULT.test(result) || OLD_UNDELIVERED.test(result);
  // What the handler said, without the line that names the copy.
  const said = result.trimEnd().replace(WEB_URL, '').replace(ERROR_RESULT, '').trim();
  const failure = failed ? (
    <div role="status" className="my-1.5 flex items-start gap-2 px-3 py-2 text-sm text-error">
      <ImageOff size={14} className="shrink-0 mt-0.5" aria-hidden="true" />
      <span className="min-w-0 break-words">Could not send the image{said && `: ${said}`}</span>
    </div>
  ) : null;
  const captionView = caption && (
    <div className="text-sm text-text-secondary"><MarkdownContent content={caption} /></div>
  );

  // A failed delivery still shows the copy the web UI has, with the failure.
  const copy = copyOf(result);
  if (failed && !copy) return failure;
  const source = sourceOf(filePath, copy);

  if (!source && /^https?:\/\//i.test(url)) {
    return (
      <figure className="my-2 max-w-full">
        <span
          className="inline-flex items-baseline gap-1 max-w-full rounded border border-border-subtle px-1.5 py-0.5 text-sm text-text-muted"
          title="Not loaded: the image is on another site"
          data-remote-image=""
        >
          <ImageOff size={12} aria-hidden="true" className="shrink-0 self-center" />
          <span className="sr-only">Image not loaded:</span>
          <span className="font-mono text-xs text-text-dim break-all">{url}</span>
        </span>
        {captionView && <figcaption className="mt-1 min-w-0">{captionView}</figcaption>}
      </figure>
    );
  }

  if (!source) {
    // Delivered, but not as an image this card can show (a BMP or TIFF, say).
    const name = filePath.split('/').pop() || 'image';
    const download = filePath ? authUrl(`/api/files/download?path=${encodeURIComponent(filePath)}`) : '';
    return (
      <figure className="my-2 max-w-full text-sm text-text-muted">
        <div className="flex items-center gap-1 min-w-0">
          <span className="min-w-0 break-words">{said || `Image sent: ${name}`}</span>
          {download && (
            <a
              href={download}
              download={name}
              aria-label={`Download ${name}`}
              className="shrink-0 p-1 rounded hover:text-text hover:bg-surface"
            >
              <Download size={12} aria-hidden="true" />
            </a>
          )}
        </div>
        {captionView && <figcaption className="mt-1 min-w-0">{captionView}</figcaption>}
      </figure>
    );
  }

  return (
    <figure className="my-2 max-w-full">
      {broken ? (
        <div className="inline-flex items-center gap-2 px-3 py-2 rounded-lg border border-border text-sm text-text-muted">
          <ImageOff size={14} aria-hidden="true" /> {source.name}: the image is no longer available
        </div>
      ) : (
        <a
          href={source.src}
          target="_blank"
          rel="noopener noreferrer"
          data-lightbox={source.src}
          data-lightbox-title={source.name}
          data-lightbox-download={source.download}
          title="Open at full size"
          className="block w-fit max-w-full rounded-lg overflow-hidden border border-border hover:border-accent/50 transition-colors cursor-zoom-in"
        >
          <img
            src={source.src}
            alt={caption || source.name}
            loading="lazy"
            referrerPolicy="no-referrer"
            onError={() => setBroken(true)}
            className="block max-w-full max-h-96 object-contain"
          />
        </a>
      )}
      {failure}
      <figcaption className="mt-1 min-w-0 text-xs text-text-muted">
        {captionView}
        <div className="flex items-center gap-1 min-w-0">
          <span className="truncate">{source.name}</span>
          {!broken && (
            <a
              href={source.download}
              download={source.name}
              aria-label={`Download ${source.name}`}
              className="shrink-0 p-1 rounded hover:text-text hover:bg-surface"
            >
              <Download size={12} aria-hidden="true" />
            </a>
          )}
        </div>
      </figcaption>
    </figure>
  );
}

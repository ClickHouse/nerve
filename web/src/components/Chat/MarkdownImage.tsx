import type { ComponentProps } from 'react';
import type { ExtraProps } from 'react-markdown';
import { authUrl } from '../../api/hosted';
import { ImageOff } from '../ui/icons';

/**
 * True when `src` names a file on this app's own origin. A relative address
 * resolves against the page, so `/api/files/...` is one; `//host/x.png` and
 * the same host on another scheme or port are not.
 */
function isOwnOrigin(src: string | undefined): src is string {
  if (!src) return false;
  try {
    return new URL(src, window.location.href).origin === window.location.origin;
  } catch {
    return false;
  }
}

/**
 * The image of rendered markdown. The text comes from the agent, from a tool
 * result that the agent read, or from a message of a source. The browser
 * loads an image as soon as it is drawn, with no click, and the address can
 * carry data in its query. So only an image on this app's own origin loads.
 * Any other image shows its alt text and its address as text: the person can
 * read and copy the address, and the browser never asks for it.
 *
 * The browser sends no request headers for an image, so an image of this
 * origin gets the local session token in its address (`authUrl`), as the
 * other images of the chat do. Only this origin gets the token.
 *
 * react-markdown removes an address with an unsafe protocol (`data:`,
 * `javascript:`) before this runs: such an image shows its alt text only.
 */
export function MarkdownImage({ src, alt, title }: ComponentProps<'img'> & ExtraProps) {
  if (isOwnOrigin(src)) return <img src={authUrl(src)} alt={alt ?? ''} title={title} />;
  return (
    <span
      className="inline-flex items-baseline gap-1 max-w-full rounded border border-border-subtle px-1.5 py-0.5 text-[0.9em] text-text-muted"
      title="Not loaded: the image is on another site"
      data-remote-image=""
    >
      <ImageOff size={12} aria-hidden="true" className="shrink-0 self-center" />
      <span className="sr-only">Image not loaded:</span>
      <span>{alt || 'Image'}</span>
      {src && <span className="font-mono text-[0.85em] text-text-dim break-all">{src}</span>}
    </span>
  );
}

import type { ComponentProps } from 'react';
import type { ExtraProps } from 'react-markdown';
import { ImageOff } from '../ui/icons';
import { useMessageViewEnv } from './view/messageViewEnv';

/**
 * The image of rendered markdown. The environment of the view decides
 * whether it loads, and from which address (`textImage`): the app loads
 * only an image of its own origin. An image that does not load shows its
 * alt text and its address as text: the person can read and copy the
 * address, and the browser never asks for it.
 *
 * react-markdown removes an address with an unsafe protocol (`data:`,
 * `javascript:`) before this runs: such an image shows its alt text only.
 */
export function MarkdownImage({ src, alt, title }: ComponentProps<'img'> & ExtraProps) {
  const shown = useMessageViewEnv().textImage(src);
  if ('src' in shown) return <img src={shown.src} alt={alt ?? ''} title={title} />;
  return (
    <span
      className="inline-flex items-baseline gap-1 max-w-full rounded border border-border-subtle px-1.5 py-0.5 text-[0.9em] text-text-muted"
      title={shown.note}
      data-remote-image=""
    >
      <ImageOff size={12} aria-hidden="true" className="shrink-0 self-center" />
      <span className="sr-only">Image not loaded:</span>
      <span>{alt || 'Image'}</span>
      {src && <span className="font-mono text-[0.85em] text-text-dim break-all">{src}</span>}
    </span>
  );
}

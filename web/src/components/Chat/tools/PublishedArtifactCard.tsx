import type { ReactNode } from 'react';
import { ExternalLink, Share } from '../../ui/icons';
import type { PublishedResult } from './publishedArtifact';

const CARD_CLASS = 'my-2 flex items-center gap-2 max-w-full px-3 py-2 rounded-lg border border-border bg-surface text-sm';

/**
 * The card of a published artifact: the title, the version and the viewer
 * address. The address is a link that opens a new tab when `link` is set,
 * else text. `action` comes after the address (the chat page of the kit
 * puts its Open button there).
 */
export function PublishedArtifactCard({ title, published, link, action }: {
  title: string;
  published: PublishedResult;
  link: string | null;
  action?: ReactNode;
}) {
  return (
    <div className={CARD_CLASS} role="group" aria-label={`Published artifact: ${title}`}>
      <Share size={14} className="shrink-0 text-text-muted" aria-hidden="true" />
      <span className="font-medium text-text truncate">{title}</span>
      {published.version !== null && <span className="text-text-dim shrink-0">version {published.version}</span>}
      {link ? (
        <a
          href={link}
          target="_blank"
          rel="noopener noreferrer"
          className="ml-auto inline-flex items-center gap-1 min-w-0 text-text-secondary hover:text-text"
        >
          <span className="truncate font-mono text-xs">{published.address}</span>
          <ExternalLink size={12} className="shrink-0" aria-hidden="true" />
        </a>
      ) : (
        <span className="ml-auto truncate font-mono text-xs text-text-secondary">{published.address}</span>
      )}
      {action}
    </div>
  );
}

import type { ReactNode } from 'react';
import { ExternalLink } from '../../ui/icons';
import { FileTile } from '../FileTile';
import type { PublishedResult } from './publishedArtifact';

const CARD_CLASS = 'my-2 flex items-center gap-2.5 max-w-full px-3 py-2 rounded-lg border border-border bg-surface text-sm';

/**
 * The card of a published artifact: the title, and under it the version and
 * the viewer address. The address is a link that opens a new tab when
 * `link` is set, else text. `action` is at the right edge (the chat page of
 * the kit puts its Open button there).
 */
export function PublishedArtifactCard({ title, published, link, action }: {
  title: string;
  published: PublishedResult;
  link: string | null;
  action?: ReactNode;
}) {
  return (
    <div className={CARD_CLASS} role="group" aria-label={`Published artifact: ${title}`}>
      <FileTile kind="artifact" />
      <div className="min-w-0 flex-1">
        <div className="truncate font-medium text-text" title={title}>{title}</div>
        <div className="flex items-center gap-2 text-xs text-text-muted">
          <span className="shrink-0">Artifact{published.version !== null && `, version ${published.version}`}</span>
          {link ? (
            <a
              href={link}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 min-w-0 text-text-secondary hover:text-text"
            >
              <span className="truncate font-mono">{published.address}</span>
              <ExternalLink size={12} className="shrink-0" aria-hidden="true" />
            </a>
          ) : (
            <span className="truncate font-mono text-text-secondary">{published.address}</span>
          )}
        </div>
      </div>
      {action}
    </div>
  );
}

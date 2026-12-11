import { BookOpen } from '../ui/icons';
import type { LibraryDecisionBlockData } from '../../types/chat';

/** What each decision state means, in Nerve's words. */
const STATE_TEXT: Record<string, string> = {
  approved: 'Approved',
  rejected: 'Rejected',
  changes_requested: 'Changes requested',
  drafted: 'Taken into the draft',
};

/**
 * A decision of the organization's skills library on a proposal of this
 * session. Nerve writes it into the transcript; no turn ran for it. Every
 * field is plain text (React text nodes, never Markdown or HTML): the
 * comment comes from a person who reviewed the proposal.
 */
export function LibraryDecisionCard({ block }: { block: LibraryDecisionBlockData }) {
  const state = STATE_TEXT[block.state] ?? block.state;
  return (
    <section
      aria-label={`Skills library decision on ${block.item}`}
      className="my-2 rounded-lg border border-border bg-surface px-3 py-2 text-sm"
    >
      <div className="flex items-center gap-1.5 text-xs text-text-muted">
        <BookOpen size={12} />
        <span>Skills library decision</span>
      </div>
      <p className="mt-1 text-text-secondary">
        <span className="font-medium">{state}</span>
        {': '}
        <span>{block.item}</span>
        {block.state === 'approved' && block.version != null ? <span>{`, version ${block.version}`}</span> : null}
      </p>
      <p className="mt-0.5 text-xs text-text-muted">{`Proposal ${block.proposal}`}</p>
      {block.comment ? (
        <figure className="mt-2">
          <figcaption className="text-xs text-text-muted">Comment of the reviewer</figcaption>
          <blockquote className="mt-1 border-l-2 border-border pl-2 whitespace-pre-wrap break-words text-text-secondary">
            {block.comment}
          </blockquote>
        </figure>
      ) : null}
    </section>
  );
}

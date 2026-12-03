import { ExternalLink, Lock } from '../components/ui/icons';
import { cx } from '../components/ui/styles';
import type { Skill } from '../stores/skillsStore';
import { managedByLink, providedSource } from './skillSources';

/**
 * Why a person cannot turn a locked skill off ("Required by your
 * organization"), and a link to the console page where the organization
 * manages it. Plain text: the name of the organization is never markup.
 *
 * `id` is on the text, so that the locked switch can point at it with
 * `aria-describedby`.
 */
export function SkillRequiredNote({ skill, id, className }: {
  skill: Skill;
  id: string;
  className?: string;
}) {
  const note = providedSource(skill.source).requiredNote ?? 'Required';
  const link = managedByLink(skill.managed_by);
  return (
    <p className={cx('flex flex-wrap items-center gap-x-3 gap-y-1 text-2xs text-text-muted', className)}>
      <span id={id} className="inline-flex items-center gap-1">
        <Lock size={10} aria-hidden="true" />
        {note}
      </span>
      {link && skill.managed_by && (
        <a
          href={link}
          target="_blank"
          rel="noopener noreferrer"
          // The card opens the skill on a click: the link opens the console only.
          onClick={(e) => e.stopPropagation()}
          className="inline-flex items-center gap-1 text-accent underline underline-offset-2"
        >
          Managed by {skill.managed_by.name}{' '}
          <ExternalLink size={10} aria-hidden="true" />
          <span className="sr-only">(opens in a new tab)</span>
        </a>
      )}
    </p>
  );
}

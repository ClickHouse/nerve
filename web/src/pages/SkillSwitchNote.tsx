import { ExternalLink, Lock } from '../components/ui/icons';
import { cx } from '../components/ui/styles';
import type { Skill } from '../stores/skillsStore';
import { managedByLink } from './skillSources';

/** Text referenced by the switch, with the tenant console link for a required skill. */
export function SkillSwitchNote({ skill, note, id, className }: {
  skill: Skill;
  id: string;
  note: string;
  className?: string;
}) {
  const link = skill.locked && managedByLink(skill.managed_by);
  return (
    <p className={cx('flex flex-wrap items-center gap-x-3 gap-y-1 text-2xs text-text-muted', className)}>
      <span id={id} className="inline-flex items-center gap-1">
        {skill.locked && <Lock size={10} aria-hidden="true" />}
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

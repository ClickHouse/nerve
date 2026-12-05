/**
 * Where a skill comes from, as the Skills pages show it.
 *
 * `workspace` holds this agent's own skills: a person or the agent can change
 * them. Every other source provides read-only skills, which the Skills page
 * groups under "Provided". The skills of the library have two groups, by the
 * scope of the id: `@org/<slug>` for the skills of the organization that
 * runs the agent, `@nerve/<slug>` for the skills of the platform. A source
 * that is not in `PROVIDED_SOURCES` gets a group with its own name, after the
 * known ones.
 */
import type { LibraryInstalledBy } from '../api/client';
import type { ManagedBy, Skill, SkillSource } from '../stores/skillsStore';

export const WORKSPACE_SOURCE = 'workspace';
export const LIBRARY_SOURCE = 'library';
/** The group of the library skills of the organization. Not a source: a
 * source name has no ':'. */
export const ORGANIZATION_GROUP = 'library:org';
/** The id prefix of a library item of the organization. */
const ORGANIZATION_SCOPE = '@org/';

/** Whether `id` is the id of a library item of the organization. */
export function isOrganizationItem(id: string): boolean {
  return id.startsWith(ORGANIZATION_SCOPE);
}

export interface ProvidedSource {
  /** The heading of the group on the Skills page. */
  heading: string;
  /** The badge on a card and on the detail page. */
  badge: string;
  /** The sentence on the detail page of a read-only skill. */
  readOnlyNote: string;
}

/** The known groups of read-only skills, in their order. */
export const PROVIDED_SOURCES: Record<string, ProvidedSource> = {
  platform: {
    heading: 'From the platform',
    badge: 'Platform',
    readOnlyNote: 'The platform provides this skill. You cannot change it here.',
  },
  [ORGANIZATION_GROUP]: {
    heading: 'From your organization',
    badge: 'Your organization',
    readOnlyNote: 'Your organization publishes this skill. This published version is read-only.',
  },
  [LIBRARY_SOURCE]: {
    heading: 'From the Nerve skills library',
    badge: 'Published by Nerve',
    readOnlyNote: 'This published version is read-only.',
  },
};

export function isProvided(source: SkillSource | undefined): boolean {
  return !!source && source !== WORKSPACE_SOURCE;
}

/** The group of a read-only skill: its source, or `ORGANIZATION_GROUP` for
 * a library skill of the organization. */
export function providedGroup(skill: Pick<Skill, 'id' | 'source'>): string {
  return skill.source === LIBRARY_SOURCE && isOrganizationItem(skill.id) ? ORGANIZATION_GROUP : skill.source;
}

/** The heading, badge and note of the group of a read-only skill. */
export function providedOf(skill: Pick<Skill, 'id' | 'source'>): ProvidedSource {
  return providedSource(providedGroup(skill));
}

export function providedSource(source: SkillSource): ProvidedSource {
  return PROVIDED_SOURCES[source] ?? {
    heading: `From ${source}`,
    badge: source,
    readOnlyNote: `The source "${source}" provides this skill. You cannot change it here.`,
  };
}

/** The console link of a library skill: its `managed_by` URL when it is an
 * `http` or `https` URL, else `null`. */
export function managedByLink(managedBy: ManagedBy | null | undefined): string | null {
  if (!managedBy) return null;
  try {
    const url = new URL(managedBy.url);
    return url.protocol === 'https:' || url.protocol === 'http:' ? url.href : null;
  } catch {
    return null;
  }
}

export interface ProvidedGroup {
  /** The source, or `ORGANIZATION_GROUP`. */
  source: SkillSource;
  heading: string;
  skills: Skill[];
}

/** The read-only skills grouped by `providedGroup`: the known groups first,
 * in `PROVIDED_SOURCES` order, then the others by name. Empty groups are left
 * out. */
export function groupProvided(skills: Skill[]): ProvidedGroup[] {
  const bySource = new Map<SkillSource, Skill[]>();
  for (const skill of skills) {
    if (!isProvided(skill.source)) continue;
    const group = providedGroup(skill);
    const list = bySource.get(group) ?? [];
    list.push(skill);
    bySource.set(group, list);
  }
  const known = Object.keys(PROVIDED_SOURCES);
  const order = [...bySource.keys()].sort((a, b) => {
    const ia = known.indexOf(a);
    const ib = known.indexOf(b);
    if (ia !== -1 || ib !== -1) {
      return (ia === -1 ? known.length : ia) - (ib === -1 ? known.length : ib);
    }
    return a.localeCompare(b);
  });
  return order.map((source) => ({
    source,
    heading: providedSource(source).heading,
    skills: bySource.get(source)!,
  }));
}

/** How a library skill got on this agent, for every way but `required`
 * (the switch note says that one). `undefined` for another skill. */
export function libraryOriginNote(skill: Skill): string | undefined {
  if (skill.source !== 'library') return undefined;
  switch (skill.installed_by) {
    case 'default': return 'Installed by default';
    case 'console': return 'Installed from the console';
    case 'agent': return 'Added on this agent';
    default: return undefined;
  }
}

/** What the switch changes for this agent, or who requires it to stay on. */
export function skillSwitchNote(skill: Skill): string | undefined {
  if (skill.source === 'library') {
    if (skill.locked) return `Required by ${skill.managed_by?.name || 'your organization'}`;
    return 'Turning this skill on or off affects everyone who uses this agent.';
  }
  return skill.locked ? 'Required' : undefined;
}

/** Whether a person can remove the install of a library skill on this
 * agent: an install from the console or from this agent. The organization's
 * Required and Installed by default have no install to remove. */
export function isRemovable(installedBy: LibraryInstalledBy | null | undefined): boolean {
  return installedBy === 'console' || installedBy === 'agent';
}

/** Whether a library skill is pinned to the version that it has: its pin is
 * in effect. */
export function isPinned(skill: Skill): boolean {
  return skill.source === 'library' && !!skill.pin?.in_effect;
}

/** Why the pin of a library skill is not in effect, `undefined` when the
 * skill has no such pin. `organization` is the name of who manages the
 * library. */
export function pinNote(skill: Skill, organization?: string | null): string | undefined {
  const pin = skill.source === 'library' ? skill.pin : null;
  if (!pin || pin.in_effect) return undefined;
  switch (pin.reason) {
    case 'withdrawn':
      return `Pin not in effect: the library withdrew version ${pin.version}. This agent has version ${skill.version}.`;
    case 'required':
      return `Pin not in effect: ${organization || 'your organization'} requires this skill. It has the current version.`;
    default:
      return `Pin to version ${pin.version} not in effect.`;
  }
}

/** Whether the detail page shows the library version panel: a library
 * skill that Nerve serves, on an instance that is not locked, that the
 * organization does not require or that has a pin. */
export function showsReleasePanel(skill: Skill & { changes_allowed?: boolean }): boolean {
  return skill.source === 'library' && !skill.failed && skill.changes_allowed !== false
    && (!skill.locked || !!skill.pin);
}

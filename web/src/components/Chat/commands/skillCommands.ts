import type { Skill } from '../../../stores/skillsStore';
import type { SkillCommand, SlashCommand } from './slashCommands';

/** The scope of a library skill (`@org`), and its name without it. */
function split(id: string): { scope?: string; name: string } {
  const slash = id.startsWith('@') ? id.indexOf('/') : -1;
  return slash < 0 ? { name: id } : { scope: id.slice(0, slash), name: id.slice(slash + 1) };
}

/**
 * The skills that a person can start, as commands. A library skill has its
 * short name (`/deploy` for `@org/deploy`), and its full id where another
 * command has that name. A built-in command keeps its name, and so does a
 * skill of this agent before a library skill.
 */
export function skillCommands(skills: Skill[], builtIn: SlashCommand[]): SkillCommand[] {
  const usable = skills.filter(s => s.enabled && s.user_invocable && !s.failed);
  const taken = new Set(builtIn.map(c => c.name.toLowerCase()));
  const own = usable.filter(s => !split(s.id).scope);
  const commands: SkillCommand[] = [];
  for (const skill of [...own, ...usable.filter(s => split(s.id).scope)]) {
    const { scope, name: short } = split(skill.id);
    const name = [short, skill.id].find(n => !taken.has(n.toLowerCase()));
    if (name === undefined) continue;
    taken.add(name.toLowerCase());
    commands.push({
      kind: 'skill', group: 'Skills', name, skillId: skill.id, description: skill.description, value: scope,
    });
  }
  return commands.sort((a, b) => a.name.localeCompare(b.name));
}

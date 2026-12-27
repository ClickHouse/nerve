import type { ReactNode } from 'react';

/**
 * The composer's slash commands: what a command is, and how the text of the
 * message box selects one. No React state here; `useSlashMenu` holds it.
 */

/** One choice in the second list of a command (`/model`, `/effort`). */
export interface SlashOption {
  key: string;
  label: string;
  /** More text that the filter matches, for example the model id. */
  keywords?: string;
  /** The heading above this option and its neighbours with the same group. */
  group: string;
  icon?: ReactNode;
  /** The choice that is in effect now. */
  current?: boolean;
  /** Why it cannot be picked now. */
  blocked?: string | null;
  pick: () => void;
}

interface CommandBase {
  /** What the person types after the slash. */
  name: string;
  description: string;
  /** The heading above the command. None for the built-in commands. */
  group?: string;
  /** The value now, on the right of the row. */
  value?: string;
  /** Why the command cannot run now. The row stays, greyed out. */
  blocked?: string | null;
}

/** A command with a second list of choices. */
export interface OptionsCommand extends CommandBase {
  kind: 'options';
  options: SlashOption[];
  /** A line below the choices. */
  note?: string;
}

/** A command that runs at once. */
export interface ActionCommand extends CommandBase {
  kind: 'action';
  run: () => void;
}

/** A command that takes the text after its name. */
export interface TextCommand extends CommandBase {
  kind: 'text';
  /** What the text is, shown after the name: `<question>`. */
  argument: string;
  run: (text: string) => void;
}

/** A skill. It goes to the agent as a message that starts with its name, with
 *  the text that the person puts after it. */
export interface SkillCommand extends CommandBase {
  kind: 'skill';
  skillId: string;
}

export type SlashCommand = OptionsCommand | ActionCommand | TextCommand | SkillCommand;

/**
 * What a text that starts with a slash asks for: a command whose name is still
 * being typed, or a command with the text after it. Null for any other text.
 */
export type SlashQuery =
  | { kind: 'name'; name: string }
  | { kind: 'args'; name: string; args: string };

export function parseSlash(text: string): SlashQuery | null {
  const match = /^\/(\S*)(\s[\s\S]*)?$/.exec(text);
  if (!match) return null;
  if (match[2] === undefined) return { kind: 'name', name: match[1] };
  return { kind: 'args', name: match[1], args: match[2].slice(1) };
}

const same = (a: string, b: string) => a.toLowerCase() === b.toLowerCase();

export function findCommand(commands: SlashCommand[], name: string): SlashCommand | undefined {
  return commands.find(c => same(c.name, name));
}

/** How well `query` names the command: 0 is its name, 1 the start of it, 2 a
 *  part of it, 3 no part of it. */
export function nameRank(command: SlashCommand, query: string): number {
  if (same(command.name, query)) return 0;
  const at = command.name.toLowerCase().indexOf(query.toLowerCase());
  return at === 0 ? 1 : at > 0 ? 2 : 3;
}

/** The commands whose name has `query` in it: the built-in ones, then the
 *  skills. In each group, the names that start with it come first. */
export function matchCommands(commands: SlashCommand[], query: string): SlashCommand[] {
  const order = (c: SlashCommand) => (c.group ? 4 : 0) + nameRank(c, query);
  return commands.filter(c => nameRank(c, query) < 3).sort((a, b) => order(a) - order(b));
}

/** The options that have every word of `query` in their label or keywords. */
export function matchOptions(options: SlashOption[], query: string): SlashOption[] {
  const words = query.toLowerCase().split(/\s+/).filter(Boolean);
  return options.filter(o => {
    const text = `${o.label} ${o.keywords ?? ''}`.toLowerCase();
    return words.every(w => text.includes(w));
  });
}

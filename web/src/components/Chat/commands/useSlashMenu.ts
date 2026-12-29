import { useCallback, useMemo, useState, type KeyboardEvent } from 'react';
import {
  findCommand, matchCommands, matchOptions, nameRank, parseSlash,
  type SkillCommand, type SlashCommand, type SlashOption, type TextCommand,
} from './slashCommands';

/** What the menu shows for the text of the message box. */
export type SlashView =
  | { kind: 'commands'; query: string; rows: SlashCommand[] }
  | { kind: 'options'; query: string; rows: SlashOption[]; note?: string };

function viewOf(text: string, commands: SlashCommand[]): SlashView | null {
  const query = parseSlash(text);
  if (!query) return null;
  if (query.kind === 'name') {
    const rows = matchCommands(commands, query.name);
    return rows.length > 0 ? { kind: 'commands', query: query.name, rows } : null;
  }
  const command = findCommand(commands, query.name);
  if (!command) return null;
  const filter = query.args.trim();
  if (command.blocked || command.kind !== 'options') {
    if (command.blocked || !filter) return { kind: 'commands', query: query.name, rows: [command] };
    if (command.kind !== 'action') return null;
    return { kind: 'commands', query: query.name, rows: [{ ...command, blocked: 'Takes no text' }] };
  }
  if (query.args.includes('\n')) return null;
  return { kind: 'options', query: filter, rows: matchOptions(command.options, filter), note: command.note };
}

/** The command that takes `text`, and what it takes. Null while the command is
 *  blocked, and before there is text after its name. */
function textFor(text: string, commands: SlashCommand[]): { command: TextCommand; args: string } | null {
  const query = parseSlash(text);
  const command = query?.kind === 'args' ? findCommand(commands, query.name) : undefined;
  if (query?.kind !== 'args' || command?.kind !== 'text' || command.blocked) return null;
  const args = query.args.trim();
  return args ? { command, args } : null;
}

/** The skill that `text` starts with, by its full name. */
function skillOf(text: string, commands: SlashCommand[]): SkillCommand | null {
  const query = parseSlash(text);
  const command = query ? findCommand(commands, query.name) : undefined;
  return command?.kind === 'skill' ? command : null;
}

/** The row that is selected before the person moves: the choice in effect while
 *  nothing is typed, the row that the text names best, else the first row that
 *  can be picked. */
function firstRow(view: SlashView): number {
  if (view.kind === 'options' && !view.query) {
    const current = view.rows.findIndex(o => o.current);
    if (current >= 0) return current;
  }
  for (const rank of [0, 1]) {
    const best = view.rows.findIndex((r: SlashCommand | SlashOption) =>
      nameRank('name' in r ? r.name : r.label, view.query) === rank && (rank === 0 || !r.blocked));
    if (best >= 0) return best;
  }
  return Math.max(0, view.rows.findIndex((r: SlashCommand | SlashOption) => !r.blocked));
}

/**
 * The state of the composer's slash menu. The text of the message box decides
 * what the menu shows; the hook holds the selected row and whether the person
 * closed the menu.
 */
export function useSlashMenu({ text, commands, focused, setText }: {
  text: string;
  commands: SlashCommand[];
  /** The message box has the focus. The menu shows only then. */
  focused: boolean;
  /** Replace the text of the message box, with the caret at its end. */
  setText: (text: string) => void;
}) {
  // `esc`: the person closed the menu, so the text is a message and not a
  // command, until it no longer starts with a slash. `recall`: the text came
  // from the prompt history, whose arrow keys the menu must not take.
  const [closed, setClosed] = useState<'esc' | 'recall' | null>(null);
  // The row that the person moved to, and the text it was for.
  const [moved, setMoved] = useState<{ text: string; index: number } | null>(null);

  const view = useMemo(() => viewOf(text, commands), [text, commands]);
  const count = view?.rows.length ?? 0;
  const active = !view ? 0
    : moved?.text === text ? Math.min(moved.index, Math.max(0, count - 1))
    : firstRow(view);
  const open = focused && closed === null && view !== null;
  const skill = closed === 'esc' ? null : skillOf(text, commands);
  // The text has the full name of the skill on the selected row: Enter sends it.
  const complete = skill !== null && view?.kind === 'commands' && view.rows[active] === skill;

  const setActive = (index: number) => setMoved({ text, index });

  /** Pick a row. A command with a second list opens it, and a skill or a
   *  command that takes text gets its name completed; anything else runs, and
   *  its text leaves the message box. */
  const choose = (index: number) => {
    if (!view) return;
    if (view.kind === 'options') {
      const option = view.rows[index];
      if (!option || option.blocked) return;
      setText('');
      option.pick();
      return;
    }
    const command = view.rows[index];
    if (!command || command.blocked) return;
    if (command.kind !== 'action') {
      setText(`/${command.name} `);
      return;
    }
    setText('');
    command.run();
  };

  const reset = useCallback(() => setClosed(null), []);

  return {
    open,
    view,
    active,
    setActive,
    choose,
    /** Close the menu: the text is a message. */
    close: () => setClosed('esc'),
    /** The id of the skill that the text starts, when it goes out as a message. */
    skillId: skill?.skillId ?? null,

    /** Run what the text asks for. False when the text is a message, which the
     *  text of a skill is too. */
    submit: (): boolean => {
      // A recalled text went out as a message, so it is one again.
      if (closed !== null) return false;
      const typed = textFor(text, commands);
      if (typed) {
        setText('');
        typed.command.run(typed.args);
        return true;
      }
      if (!view || complete) return false;
      choose(active);
      return true;
    },

    /** Take a key of the message box while the menu is open. False when the
     *  key is not for the menu. */
    onKeyDown: (e: KeyboardEvent): boolean => {
      if (!open || e.altKey || e.shiftKey) return false;
      const plain = !e.metaKey && !e.ctrlKey;
      if (e.key === 'Enter' && complete) return false;
      if (e.key === 'Enter' || (e.key === 'Tab' && plain)) {
        choose(active);
      } else if (e.key === 'ArrowDown' && plain) {
        if (count > 0) setActive((active + 1) % count);
      } else if (e.key === 'ArrowUp' && plain) {
        if (count > 0) setActive((active - 1 + count) % count);
      } else if (e.key === 'Escape') {
        setClosed('esc');
      } else {
        return false;
      }
      e.preventDefault();
      // Escape must not also stop the running turn.
      e.stopPropagation();
      return true;
    },

    /** The person changed the text by typing. */
    onTyped: () => {
      setMoved(null);
      if (closed === 'recall' || (closed === 'esc' && !text.startsWith('/'))) setClosed(null);
    },
    /** The text was replaced from the prompt history. */
    onRecalled: () => setClosed('recall'),
    /** The message box shows another chat, or its message was sent. */
    reset,
  };
}

export type SlashMenuState = ReturnType<typeof useSlashMenu>;

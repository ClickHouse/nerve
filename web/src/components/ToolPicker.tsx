import { useId, useMemo, useState, type KeyboardEvent, type MouseEvent } from 'react';
import { TextField, Tooltip } from './ui';

/** The most tools that the list shows at once; typing narrows it. */
const MAX_SHOWN = 60;

/** A tool the field offers: a built-in tool or one of Nerve (with `source`),
 * or a tool of an MCP server (without). */
export interface PickerTool {
  name: string;
  description: string;
  source?: 'built-in' | 'nerve';
}

/** The tools that match `query`: a name that starts with it first, then a
 * name that has it, then a line that has it. */
function matching(tools: PickerTool[], query: string): PickerTool[] {
  const q = query.trim().toLowerCase();
  if (!q) return tools;
  const rank = (tool: PickerTool) => {
    const name = tool.name.toLowerCase();
    if (name.startsWith(q)) return 0;
    if (name.includes(q)) return 1;
    return tool.description.toLowerCase().includes(q) ? 2 : -1;
  };
  return tools
    .map(tool => ({ tool, rank: rank(tool) }))
    .filter(({ rank }) => rank >= 0)
    .sort((a, b) => a.rank - b.rank)
    .map(({ tool }) => tool);
}

/** What the open list offers: a tool there is, or the typed name itself. */
type Option = { tool: PickerTool } | { typed: string };

/**
 * A list of tool names: a chip for each, and a field that searches the tools
 * there are and adds one. The line of a tool shows on hover. A change is saved
 * at once. By default it is the list of a strict job or chat; the props make it
 * any other list of tools, such as the tools of an MCP server that are off.
 */
export function ToolPicker({
  subject, tools, value, disabled, onChange,
  listLabel, fieldLabel = 'Add a tool', placeholder, unlistedHint, freeText = false, typedLabel,
}: {
  /** "job" or "chat", for the texts. */
  subject: string;
  /** The tools that can be named; null until they are loaded. */
  tools: PickerTool[] | null;
  /** The tools of the list. */
  value: string[];
  disabled: boolean;
  onChange: (tools: string[]) => void;
  /** The name of the list of chips. */
  listLabel?: string;
  /** The name of the search field. */
  fieldLabel?: string;
  placeholder?: string;
  /** What the tooltip of a name that `tools` does not have says. */
  unlistedHint?: string;
  /** Whether a typed name that `tools` does not have can be added. */
  freeText?: boolean;
  /** The text of the option that adds a typed name. */
  typedLabel?: (name: string) => string;
}) {
  const listId = useId();
  const optionId = useId();
  const [query, setQuery] = useState('');
  const [open, setOpen] = useState(false);
  const [active, setActive] = useState(0);

  const byName = useMemo(() => new Map((tools ?? []).map(tool => [tool.name, tool])), [tools]);
  const options = useMemo<Option[]>(() => {
    const found: Option[] = matching((tools ?? []).filter(tool => !value.includes(tool.name)), query)
      .slice(0, MAX_SHOWN)
      .map(tool => ({ tool }));
    // A typed name only when no tool of the list matches: the list may not
    // have every tool (or none, when it could not be loaded).
    const typed = query.trim();
    if (freeText && typed && !found.length && !value.includes(typed) && !byName.has(typed)) found.push({ typed });
    return found;
  }, [tools, value, query, freeText, byName]);
  const shown = open && !disabled && options.length > 0;
  const current = Math.min(active, options.length - 1);

  const add = (name: string) => {
    onChange([...value, name]);
    setQuery('');
    setActive(0);
  };
  const pick = (option: Option) => add('tool' in option ? option.tool.name : option.typed);

  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      setOpen(true);
      const step = e.key === 'ArrowDown' ? 1 : -1;
      setActive((current + step + options.length) % Math.max(options.length, 1));
    } else if (e.key === 'Enter' && shown) {
      e.preventDefault();
      pick(options[current]);
    } else if (e.key === 'Escape' && open) {
      e.preventDefault();
      setOpen(false);
    }
  };

  return (
    <div className="mt-2">
      {value.length > 0 && (
        <ul aria-label={listLabel ?? `Tools of the ${subject}`} className="flex flex-wrap gap-1.5 mb-2">
          {value.map(name => {
            const tool = byName.get(name);
            // Not in the list: a tool of the runtime that the list leaves out
            // (Monitor, say) is still given, so this says nothing either way.
            const unlisted = tools !== null && !tool;
            return (
              <li
                key={name}
                className="inline-flex items-center gap-1 rounded-md border border-border-subtle bg-surface-raised pl-2 pr-1 py-0.5 text-xs min-w-0 max-w-full"
              >
                <Tooltip
                  content={unlisted
                    ? (unlistedHint ?? `Not one of the tools listed here. If the runtime has a tool of this name, the ${subject} gets it; otherwise the name does nothing.`)
                    : tool?.description}
                  maxWidth="320px"
                >
                  <span tabIndex={0} className={`font-mono break-all ${unlisted ? 'text-text-dim' : 'text-text-secondary'}`}>
                    {unlisted ? `${name} (not listed)` : name}
                  </span>
                </Tooltip>
                <button
                  type="button"
                  aria-label={`Remove ${name}`}
                  disabled={disabled}
                  onClick={() => onChange(value.filter(other => other !== name))}
                  className="w-4 h-4 shrink-0 rounded flex items-center justify-center text-text-dim hover:text-text-secondary hover:bg-surface-hover cursor-pointer disabled:opacity-40 disabled:cursor-default"
                >
                  ×
                </button>
              </li>
            );
          })}
        </ul>
      )}
      <TextField
        role="combobox"
        aria-label={fieldLabel}
        aria-expanded={shown}
        aria-controls={listId}
        aria-autocomplete="list"
        aria-activedescendant={shown ? `${optionId}-${current}` : undefined}
        fieldSize="sm"
        placeholder={tools === null ? 'Loading the tools…' : (placeholder ?? 'Add a tool: search by name or by what it does')}
        value={query}
        disabled={disabled || tools === null}
        onChange={(e) => { setQuery(e.target.value); setActive(0); setOpen(true); }}
        onFocus={() => setOpen(true)}
        onBlur={() => setOpen(false)}
        onKeyDown={onKeyDown}
      />
      {shown && (
        <ul
          id={listId}
          role="listbox"
          aria-label="Tools"
          className="mt-1 max-h-56 overflow-y-auto rounded-md border border-border-subtle bg-surface py-1"
        >
          {options.map((option, i) => {
            const common = {
              id: `${optionId}-${i}`,
              role: 'option',
              'aria-selected': i === current,
              // Keep the focus in the field, so that it stays open.
              onMouseDown: (e: MouseEvent) => e.preventDefault(),
              onMouseEnter: () => setActive(i),
              onClick: () => pick(option),
              className: `flex items-baseline gap-2 px-2 py-1 text-xs cursor-pointer ${
                i === current ? 'bg-surface-hover' : ''
              }`,
            } as const;
            if (!('tool' in option)) {
              return (
                <li key={`typed:${option.typed}`} {...common}>
                  <span className="text-text-secondary min-w-0 break-all">
                    {typedLabel ? typedLabel(option.typed) : `Add “${option.typed}”`}
                  </span>
                </li>
              );
            }
            const { tool } = option;
            return (
              <Tooltip key={tool.name} content={tool.description} side="top" align="start" maxWidth="320px">
                <li {...common}>
                  <span className="font-mono text-text-secondary shrink-0">{tool.name}</span>
                  {tool.source && (
                    <span className="text-text-dim shrink-0">{tool.source === 'nerve' ? 'Nerve' : 'built-in'}</span>
                  )}
                  <span className="text-text-dim truncate min-w-0">{tool.description}</span>
                </li>
              </Tooltip>
            );
          })}
        </ul>
      )}
    </div>
  );
}

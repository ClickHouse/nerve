import { useId } from 'react';
import type { CronMcpChoice, LimitableTool } from '../stores/cronStore';
import { ToolPicker } from './ToolPicker';
import { Select, Switch } from './ui';

/** The choice that turns exactly `off` off, with later servers on or off. */
function choiceOf(names: string[], off: Set<string>, laterOn: boolean): CronMcpChoice {
  if (!laterOn) return { mode: 'only', servers: names.filter(name => !off.has(name)) };
  const servers = names.filter(name => off.has(name));
  return { mode: servers.length ? 'exclude' : 'all', servers };
}

/**
 * What a cron job or a chat can use: a switch for each MCP server, what happens
 * to a server that is added later, and whether it gets anything besides the
 * servers. In strict mode it gets the tools of the list, which starts as
 * `strictTools` and takes more from a search field.
 */
export function ToolAccessControls({
  subject, mcpServers, tools, choice, toolsOnly, strictTools, strictOffered = true, saving, onChoice, onTools,
}: {
  /** "job" or "chat", for the texts. */
  subject: string;
  /** The servers there are; null until they are loaded. */
  mcpServers: string[] | null;
  /** The tools that strict mode can add; null until they are loaded. */
  tools: LimitableTool[] | null;
  choice: CronMcpChoice;
  toolsOnly: string[] | null;
  /** What the strict switch leaves besides the MCP servers when it is turned on. */
  strictTools: string[];
  /** The backend can keep to a list of tools. */
  strictOffered?: boolean;
  saving: boolean;
  onChoice: (choice: CronMcpChoice) => void;
  onTools: (tools: string[] | null) => void;
}) {
  const titleId = useId();
  const laterId = useId();
  const strictId = useId();

  // A name in the choice stays visible when its server is gone.
  const names = mcpServers && [...new Set([...mcpServers, ...choice.servers])].sort();
  const laterOn = choice.mode !== 'only';

  const servers = (all: string[]) => {
    const off = new Set(all.filter(name => choice.servers.includes(name) === laterOn));
    const turn = (name: string, on: boolean) => {
      const next = new Set(off);
      if (on) next.delete(name); else next.add(name);
      onChoice(choiceOf(all, next, laterOn));
    };
    return (
      <div role="group" aria-labelledby={titleId} className="mb-3">
        <div id={titleId} className="text-xs text-text-dim mb-1.5">MCP servers</div>
        <div className="flex flex-wrap gap-x-5 gap-y-1">
          {all.map(name => (
            <Switch
              key={name}
              label={mcpServers?.includes(name) ? name : `${name} (not configured)`}
              checked={!off.has(name)}
              disabled={saving}
              onChange={(on) => turn(name, on)}
              className="py-1.5 min-w-0 break-all"
            />
          ))}
        </div>
        <div className="mt-2 flex items-center gap-2 text-xs text-text-dim">
          <label htmlFor={laterId}>Servers added later</label>
          <Select
            id={laterId}
            fieldSize="sm"
            value={laterOn ? 'on' : 'off'}
            disabled={saving}
            onChange={(e) => onChoice(choiceOf(all, off, e.target.value === 'on'))}
            options={[{ value: 'on', label: 'On' }, { value: 'off', label: 'Off' }]}
          />
        </div>
      </div>
    );
  };

  return (
    <>
      {names && names.length > 0 && servers(names)}
      <Switch
        label="Strict: no other tools"
        aria-describedby={strictId}
        checked={toolsOnly !== null}
        // A limit that is set can always be lifted.
        disabled={saving || (!strictOffered && toolsOnly === null)}
        onChange={(on) => onTools(on ? strictTools : null)}
        className="py-1.5"
      />
      <p id={strictId} className="text-xs text-text-dim">
        {!strictOffered
          ? `This ${subject} cannot be strict: its backend cannot limit the tools.`
          : toolsOnly === null
            ? `The ${subject} can also use the terminal, files, the web and the tools of Nerve.`
            : toolsOnly.length
              ? `Besides its MCP servers, the ${subject} can use only the tools below.`
              : `The ${subject} can use its MCP servers and nothing else.`}
      </p>
      {strictOffered && toolsOnly !== null && (
        <ToolPicker subject={subject} tools={tools} value={toolsOnly} disabled={saving} onChange={onTools} />
      )}
    </>
  );
}

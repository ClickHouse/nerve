import { useId, useState } from 'react';
import type { CronMcpChoice, LimitableTool, McpServerTools, McpToolsOff } from '../stores/cronStore';
import { ToolPicker } from './ToolPicker';
import { Select, Switch } from './ui';

/** The choice that turns exactly `off` off, with later servers on or off. */
function choiceOf(names: string[], off: Set<string>, laterOn: boolean): CronMcpChoice {
  if (!laterOn) return { mode: 'only', servers: names.filter(name => !off.has(name)) };
  const servers = names.filter(name => off.has(name));
  return { mode: servers.length ? 'exclude' : 'all', servers };
}

/** `off` with the tools of `server` replaced by `list`; null when nothing is off. */
function withServerOff(off: McpToolsOff | null, server: string, list: string[]): McpToolsOff | null {
  const next = { ...(off ?? {}) };
  if (list.length) next[server] = list; else delete next[server];
  return Object.keys(next).length ? next : null;
}

/**
 * What a cron job or a chat can use: a switch for each MCP server, what happens
 * to a server that is added later, and whether it gets anything besides the
 * servers. In strict mode it gets the tools of the list, which starts as
 * `strictTools` and takes more from a search field. With `onToolsOff`, a server
 * that is on can also have single tools turned off.
 */
export function ToolAccessControls({
  subject, mcpServers, tools, choice, toolsOnly, strictTools, strictOffered = true, saving, onChoice, onTools,
  toolsOff = null, serverTools = {}, loadServerTools, onToolsOff,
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
  /** The tools of each server that are off (`mcp_tools_exclude`); null for none. */
  toolsOff?: McpToolsOff | null;
  /** The tools of the servers that have been asked, by server. */
  serverTools?: Record<string, McpServerTools>;
  /** Ask a server for its tools. */
  loadServerTools?: (server: string) => void;
  /** Save the tools that are off; without it, single tools cannot be turned off. */
  onToolsOff?: (toolsOff: McpToolsOff | null) => void;
}) {
  const titleId = useId();
  const laterId = useId();
  const strictId = useId();
  const panelId = useId();
  // The server whose tools are shown.
  const [openServer, setOpenServer] = useState<string | null>(null);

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
          {all.map(name => {
            const configured = !!mcpServers?.includes(name);
            // Only a server that is on, and that Nerve can ask, has tools to turn off.
            const toolsShown = !!onToolsOff && configured && !off.has(name);
            const count = toolsOff?.[name]?.length ?? 0;
            const isOpen = toolsShown && openServer === name;
            return (
              <div key={name} className="inline-flex items-center gap-2 min-w-0">
                <Switch
                  label={configured ? name : `${name} (not configured)`}
                  checked={!off.has(name)}
                  disabled={saving}
                  onChange={(on) => turn(name, on)}
                  className="py-1.5 min-w-0 break-all"
                />
                {toolsShown && (
                  <button
                    type="button"
                    aria-label={`Tools of ${name}`}
                    aria-expanded={isOpen}
                    aria-controls={isOpen ? panelId : undefined}
                    onClick={() => {
                      if (isOpen) { setOpenServer(null); return; }
                      setOpenServer(name);
                      loadServerTools?.(name);
                    }}
                    className={`shrink-0 rounded px-1.5 py-0.5 text-xs cursor-pointer hover:bg-surface-hover ${
                      count ? 'text-warning' : 'text-text-dim hover:text-text-secondary'
                    } ${isOpen ? 'bg-surface-hover' : ''}`}
                  >
                    {count ? `${count} off` : 'Tools'}
                  </button>
                )}
              </div>
            );
          })}
        </div>
        {onToolsOff && openServer && mcpServers?.includes(openServer) && !off.has(openServer) && (
          <ServerToolsOff
            id={panelId}
            server={openServer}
            subject={subject}
            entry={serverTools[openServer]}
            value={toolsOff?.[openServer] ?? []}
            disabled={saving}
            onChange={(list) => onToolsOff(withServerOff(toolsOff, openServer, list))}
          />
        )}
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

/** The tools of one server that a job or chat cannot use, and a field that
 * turns off another one. A name can be typed when the server cannot be asked. */
function ServerToolsOff({ id, server, subject, entry, value, disabled, onChange }: {
  id: string;
  server: string;
  subject: string;
  /** Absent before the server is asked. */
  entry: McpServerTools | undefined;
  value: string[];
  disabled: boolean;
  onChange: (tools: string[]) => void;
}) {
  return (
    <div id={id} className="mt-2 rounded-md border border-border-subtle p-2 min-w-0">
      <p className="text-xs text-text-dim break-words">Tools of {server} that the {subject} cannot use</p>
      {entry?.error && (
        <p role="alert" className="mt-1 text-xs text-warning break-words">
          {/[.!?]$/.test(entry.error) ? entry.error : `${entry.error}.`} You can still type the name of a tool.
        </p>
      )}
      <ToolPicker
        subject={subject}
        tools={entry?.tools ?? null}
        value={value}
        disabled={disabled}
        onChange={onChange}
        listLabel={`Tools of ${server} that are off`}
        fieldLabel={`Turn off a tool of ${server}`}
        placeholder={entry?.error ? 'Type the name of a tool to turn off' : 'Turn off a tool: search by name or by what it does'}
        unlistedHint={`${server} did not list a tool of this name. If it has one, the ${subject} cannot use it; otherwise the name does nothing.`}
        freeText
        typedLabel={(name) => `Turn off “${name}”`}
      />
    </div>
  );
}

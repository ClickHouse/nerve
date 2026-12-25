import { useEffect, useId } from 'react';
import { useCronStore, type CronMcpChoice } from '../../stores/cronStore';
import { Select, Switch } from '../ui';

/** The choice that turns exactly `off` off, with later servers on or off. */
function choiceOf(names: string[], off: Set<string>, laterOn: boolean): CronMcpChoice {
  if (!laterOn) return { mode: 'only', servers: names.filter(name => !off.has(name)) };
  const servers = names.filter(name => off.has(name));
  return { mode: servers.length ? 'exclude' : 'all', servers };
}

/** What a strict job keeps besides its MCP servers: a way to tell the result. */
const STRICT_TOOLS = ['notify'];

/**
 * What a job's sessions can use: a switch for each MCP server, what happens to
 * a server that is added later, and whether the job gets anything besides the
 * servers. A change is saved at once.
 */
export function JobMcpServers({ jobId, choice, toolsOnly }: {
  jobId: string;
  choice: CronMcpChoice;
  toolsOnly: string[] | null;
}) {
  const { mcpServers, savingMcp, mcpError, loadMcpServers, setJobMcp, setJobTools } = useCronStore();
  const titleId = useId();
  const laterId = useId();
  const strictId = useId();

  useEffect(() => { void loadMcpServers(); }, [loadMcpServers]);

  // A name in the job's choice stays visible when its server is gone.
  const names = mcpServers && [...new Set([...mcpServers, ...choice.servers])].sort();
  const laterOn = choice.mode !== 'only';
  const saving = savingMcp === jobId;

  const servers = (all: string[]) => {
    const off = new Set(all.filter(name => choice.servers.includes(name) === laterOn));
    const turn = (name: string, on: boolean) => {
      const next = new Set(off);
      if (on) next.delete(name); else next.add(name);
      void setJobMcp(jobId, choiceOf(all, next, laterOn));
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
            onChange={(e) => void setJobMcp(jobId, choiceOf(all, off, e.target.value === 'on'))}
            options={[{ value: 'on', label: 'On' }, { value: 'off', label: 'Off' }]}
          />
        </div>
      </div>
    );
  };

  return (
    <div className="mt-3 pt-3 border-t border-border-subtle">
      {names && names.length > 0 && servers(names)}
      <Switch
        label="Strict: no other tools"
        aria-describedby={strictId}
        checked={toolsOnly !== null}
        disabled={saving}
        onChange={(on) => void setJobTools(jobId, on ? STRICT_TOOLS : null)}
        className="py-1.5"
      />
      <p id={strictId} className="text-xs text-text-dim">
        {toolsOnly === null
          ? 'The job can also use the terminal, files, the web and the tools of Nerve.'
          : `Besides its MCP servers, the job can use only: ${toolsOnly.join(', ') || 'nothing'}.`}
      </p>
      {mcpError?.jobId === jobId && (
        <p role="alert" className="mt-2 text-xs text-error">{mcpError.message}</p>
      )}
    </div>
  );
}

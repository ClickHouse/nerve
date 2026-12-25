import { useEffect, useId } from 'react';
import { useCronStore, type CronMcpChoice } from '../../stores/cronStore';
import { Select, Switch } from '../ui';

/** The choice that turns exactly `off` off, with later servers on or off. */
function choiceOf(names: string[], off: Set<string>, laterOn: boolean): CronMcpChoice {
  if (!laterOn) return { mode: 'only', servers: names.filter(name => !off.has(name)) };
  const servers = names.filter(name => off.has(name));
  return { mode: servers.length ? 'exclude' : 'all', servers };
}

/**
 * The MCP servers that a job's sessions get: a switch for each server, and
 * what happens to a server that is added later. A change is saved at once.
 */
export function JobMcpServers({ jobId, choice }: { jobId: string; choice: CronMcpChoice }) {
  const { mcpServers, savingMcp, mcpError, loadMcpServers, setJobMcp } = useCronStore();
  const titleId = useId();
  const laterId = useId();

  useEffect(() => { void loadMcpServers(); }, [loadMcpServers]);

  if (mcpServers === null) return null;
  // A name in the job's choice stays visible when its server is gone.
  const names = [...new Set([...mcpServers, ...choice.servers])].sort();
  if (names.length === 0) return null;

  const laterOn = choice.mode !== 'only';
  const off = new Set(names.filter(name => choice.servers.includes(name) === laterOn));
  const saving = savingMcp === jobId;

  const turn = (name: string, on: boolean) => {
    const next = new Set(off);
    if (on) next.delete(name); else next.add(name);
    void setJobMcp(jobId, choiceOf(names, next, laterOn));
  };

  return (
    <div role="group" aria-labelledby={titleId} className="mt-3 pt-3 border-t border-border-subtle">
      <div id={titleId} className="text-xs text-text-dim mb-1.5">MCP servers</div>
      <div className="flex flex-wrap gap-x-5 gap-y-1">
        {names.map(name => (
          <Switch
            key={name}
            label={mcpServers.includes(name) ? name : `${name} (not configured)`}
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
          onChange={(e) => void setJobMcp(jobId, choiceOf(names, off, e.target.value === 'on'))}
          options={[{ value: 'on', label: 'On' }, { value: 'off', label: 'Off' }]}
        />
      </div>
      {mcpError?.jobId === jobId && (
        <p role="alert" className="mt-2 text-xs text-error">{mcpError.message}</p>
      )}
    </div>
  );
}

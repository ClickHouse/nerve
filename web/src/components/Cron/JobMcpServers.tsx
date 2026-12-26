import { useEffect } from 'react';
import { useCronStore, type CronMcpChoice } from '../../stores/cronStore';
import { ToolAccessControls } from '../ToolAccessControls';

/** What a strict job keeps besides its MCP servers: a way to tell the result. */
const STRICT_TOOLS = ['notify'];

/** What a job's sessions can use. A change is saved at once. */
export function JobMcpServers({ jobId, choice, toolsOnly }: {
  jobId: string;
  choice: CronMcpChoice;
  toolsOnly: string[] | null;
}) {
  const { mcpServers, tools, savingMcp, mcpError, loadMcpServers, loadTools, setJobMcp, setJobTools } = useCronStore();

  useEffect(() => { void loadMcpServers(); }, [loadMcpServers]);
  useEffect(() => { void loadTools(); }, [loadTools]);

  return (
    <div className="mt-3 pt-3 border-t border-border-subtle">
      <ToolAccessControls
        subject="job"
        mcpServers={mcpServers}
        tools={tools}
        choice={choice}
        toolsOnly={toolsOnly}
        strictTools={STRICT_TOOLS}
        saving={savingMcp === jobId}
        onChoice={(next) => void setJobMcp(jobId, next)}
        onTools={(tools) => void setJobTools(jobId, tools)}
      />
      {toolsOnly && !toolsOnly.includes('notify') && (
        <p className="mt-2 text-xs text-warning">Without notify, the job cannot send you its result.</p>
      )}
      {mcpError?.jobId === jobId && (
        <p role="alert" className="mt-2 text-xs text-error">{mcpError.message}</p>
      )}
    </div>
  );
}

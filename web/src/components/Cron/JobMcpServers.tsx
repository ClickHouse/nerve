import { useEffect } from 'react';
import { useCronStore, type CronMcpChoice, type McpToolsOff } from '../../stores/cronStore';
import { ToolAccessControls } from '../ToolAccessControls';

/** What a strict job keeps besides its MCP servers: a way to tell the result. */
const STRICT_TOOLS = ['notify'];

/** What a job's sessions can use. A change is saved at once. */
export function JobMcpServers({ jobId, choice, toolsOnly, toolsOff = null }: {
  jobId: string;
  choice: CronMcpChoice;
  toolsOnly: string[] | null;
  /** The tools of its servers that the job cannot use; null for none. */
  toolsOff?: McpToolsOff | null;
}) {
  const {
    mcpServers, tools, serverTools, savingMcp, mcpError,
    loadMcpServers, loadTools, loadServerTools, setJobMcp, setJobTools, setJobMcpTools,
  } = useCronStore();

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
        toolsOff={toolsOff}
        serverTools={serverTools}
        loadServerTools={(server) => void loadServerTools(server)}
        onToolsOff={(next) => void setJobMcpTools(jobId, next)}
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

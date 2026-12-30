import { useState } from 'react';
import { ChevronRight, ChevronDown, Terminal, Loader2, ArrowUpRight } from '../../ui/icons';
import type { ToolCallBlockData } from '../../../types/chat';
import type { AgentView } from '../../../types/agents';
import { useAgentStore } from '../../../stores/agentStore';
import { useChatStore } from '../../../stores/chatStore';
import { agentForBlock, isLive } from '../../../stores/helpers/agentSelectors';
import { BackgroundHint } from '../agents/BackgroundHint';

/**
 * The label of a Bash call that runs, or ran, as a background shell: one the
 * model started with `run_in_background`, or one that was moved there.
 */
function backgroundLabel(shell: AgentView): string {
  if (isLive(shell)) return 'In background';
  const exit = /exit code (-?\d+)/.exec(shell.summary ?? '');
  if (exit) return `Background · exit ${exit[1]}`;
  switch (shell.status) {
    case 'completed': return 'Background · done';
    case 'failed': return 'Background · failed';
    case 'stopped': return 'Background · stopped';
    default: return 'Background · ended';
  }
}

export function BashToolBlock({ block }: { block: ToolCallBlockData }) {
  const [expanded, setExpanded] = useState(false);
  const isRunning = block.status === 'running';
  const command = String(block.input.command || '');
  const truncatedCmd = command.length > 80 ? command.slice(0, 80) + '...' : command;
  const shell = useAgentStore(s => {
    const agent = agentForBlock(s, block);
    return agent?.kind === 'shell' ? agent : null;
  });
  const shellLive = shell !== null && isLive(shell);
  const iconClass = shellLive
    ? 'text-hue-violet'
    : block.isError || shell?.status === 'failed' ? 'text-error' : 'text-hue-emerald';

  return (
    <>
      <div className="my-1.5 border border-border rounded-lg bg-bg-sunken overflow-hidden">
        <button
          onClick={() => setExpanded(!expanded)}
          className="flex items-center gap-2 w-full px-3 py-2 text-left cursor-pointer hover:bg-surface-hover transition-colors"
        >
          {isRunning
            ? <Loader2 size={14} className="text-accent animate-spin shrink-0" />
            : <Terminal size={14} className={`shrink-0 ${iconClass}`} />
          }
          <span className="text-hue-emerald text-sm leading-tight font-mono select-none">$</span>
          <span className="text-sm leading-tight font-mono text-text-secondary truncate">{truncatedCmd}</span>
          <div className="ml-auto shrink-0 flex items-center gap-2">
            {shell && !isRunning && (
              <span
                className={`inline-flex items-center gap-1.5 px-2 py-px rounded-full border border-border bg-surface text-2xs whitespace-nowrap ${
                  shellLive ? 'text-hue-violet' : 'text-text-muted'
                }`}
              >
                {shellLive && <span className="size-1.5 rounded-full bg-hue-violet animate-pulse" aria-hidden="true" />}
                {backgroundLabel(shell)}
              </span>
            )}
            {expanded ? <ChevronDown size={14} className="text-text-faint" /> : <ChevronRight size={14} className="text-text-faint" />}
          </div>
        </button>

        {expanded && (
          <div className="border-t border-surface-raised">
            {/* Full command */}
            {command.length > 80 && (
              <div className="px-3 py-2 border-b border-surface-raised">
                <pre className="text-xs font-mono text-text-secondary whitespace-pre-wrap">{command}</pre>
              </div>
            )}

            {/* Output */}
            {block.result !== undefined && (
              <pre className={`px-3 py-2 text-xs font-mono whitespace-pre-wrap max-h-80 overflow-y-auto ${block.isError ? 'text-error' : 'text-text-muted'}`}>
                {block.result}
              </pre>
            )}

            {/* A background shell's output is in its agent tab. */}
            {shell && !isRunning && (
              <div className="px-3 pb-2">
                <button
                  type="button"
                  onClick={() => useChatStore.getState().openAgentTab(shell.id)}
                  className="inline-flex items-center gap-1 text-xs text-text-muted cursor-pointer hover:text-text-secondary hover:underline underline-offset-2"
                >
                  Open the output <ArrowUpRight size={12} aria-hidden="true" />
                </button>
              </div>
            )}

            {isRunning && block.result === undefined && (
              <div className="px-3 py-3 text-xs text-text-dim flex items-center gap-2">
                <Loader2 size={12} className="animate-spin" /> Running...
              </div>
            )}
          </div>
        )}
      </div>
      <BackgroundHint toolUseId={block.toolUseId} running={isRunning} what="command" />
    </>
  );
}

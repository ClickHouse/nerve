import { useState } from 'react';
import { ChevronRight, ChevronDown, Terminal, FileText, Search, Globe, Loader2, Bot } from '../ui/icons';
import { Button } from '../ui';
import type { ToolCallBlockData } from '../../types/chat';
import type { ToolCallGroup } from '../../types/renderBlocks';
import { workflowRunCardId } from '../../utils/workflowRunCards';
import { useMessageViewEnv } from './view/messageViewEnv';

const TOOL_ICONS: Record<string, typeof Terminal> = {
  Bash: Terminal,
  Read: FileText,
  Write: FileText,
  Edit: FileText,
  Grep: Search,
  Glob: Search,
  WebSearch: Globe,
  WebFetch: Globe,
  Agent: Bot,
  Task: Bot,
};

/** How many items to always show at the bottom of a collapsed group. */
const VISIBLE_TAIL = 3;
/**
 * Agent spawns are one line each and a wave launches several at once, so a
 * group of them keeps more in view (8, then "Show N more agents").
 */
const VISIBLE_AGENT_TAIL = 8;

const isAgentTool = (tool: string) => tool === 'Agent' || tool === 'Task';

export function ToolCallGroupBlock({
  group,
  repeatRunCalls,
}: {
  group: ToolCallGroup;
  /** Tool-use ids to render as repeat workflow-run rows (see ToolCallBlock). */
  repeatRunCalls?: ReadonlySet<string>;
}) {
  const { ToolCall, live } = useMessageViewEnv();
  const [expanded, setExpanded] = useState(false);
  const { tool, blocks } = group;

  const agents = isAgentTool(tool);
  const total = blocks.length;
  const tailStart = Math.max(0, total - (agents ? VISIBLE_AGENT_TAIL : VISIBLE_TAIL));

  // A call that holds a workflow-run card stays visible when the group is
  // collapsed. The card is the only live view of its run (status, spend, Kill),
  // and the repeat rows for that run refer to it. So a group of calls for
  // different runs shows every card instead of hiding the older ones.
  const holdsRunCard = (block: ToolCallBlockData) =>
    repeatRunCalls !== undefined
    && workflowRunCardId(block) !== null
    && !repeatRunCalls.has(block.toolUseId);
  const isShown = (block: ToolCallBlockData, i: number) =>
    expanded || i >= tailStart || holdsRunCard(block);

  const hiddenCount = blocks.filter((b, i) => i < tailStart && !holdsRunCard(b)).length;
  const needsCollapsing = hiddenCount > 0;

  const Icon = TOOL_ICONS[tool] || Terminal;
  // In a view where nothing is live, a call stored as running did not finish.
  const hasRunning = live && blocks.some(b => b.status === 'running');
  const hasError = blocks.some(b => b.isError);

  return (
    <div className="my-0.5">
      {/* Collapse bar — only shown for groups of 4+ that hide at least one call */}
      {needsCollapsing && (
        <Button
          variant="subtle"
          size="sm"
          fullWidth
          onClick={() => setExpanded(!expanded)}
          aria-expanded={expanded}
          className="justify-start gap-2 rounded-md text-left leading-tight"
        >
          {hasRunning
            ? <Loader2 size={12} className="text-accent animate-spin shrink-0" />
            : <Icon size={12} className={`shrink-0 ${hasError ? 'text-hue-red' : 'text-text-faint'}`} />
          }
          <span className={agents ? 'font-medium' : 'font-mono font-medium'}>
            {expanded
              ? 'Collapse'
              : agents
                ? `Show ${hiddenCount} more agent${hiddenCount === 1 ? '' : 's'}`
                : `Show ${hiddenCount} more`}
          </span>
          <span className="text-text-faint">·</span>
          <span className="text-text-faint">{agents ? `${total} agents` : `${total} ${tool} calls`}</span>
          <div className="ml-auto shrink-0">
            {expanded
              ? <ChevronDown size={12} className="text-text-faint" />
              : <ChevronRight size={12} className="text-text-faint" />
            }
          </div>
        </Button>
      )}

      {/* In order: every call when expanded; else the last 3 (8 for agent
          spawns) plus any workflow-run card holders before them. */}
      {blocks.map((block, i) => isShown(block, i) && (
        <ToolCall key={block.toolUseId} block={block} repeatRunCard={repeatRunCalls?.has(block.toolUseId)} />
      ))}
    </div>
  );
}

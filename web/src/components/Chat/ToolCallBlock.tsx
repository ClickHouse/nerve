import { useState } from 'react';
import { ChevronRight, ChevronDown, Terminal, FileText, Search, Globe, Loader2 } from '../ui/icons';
import { Button } from '../ui';
import { getToolSummary } from '../../utils/toolSummary';
import type { ToolCallBlockData } from '../../types/chat';
import { EditToolBlock } from './tools/EditToolBlock';
import { SendFileBlock } from './tools/SendFileBlock';
import { PublishArtifactBlock } from './tools/PublishArtifactBlock';
import { isPublishArtifactTool } from './tools/publishedArtifact';
import { SendImageBlock } from './tools/SendImageBlock';
import { BashToolBlock } from './tools/BashToolBlock';
import { FileToolBlock } from './tools/FileToolBlock';
import { MemoryToolBlock } from './tools/MemoryToolBlock';
import { TaskToolBlock } from './tools/TaskToolBlock';
import { CCTaskToolBlock } from './tools/CCTaskToolBlock';
import { ScheduleWakeupBlock } from './tools/ScheduleWakeupBlock';
import { SleepBlock } from './tools/SleepBlock';
import { SourceToolBlock } from './tools/SourceToolBlock';
import { AgentLine } from './agents/AgentLine';
import { WorkflowToolBlock } from './tools/WorkflowToolBlock';
import { QuestionBlock } from './tools/QuestionBlock';
import { FormBlock } from './tools/FormBlock';
import { isAskFormTool } from './tools/formQuestions';
import { LibraryInstallBlock } from './tools/LibraryInstallBlock';
import { isLibraryOfferTool } from './tools/libraryInstall';
import { PlanApprovalBlock } from './tools/PlanApprovalBlock';
import { PlanToolBlock } from './tools/PlanToolBlock';
import { SkillToolBlock } from './tools/SkillToolBlock';
import { NotificationToolBlock } from './tools/NotificationToolBlock';
import { AskUserBlock } from './tools/AskUserBlock';
import { toolBaseName } from '../../utils/toolNames';
import { WorkflowRunRepeatBlock, WorkflowRunToolBlock } from './tools/WorkflowRunToolBlock';
import { workflowRunCardId } from '../../utils/workflowRunCards';
import { McpAppBlock } from './mcpApps/McpAppBlock';
import { useMcpAppsStore } from '../../stores/mcpAppsStore';

const TOOL_ICONS: Record<string, typeof Terminal> = {
  Bash: Terminal,
  Read: FileText,
  Write: FileText,
  Edit: FileText,
  Grep: Search,
  Glob: Search,
  WebSearch: Globe,
  WebFetch: Globe,
};

export function ToolCallBlock({
  block,
  repeatRunCard = false,
}: {
  block: ToolCallBlockData;
  /**
   * The run this workflow_run_* call refers to already has a card earlier in
   * the message (see findRepeatWorkflowRunCalls): render a compact row.
   */
  repeatRunCard?: boolean;
}) {
  // A tool of an MCP server that has an interactive view (MCP Apps), on a
  // Nerve that hosts them: the ordinary card, folded, and the view under it.
  // With the feature off the call is routed below like any other.
  const mcpAppsEnabled = useMcpAppsStore(s => s.enabled);
  if (block.mcpApp && mcpAppsEnabled) {
    return <McpAppBlock block={block} app={block.mcpApp} chrome={<GenericToolBlock block={block} />} />;
  }

  // Route to specialized renderers
  switch (block.tool) {
    case 'Edit':
      return <EditToolBlock block={block} />;
    case 'Bash':
      return <BashToolBlock block={block} />;
    case 'Read':
    case 'Write':
      return <FileToolBlock block={block} />;
    // Sub-agent spawn: Claude Code 2.1.x renamed "Task" → "Agent". Match both.
    // The live line of the agent record; old history without a record keeps
    // the legacy sub-agent card.
    case 'Agent':
    case 'Task':
      return <AgentLine block={block} />;
    // Dynamic workflow: compact card in chat; live phase/agent tree in panel.
    case 'Workflow':
      return <WorkflowToolBlock block={block} />;
    // Claude Code 2.1+ task tools (replacement for TodoWrite). Compact card
    // in chat; full list shown by the TaskPanel below the message stream.
    case 'TaskCreate':
    case 'TaskUpdate':
    case 'TaskList':
    case 'TaskGet':
    case 'TaskStop':
    case 'TaskOutput':
      return <CCTaskToolBlock block={block} />;
    // The Claude CLI's own wakeup tool, in older conversations (sessions
    // now schedule with Nerve's schedule_wakeup, below): the same card.
    case 'ScheduleWakeup':
      return <ScheduleWakeupBlock block={block} />;
    // The model of a Codex chat waits inside its turn (its sleep tool).
    case 'Sleep':
      return <SleepBlock block={block} />;
    case 'AskUserQuestion':
      return <QuestionBlock block={block} />;
    case 'ExitPlanMode':
    case 'EnterPlanMode':
      return <PlanApprovalBlock block={block} />;
  }

  // Nerve's ask_form (`mcp__nerve__ask_form`) — the form card; a call with
  // no question to show stays a plain tool call.
  if (isAskFormTool(block.tool)) {
    return <FormBlock block={block} fallback={<GenericToolBlock block={block} />} />;
  }
  // Nerve's library_offer_install: the card that offers library skills; a
  // call that shows no card stays a plain tool call.
  if (isLibraryOfferTool(block.tool)) {
    return <LibraryInstallBlock block={block} fallback={<GenericToolBlock block={block} />} />;
  }

  // Nerve's send_file (`mcp__nerve__send_file`): the image or a download card, no tool chrome.
  const baseName = toolBaseName(block.tool);
  if (baseName === 'send_file') return <SendFileBlock block={block} />;
  // Nerve's publish_artifact: the viewer of the platform in a frame, or a link card.
  if (isPublishArtifactTool(block.tool)) return <PublishArtifactBlock block={block} />;
  // Nerve's send_image: the image in the chat, with its caption.
  if (baseName === 'send_image') return <SendImageBlock block={block} />;

  // Nerve's schedule_wakeup: the wakeup card.
  if (baseName === 'schedule_wakeup') return <ScheduleWakeupBlock block={block} />;

  // Nerve's notification tools (`mcp__nerve__ask_user`, `mcp__nerve__notify`)
  if (baseName === 'ask_user') return <AskUserBlock block={block} />;
  if (baseName === 'notify') return <NotificationToolBlock block={block} />;

  // Workflow runs (workflow_run_start / workflow_run_status) — live run card
  // fed by the runs store (global workflow_run_update WS event). The run id
  // only exists in the tool result, so while the call is still running (or
  // errored, e.g. "no such workflow run") fall through to the generic block.
  // Only the first call per run in a message gets the full card; later calls
  // for the same run would repeat it, so they get a compact row.
  const runId = workflowRunCardId(block);
  if (runId) {
    return repeatRunCard
      ? <WorkflowRunRepeatBlock block={block} runId={runId} />
      : <WorkflowRunToolBlock block={block} runId={runId} />;
  }

  // MCP tool routing by name pattern
  if (block.tool.includes('list_sources') || block.tool.includes('poll_source') || block.tool.includes('poll_all') || block.tool.includes('read_source')) {
    return <SourceToolBlock block={block} />;
  }
  if (block.tool.includes('memory') || block.tool.includes('memorize') || block.tool.includes('recall') || block.tool.includes('conversation_history') || block.tool.includes('sync_status')) {
    return <MemoryToolBlock block={block} />;
  }
  if (block.tool.includes('plan_')) {
    return <PlanToolBlock block={block} />;
  }
  if (block.tool.includes('skill_list') || block.tool.includes('skill_get') || block.tool.includes('skill_read_reference') || block.tool.includes('skill_run_script') || block.tool.includes('skill_create') || block.tool.includes('skill_update')) {
    return <SkillToolBlock block={block} />;
  }
  if (block.tool.includes('task_')) {
    return <TaskToolBlock block={block} />;
  }

  // Generic fallback
  return <GenericToolBlock block={block} />;
}

function GenericToolBlock({ block }: { block: ToolCallBlockData }) {
  const [expanded, setExpanded] = useState(false);
  const Icon = TOOL_ICONS[block.tool] || Terminal;
  const summary = getToolSummary(block.tool, block.input);
  const isRunning = block.status === 'running';

  return (
    <div className="my-1.5 border border-border rounded-lg bg-surface overflow-hidden">
      <Button
        variant="subtle"
        size="md"
        fullWidth
        onClick={() => setExpanded(!expanded)}
        aria-expanded={expanded}
        className="justify-start text-left rounded-none"
      >
        {isRunning
          ? <Loader2 size={14} className="text-accent animate-spin shrink-0" />
          : <Icon size={14} className={`shrink-0 ${block.isError ? 'text-hue-red' : 'text-text-muted'}`} />
        }
        <span className="text-sm font-mono font-medium text-text-secondary">{block.tool}</span>
        {summary && <span className="text-xs text-text-dim truncate font-mono">{summary}</span>}
        <div className="ml-auto shrink-0">
          {expanded ? <ChevronDown size={14} className="text-text-faint" /> : <ChevronRight size={14} className="text-text-faint" />}
        </div>
      </Button>

      {expanded && (
        <div className="border-t border-border">
          {/* Input */}
          <div className="px-3 py-2">
            <div className="text-2xs uppercase tracking-wider text-text-faint mb-1">Input</div>
            <pre className="text-xs text-text-muted font-mono whitespace-pre-wrap overflow-x-auto max-h-60 overflow-y-auto bg-bg rounded p-2 border border-border-subtle">
              {JSON.stringify(block.input, null, 2)}
            </pre>
          </div>

          {/* Result */}
          {block.result !== undefined && (
            <div className="px-3 py-2 border-t border-border-subtle">
              <div className="text-2xs uppercase tracking-wider text-text-faint mb-1">
                {block.isError ? 'Error' : 'Result'}
              </div>
              <pre className={`text-xs font-mono whitespace-pre-wrap overflow-x-auto max-h-80 overflow-y-auto bg-bg rounded p-2 border border-border-subtle ${block.isError ? 'text-hue-red' : 'text-text-muted'}`}>
                {block.result}
              </pre>
            </div>
          )}

          {isRunning && block.result === undefined && (
            <div className="px-3 py-3 text-xs text-text-dim flex items-center gap-2 border-t border-border-subtle">
              <Loader2 size={12} className="animate-spin" /> Running...
            </div>
          )}
        </div>
      )}
    </div>
  );
}

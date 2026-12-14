import type { WSMessage } from '../../api/websocket';
import type { ChatMessage, MessageBlock, PanelTab, AgentStatus } from '../../types/chat';
import { extractResultText } from '../../utils/extractResultText';
import { hydrateMessage } from '../../utils/hydrateMessage';
import { mcpAppRef, mcpAppResult } from '../../utils/mcpAppFields';
import type { TodoItem, CCTask } from '../chatStore';
import {
  applyCCTaskCreateInput,
  applyCCTaskUpdateInput,
  parseCCTaskListResult,
  parseCCTaskGetResult,
  parseCCTaskCreateResult,
} from './ccTasks';

/**
 * Apply a single stream event to a blocks array (pure function for replay).
 * Skips events with parent_tool_use_id — a subagent's work belongs to its
 * transcript, never to the main chat (mirrors the live handlers).
 */
export function applyStreamEvent(blocks: MessageBlock[], event: WSMessage): MessageBlock[] {
  if ('parent_tool_use_id' in event && event.parent_tool_use_id) return blocks;

  const result = [...blocks];
  switch (event.type) {
    case 'thinking': {
      const last = result[result.length - 1];
      if (last?.type === 'thinking') {
        result[result.length - 1] = { ...last, content: last.content + event.content };
      } else {
        result.push({ type: 'thinking', content: event.content });
      }
      break;
    }
    case 'token': {
      const last = result[result.length - 1];
      if (last?.type === 'text') {
        result[result.length - 1] = { ...last, content: last.content + event.content };
      } else {
        result.push({ type: 'text', content: event.content });
      }
      break;
    }
    case 'tool_use': {
      const mcpApp = mcpAppRef(event.mcp_app);
      result.push({
        type: 'tool_call',
        toolUseId: event.tool_use_id || '',
        tool: event.tool,
        input: event.input,
        status: 'running',
        // As live (handleToolUse): the view of an MCP Apps tool.
        ...(mcpApp ? { mcpApp } : {}),
      });
      break;
    }
    case 'tool_result': {
      for (let i = 0; i < result.length; i++) {
        const b = result[i];
        if (b.type === 'tool_call' && b.toolUseId === event.tool_use_id) {
          const appResult = b.mcpApp ? mcpAppResult(event.mcp_app_result) : undefined;
          result[i] = {
            ...b, result: event.result, isError: event.is_error, status: 'complete' as const,
            ...(appResult ? { mcpAppResult: appResult } : {}),
          };
          break;
        }
      }
      break;
    }
    case 'tool_output': {
      // As live (handleToolOutput): the call's output so far.
      for (let i = 0; i < result.length; i++) {
        const b = result[i];
        if (b.type === 'tool_call' && b.toolUseId === event.tool_use_id) {
          result[i] = { ...b, result: `${b.result ?? ''}${event.content}`, status: 'running' as const };
          break;
        }
      }
      break;
    }
    case 'workflow_progress': {
      for (let i = result.length - 1; i >= 0; i--) {
        const b = result[i];
        if (b.type === 'tool_call' && b.toolUseId === event.tool_use_id) {
          result[i] = { ...b, workflow: event.workflow };
          break;
        }
      }
      break;
    }
    case 'wakeup': {
      if (!result.some((b) => b.type === 'wakeup')) {
        result.unshift({ type: 'wakeup' });
      }
      break;
    }
    case 'auto_turn': {
      if (!result.some((b) => b.type === 'auto')) {
        result.unshift({
          type: 'auto',
          ...(event.triggers ? { triggers: event.triggers } : {}),
          ...(typeof event.more === 'number' ? { more: event.more } : {}),
        });
      }
      break;
    }
    case 'model_changed': {
      result.push({
        type: 'model_change',
        from: event.from_model,
        to: event.to_model,
        downgrade: event.downgrade,
      });
      break;
    }
  }
  return result;
}

/**
 * Replay the buffered events of the running turn. A steered message splits
 * the turn (``steer_delivered``): the reply up to it and the message itself
 * become rows (``livePart``), and ``blocks`` is the reply after the last one.
 * A result of a tool call that started before a steered message goes to the
 * row that holds the call. ``steered`` holds the ids of the steered messages.
 */
export function replayTurn(events: WSMessage[]): {
  parts: ChatMessage[]; blocks: MessageBlock[]; steered: Set<string>;
} {
  const parts: ChatMessage[] = [];
  const steered = new Set<string>();
  let blocks: MessageBlock[] = [];
  for (const event of events) {
    if (event.type === 'steer_delivered') {
      blocks = withoutRetracted(blocks, event.retracted_text ?? '');
      if (blocks.length > 0) parts.push({ role: 'assistant', blocks, livePart: true });
      parts.push({
        ...hydrateMessage({ role: 'user', content: event.content, blocks: event.blocks ?? undefined, actor_id: event.actor_id ?? null }),
        client_msg_id: event.client_msg_id,
        livePart: true,
      });
      steered.add(event.client_msg_id);
      blocks = [];
      continue;
    }
    if ((event.type === 'tool_result' || event.type === 'tool_output' || event.type === 'workflow_progress')
        && !hasToolCall(blocks, event.tool_use_id)) {
      const at = lastPartWithCall(parts, event.tool_use_id);
      if (at >= 0) {
        parts[at] = { ...parts[at], blocks: applyStreamEvent(parts[at].blocks, event) };
        continue;
      }
    }
    blocks = applyStreamEvent(blocks, event);
  }
  return { parts, blocks, steered };
}

export function hasToolCall(blocks: MessageBlock[], toolUseId: string | null | undefined): boolean {
  return !!toolUseId && blocks.some(b => b.type === 'tool_call' && b.toolUseId === toolUseId);
}

/** The index of the last ``livePart`` row that holds this tool call, or -1. */
export function lastPartWithCall(messages: ChatMessage[], toolUseId: string | null | undefined): number {
  for (let i = messages.length - 1; i >= 0; i--) {
    if (messages[i].livePart && hasToolCall(messages[i].blocks, toolUseId)) return i;
  }
  return -1;
}

/** ``blocks`` without ``retracted`` at the end of its last text block (the
 *  runtime took that streamed text back). */
export function withoutRetracted(blocks: MessageBlock[], retracted: string): MessageBlock[] {
  const last = blocks[blocks.length - 1];
  if (!retracted || last?.type !== 'text' || !last.content.endsWith(retracted)) return blocks;
  const content = last.content.slice(0, -retracted.length);
  return content
    ? [...blocks.slice(0, -1), { ...last, content }]
    : blocks.slice(0, -1);
}

/**
 * Rebuild panel tabs from buffered WS events (for reconnect replay): the
 * Workflow tabs, settled by their progress snapshots. Agent and Task spawns
 * open no tab (agent records drive the Agents panel), and a subagent's own
 * events are skipped, as live (handleToolUse / handleToolResult).
 */
export function rebuildPanelTabsFromBuffer(
  events: WSMessage[],
): { panels: PanelTab[]; activePanelId: string | null } {
  const panels: PanelTab[] = [];
  const panelMap = new Map<string, PanelTab>();

  // First pass: a tab per dynamic-workflow launch (settled below).
  for (const event of events) {
    if (event.type !== 'tool_use' || event.tool !== 'Workflow') continue;
    if (event.parent_tool_use_id) continue;
    const toolUseId = event.tool_use_id || '';
    const tab: PanelTab = {
      id: toolUseId,
      type: 'workflow',
      label: String(event.input?.name || 'Workflow'),
      subagentType: 'Workflow',
      description: '',
      content: null,
      prompt: '',
      streaming: true,
      status: 'running',
      startedAt: Date.now(),
      blocks: [],
    };
    panels.push(tab);
    panelMap.set(toolUseId, tab);
  }

  // Second pass: settle workflow tabs from their progress snapshots (last wins).
  for (const event of events) {
    if (event.type !== 'workflow_progress') continue;
    const panel = panelMap.get(event.tool_use_id);
    if (!panel) continue;
    const wf = event.workflow;
    const terminal = wf.status === 'completed' || wf.status === 'failed' || wf.status === 'stopped';
    panel.workflow = wf;
    panel.label = wf.name || panel.label;
    panel.status = wf.status === 'failed' ? 'error' : terminal ? 'complete' : 'running';
    panel.streaming = !terminal;
    panel.isError = wf.status === 'failed';
    if (terminal && wf.summary) panel.content = wf.summary;
    if (terminal) panel.completedAt = Date.now();
  }

  // Focus last running tab, or last tab overall
  const lastRunning = [...panels].reverse().find(p => p.status === 'running');
  return {
    panels,
    activePanelId: lastRunning?.id || panels[panels.length - 1]?.id || null,
  };
}

/** Derive agent status from current blocks state. */
export function deriveStatus(blocks: MessageBlock[]): AgentStatus {
  if (blocks.length === 0) return { state: 'thinking' };
  const last = blocks[blocks.length - 1];
  if (last.type === 'thinking') return { state: 'thinking' };
  if (last.type === 'text') return { state: 'writing' };
  if (last.type === 'tool_call' && last.status === 'running') return { state: 'tool', toolName: last.tool };
  return { state: 'thinking' };
}

/** Extract the latest TodoWrite todos from loaded message history. Skip if all done. */
export function extractTodosFromMessages(messages: ChatMessage[]): TodoItem[] {
  // Walk backwards to find the most recent TodoWrite tool call
  for (let i = messages.length - 1; i >= 0; i--) {
    const msg = messages[i];
    if (msg.role !== 'assistant') continue;
    for (let j = msg.blocks.length - 1; j >= 0; j--) {
      const block = msg.blocks[j];
      if (block.type === 'tool_call' && block.tool === 'TodoWrite' && Array.isArray(block.input?.todos)) {
        const todos = block.input.todos as TodoItem[];
        // Don't restore a fully-completed list — nothing useful to show
        if (todos.every(t => t.status === 'completed')) return [];
        return todos;
      }
    }
  }
  return [];
}

/**
 * Extract the latest TodoWrite todos from a list of buffered WS events.
 * Used during live reconnect (session_status with buffered_events): the
 * persisted message history may not yet include the in-flight turn, so the
 * todos panel needs to read the freshest state from the buffer.
 *
 * Returns null when the buffer contains no top-level TodoWrite, so the caller
 * can preserve whatever currentTodos was already set from persisted history.
 * Unlike extractTodosFromMessages, this does NOT skip the all-completed case;
 * the panel's own auto-hide handles that animation once the user sees it.
 */
export function extractTodosFromBuffer(events: WSMessage[]): TodoItem[] | null {
  for (let i = events.length - 1; i >= 0; i--) {
    const event = events[i];
    if (event.type !== 'tool_use') continue;
    if (event.tool !== 'TodoWrite') continue;
    // Sub-agent (Agent / Task) child TodoWrite calls belong to the panel, not the main todos.
    if ('parent_tool_use_id' in event && event.parent_tool_use_id) continue;
    const todos = (event.input as { todos?: TodoItem[] } | undefined)?.todos;
    if (Array.isArray(todos)) return todos as TodoItem[];
  }
  return null;
}

/** True for Claude Code 2.1+ task tools that drive the task panel. */
function isCCTaskTool(tool: string | undefined): boolean {
  return tool === 'TaskCreate'
    || tool === 'TaskUpdate'
    || tool === 'TaskList'
    || tool === 'TaskGet';
}

/**
 * Replay every TaskCreate / TaskUpdate / TaskList / TaskGet call across the
 * persisted message history to rebuild the current task panel. Walks
 * forward so optimistic inputs and authoritative results compose in the
 * same order they were emitted live.
 *
 * Sub-agent child task calls (parent_tool_use_id set) belong to the panel
 * tab for that sub-agent, not the main chat — same convention as TodoWrite.
 */
export function extractCCTasksFromMessages(messages: ChatMessage[]): CCTask[] {
  let tasks: CCTask[] = [];
  for (const msg of messages) {
    if (msg.role !== 'assistant') continue;
    for (const block of msg.blocks) {
      if (block.type !== 'tool_call') continue;
      if (!isCCTaskTool(block.tool)) continue;
      const input = (block.input ?? {}) as Record<string, unknown>;
      const toolUseId = block.toolUseId || '';
      // Apply input optimistically (mirrors live handler).
      if (block.tool === 'TaskCreate') {
        tasks = applyCCTaskCreateInput(tasks, input, toolUseId);
      } else if (block.tool === 'TaskUpdate') {
        tasks = applyCCTaskUpdateInput(tasks, input);
      }
      // Then reconcile with the result, if we have one and it's not an error.
      if (block.status === 'complete' && !block.isError && block.result !== undefined) {
        const resultText = extractResultText(block.result);
        if (block.tool === 'TaskList') {
          tasks = parseCCTaskListResult(resultText, tasks);
        } else if (block.tool === 'TaskCreate') {
          tasks = parseCCTaskCreateResult(resultText, tasks, toolUseId);
        } else if (block.tool === 'TaskGet') {
          tasks = parseCCTaskGetResult(resultText, tasks);
        }
        // TaskUpdate result is opaque; the input application above is enough.
      }
    }
  }
  return tasks;
}

/**
 * Buffer-side equivalent of extractCCTasksFromMessages — walks live WS
 * events to rebuild the task panel on reconnect. Returns null when no
 * relevant events are present so the caller can keep whatever was already
 * restored from persisted history.
 */
export function extractCCTasksFromBuffer(events: WSMessage[]): CCTask[] | null {
  let saw = false;
  let tasks: CCTask[] = [];
  // Track tool_use_id → tool name so we can dispatch on tool_result.
  const toolByUseId = new Map<string, string>();
  for (const event of events) {
    if ('parent_tool_use_id' in event && event.parent_tool_use_id) continue;
    if (event.type === 'tool_use' && isCCTaskTool(event.tool)) {
      saw = true;
      const input = (event.input ?? {}) as Record<string, unknown>;
      const toolUseId = event.tool_use_id || '';
      toolByUseId.set(toolUseId, event.tool);
      if (event.tool === 'TaskCreate') {
        tasks = applyCCTaskCreateInput(tasks, input, toolUseId);
      } else if (event.tool === 'TaskUpdate') {
        tasks = applyCCTaskUpdateInput(tasks, input);
      }
    } else if (event.type === 'tool_result' && event.tool_use_id) {
      const sourceTool = toolByUseId.get(event.tool_use_id);
      if (!sourceTool || event.is_error) continue;
      const resultText = extractResultText(event.result);
      if (sourceTool === 'TaskList') {
        tasks = parseCCTaskListResult(resultText, tasks);
      } else if (sourceTool === 'TaskCreate') {
        tasks = parseCCTaskCreateResult(resultText, tasks, event.tool_use_id);
      } else if (sourceTool === 'TaskGet') {
        tasks = parseCCTaskGetResult(resultText, tasks);
      }
    }
  }
  return saw ? tasks : null;
}

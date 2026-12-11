import { describe, expect, it } from 'vitest';
import type { WSMessage } from '../../api/websocket';
import type { MessageBlock } from '../../types/chat';
import type { AutoTurnTrigger } from '../../types/agents';
import { applyStreamEvent, rebuildPanelTabsFromBuffer, replayTurn, withoutRetracted } from './bufferReplay';

const SID = 's-1234';
const replay = (events: WSMessage[]): MessageBlock[] =>
  events.reduce<MessageBlock[]>((blocks, event) => applyStreamEvent(blocks, event), []);

const spawnInput = { description: 'Build the API', subagent_type: 'Plan', run_in_background: true };
const agentSpawn: WSMessage = { type: 'tool_use', session_id: SID, tool: 'Agent', tool_use_id: 'toolu_a', input: spawnInput };
const childEvents: WSMessage[] = [
  { type: 'thinking', session_id: SID, content: 'child thought', parent_tool_use_id: 'toolu_a' },
  { type: 'token', session_id: SID, content: 'child text', parent_tool_use_id: 'toolu_a' },
  { type: 'tool_use', session_id: SID, tool: 'Bash', input: { command: 'ls' }, tool_use_id: 'toolu_c', parent_tool_use_id: 'toolu_a' },
  { type: 'tool_result', session_id: SID, tool_use_id: 'toolu_c', result: 'out', parent_tool_use_id: 'toolu_a' },
];

describe('buffer replay', () => {
  it('creates no Agent tabs and keeps subagent work out of the main chat', () => {
    const events = [agentSpawn, ...childEvents];

    expect(rebuildPanelTabsFromBuffer(events)).toEqual({ panels: [], activePanelId: null });
    expect(replay(events)).toEqual([
      { type: 'tool_call', toolUseId: 'toolu_a', tool: 'Agent', input: spawnInput, status: 'running' },
    ]);
  });

  it('keeps Workflow tabs and settles them from their progress', () => {
    const events: WSMessage[] = [
      { type: 'tool_use', session_id: SID, tool: 'Workflow', input: { name: 'release-wave' }, tool_use_id: 'toolu_wf' },
      { type: 'tool_use', session_id: SID, tool: 'Workflow', input: { name: 'nested' }, tool_use_id: 'toolu_nested', parent_tool_use_id: 'toolu_a' },
      {
        type: 'workflow_progress', session_id: SID, tool_use_id: 'toolu_wf',
        workflow: { name: 'release-wave', status: 'completed', summary: 'Shipped', phases: [], agents: [] },
      },
    ];

    const { panels, activePanelId } = rebuildPanelTabsFromBuffer(events);

    expect(panels.map(p => [p.id, p.type, p.status, p.content])).toEqual([['toolu_wf', 'workflow', 'complete', 'Shipped']]);
    expect(activePanelId).toBe('toolu_wf');
  });

  it('rebuilds the view of an MCP Apps tool call and its result', () => {
    const app = { server: 'example-server', tool: 'get-time', resource_uri: 'ui://example/view.html' };
    const appResult = { content: [{ type: 'text', text: '10:00' }], structuredContent: { time: '10:00' } };
    const call = { type: 'tool_use' as const, session_id: SID, tool: 'mcp__example-server__get-time', input: {} };

    const blocks = replay([
      { ...call, tool_use_id: 'toolu_app', mcp_app: app },
      { ...call, tool_use_id: 'toolu_plain' },
      { type: 'tool_result', session_id: SID, tool_use_id: 'toolu_app', result: '10:00', mcp_app_result: appResult },
      { type: 'tool_result', session_id: SID, tool_use_id: 'toolu_plain', result: '10:00', mcp_app_result: appResult },
    ]);

    expect(blocks).toEqual([
      {
        type: 'tool_call', toolUseId: 'toolu_app', tool: 'mcp__example-server__get-time', input: {},
        status: 'complete', result: '10:00', isError: undefined,
        mcpApp: { server: 'example-server', tool: 'get-time', resourceUri: 'ui://example/view.html' },
        mcpAppResult: appResult,
      },
      {
        type: 'tool_call', toolUseId: 'toolu_plain', tool: 'mcp__example-server__get-time', input: {},
        status: 'complete', result: '10:00', isError: undefined,
      },
    ]);
    expect('mcpAppResult' in blocks[1]).toBe(false);
  });

  it('keeps what triggered an autonomous turn', () => {
    const trigger: AutoTurnTrigger = { agent_id: 'ag_000000000001', label: 'build-chart', kind: 'agent', status: 'completed' };

    const blocks = replay([
      { type: 'token', session_id: SID, content: 'build-chart passed' },
      { type: 'auto_turn', session_id: SID, triggers: [trigger], more: 1 },
    ]);

    expect(blocks[0]).toEqual({ type: 'auto', triggers: [trigger], more: 1 });
    expect(replay([{ type: 'auto_turn', session_id: SID }])).toEqual([{ type: 'auto' }]);
  });
});

describe('replaying a turn with steered messages', () => {
  const delivered = (id: string, content: string, retracted = ''): WSMessage => ({
    type: 'steer_delivered', session_id: SID, client_msg_id: id, content, blocks: null,
    actor_id: 'act_alice', retracted_text: retracted,
  });

  it('makes the rows that the live view made, in order', () => {
    const { parts, blocks, steered } = replayTurn([
      { type: 'token', session_id: SID, content: 'Running it.' },
      { type: 'tool_use', session_id: SID, tool: 'Bash', input: { command: 'sleep 12' }, tool_use_id: 't1' },
      delivered('m2', 'say BANANA too'),
      { type: 'tool_result', session_id: SID, tool_use_id: 't1', result: 'done', is_error: false },
      { type: 'token', session_id: SID, content: 'Riv' },
      delivered('m3', 'and KIWI', 'Riv'),
      { type: 'token', session_id: SID, content: 'done. BANANA KIWI' },
    ]);
    expect(parts.map(p => [p.role, p.livePart, p.client_msg_id ?? null])).toEqual([
      ['assistant', true, null],
      ['user', true, 'm2'],
      ['user', true, 'm3'],
    ]);
    expect(parts[0].blocks).toEqual([
      { type: 'text', content: 'Running it.' },
      expect.objectContaining({ type: 'tool_call', toolUseId: 't1', result: 'done', status: 'complete' }),
    ]);
    expect(parts[1].blocks[0]).toEqual({ type: 'text', content: 'say BANANA too' });
    expect(blocks).toEqual([{ type: 'text', content: 'done. BANANA KIWI' }]);
    expect([...steered]).toEqual(['m2', 'm3']);
  });

  it('is the plain replay without steered messages', () => {
    const events: WSMessage[] = [
      { type: 'token', session_id: SID, content: 'Hello' },
      { type: 'tool_use', session_id: SID, tool: 'Read', input: {}, tool_use_id: 't1' },
    ];
    expect(replayTurn(events)).toEqual({ parts: [], blocks: replay(events), steered: new Set() });
  });

  it('keeps text that does not end with the retracted text', () => {
    const blocks: MessageBlock[] = [{ type: 'text', content: 'Hello' }];
    expect(withoutRetracted(blocks, 'xyz')).toBe(blocks);
    expect(withoutRetracted(blocks, 'llo')).toEqual([{ type: 'text', content: 'He' }]);
    expect(withoutRetracted(blocks, 'Hello')).toEqual([]);
  });
});

describe('replaying the live output of a command', () => {
  it('puts the output on the call, also on a call before a steered message', () => {
    const call: WSMessage = { type: 'tool_use', session_id: SID, tool: 'Bash', input: { command: 'make' }, tool_use_id: 't1' };
    const out = (content: string): WSMessage => ({ type: 'tool_output', session_id: SID, tool_use_id: 't1', content });
    expect(replay([call, out('a'), out('b')])).toEqual([
      expect.objectContaining({ toolUseId: 't1', result: 'ab', status: 'running' }),
    ]);
    const { parts, blocks } = replayTurn([
      call, out('a'),
      { type: 'steer_delivered', session_id: SID, client_msg_id: 'm2', content: 'and then deploy', blocks: null, actor_id: null, retracted_text: '' },
      out('b'),
    ]);
    expect(parts[0].blocks).toEqual([expect.objectContaining({ toolUseId: 't1', result: 'ab' })]);
    expect(blocks).toEqual([]);
  });
});

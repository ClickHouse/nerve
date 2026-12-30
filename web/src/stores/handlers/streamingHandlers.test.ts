// @vitest-environment jsdom
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { WSMessage } from '../../api/websocket';

// The store reads localStorage at module init. See chatStore.test.ts.
function installStorage(): void {
  const data = new Map<string, string>();
  const storage = {
    getItem: (k: string) => (data.has(k) ? data.get(k)! : null),
    setItem: (k: string, v: string) => void data.set(k, String(v)),
    removeItem: (k: string) => void data.delete(k),
    clear: () => data.clear(),
    key: (i: number) => [...data.keys()][i] ?? null,
    get length() { return data.size; },
  };
  for (const target of [globalThis, globalThis.window]) {
    if (target) Object.defineProperty(target, 'localStorage', { value: storage, configurable: true, writable: true });
  }
}
installStorage();

vi.mock('../../api/client', () => ({
  api: {
    getMessages: vi.fn().mockResolvedValue({ messages: [] }),
    // handleDone refreshes the session list.
    listSessions: vi.fn().mockResolvedValue({ sessions: [], archived_count: 0, system_count: 0, has_more: false, next_offset: 0 }),
    // switchSession loads the agent roster.
    getSessionAgents: vi.fn(async (sessionId: string) => ({ session_id: sessionId, agents: [], queue: [] })),
  },
  // chatStore reads these authStore dependencies when it stamps optimistic rows.
  getToken: vi.fn(),
  setUnauthorizedHandler: vi.fn(),
}));
vi.mock('../../api/websocket', () => ({
  ws: { switchSession: vi.fn(), send: vi.fn(), connect: vi.fn() },
}));

// Animation frames run only when a test calls runFrame().
const frames = new Map<number, FrameRequestCallback>();
let nextFrame = 1;
vi.stubGlobal('requestAnimationFrame', (cb: FrameRequestCallback) => {
  frames.set(nextFrame, cb);
  return nextFrame++;
});
vi.stubGlobal('cancelAnimationFrame', (id: number) => { frames.delete(id); });
function runFrame(): void {
  const callbacks = [...frames.values()];
  frames.clear();
  callbacks.forEach(cb => cb(0));
}

const { useChatStore } = await import('../chatStore');
const { useAgentStore } = await import('../agentStore');

const send = (msg: WSMessage) => useChatStore.getState().handleWSMessage(msg);
const token = (content: string): WSMessage => ({ type: 'token', session_id: 's1', content });
const thinking = (content: string): WSMessage => ({ type: 'thinking', session_id: 's1', content });

beforeEach(() => {
  runFrame();
  useChatStore.setState({
    activeSession: 's1',
    isStreaming: true,
    streamingBlocks: [],
    panels: [],
    agentStatus: { state: 'idle' },
  });
});

describe('stream delta batching', () => {
  it('applies the tokens of one frame as one update', () => {
    send(token('Hello'));
    send(token(', '));
    send(token('world'));
    expect(useChatStore.getState().streamingBlocks).toEqual([]);

    runFrame();

    expect(useChatStore.getState().streamingBlocks).toEqual([{ type: 'text', content: 'Hello, world' }]);
    expect(useChatStore.getState().agentStatus).toEqual({ state: 'writing' });
  });

  it('keeps the order of thinking, text, and other events', () => {
    send(thinking('Plan'));
    send(token('Reading'));
    send({ type: 'tool_use', session_id: 's1', tool: 'Read', input: {}, tool_use_id: 't1' });
    send(token('Done'));
    runFrame();

    const blocks = useChatStore.getState().streamingBlocks;
    expect(blocks.map(b => b.type)).toEqual(['thinking', 'text', 'tool_call', 'text']);
    expect(blocks[1]).toEqual({ type: 'text', content: 'Reading' });
    expect(blocks[3]).toEqual({ type: 'text', content: 'Done' });
  });

  it('drops queued deltas when the active session changes before the frame', () => {
    send(token('stale'));
    useChatStore.setState({ activeSession: 's2', streamingBlocks: [] });

    runFrame();

    expect(useChatStore.getState().streamingBlocks).toEqual([]);
  });

  it('does not revive old deltas after switching away and back to an idle session', async () => {
    send(token('stale'));
    const toOther = useChatStore.getState().switchSession('s2');
    const back = useChatStore.getState().switchSession('s1');
    await Promise.all([toOther, back]);

    runFrame();
    send({ type: 'session_status', session_id: 's1', is_running: false });

    expect(useChatStore.getState().streamingBlocks).toEqual([]);
    expect(useChatStore.getState().isStreaming).toBe(false);
    expect(useChatStore.getState().agentStatus).toEqual({ state: 'idle' });
  });

  it('keeps the same agentStatus object while the agent state does not change', () => {
    send(token('a'));
    runFrame();
    const status = useChatStore.getState().agentStatus;

    send(token('b'));
    runFrame();

    expect(useChatStore.getState().agentStatus).toBe(status);
  });
});

describe('agent spawns and subagent events', () => {
  const agentInput = { description: 'Build the API', subagent_type: 'general-purpose', prompt: 'Build it', run_in_background: true };

  it('shows an Agent call as a spawn block and opens no panel', () => {
    send({ type: 'tool_use', session_id: 's1', tool: 'Agent', input: agentInput, tool_use_id: 'toolu_a' });

    expect(useChatStore.getState().streamingBlocks).toEqual([
      { type: 'tool_call', toolUseId: 'toolu_a', tool: 'Agent', input: agentInput, status: 'running' },
    ]);
    expect(useChatStore.getState().panels).toEqual([]);
    expect(useChatStore.getState().panelVisible).toBe(false);

    // The async-launch result completes the card; still no panel.
    send({ type: 'tool_result', session_id: 's1', tool_use_id: 'toolu_a', result: 'Async agent launched', is_error: false });
    expect(useChatStore.getState().streamingBlocks[0]).toMatchObject({ status: 'complete', result: 'Async agent launched' });
    expect(useChatStore.getState().panels).toEqual([]);
  });

  it('drops parent-tagged deltas, tool calls and results', () => {
    send(token('main text'));
    send({ type: 'token', session_id: 's1', content: 'child text', parent_tool_use_id: 'toolu_a' });
    send({ type: 'thinking', session_id: 's1', content: 'child thought', parent_tool_use_id: 'toolu_a' });
    send({ type: 'tool_use', session_id: 's1', tool: 'Bash', input: { command: 'ls' }, tool_use_id: 'toolu_child', parent_tool_use_id: 'toolu_a' });
    send({ type: 'tool_use', session_id: 's1', tool: 'Agent', input: agentInput, tool_use_id: 'toolu_nested', parent_tool_use_id: 'toolu_a' });
    send({ type: 'tool_use', session_id: 's1', tool: 'Workflow', input: { name: 'wf' }, tool_use_id: 'toolu_wf', parent_tool_use_id: 'toolu_a' });
    send({ type: 'tool_result', session_id: 's1', tool_use_id: 'toolu_child', result: 'out', is_error: false, parent_tool_use_id: 'toolu_a' });
    runFrame();

    expect(useChatStore.getState().streamingBlocks).toEqual([{ type: 'text', content: 'main text' }]);
    expect(useChatStore.getState().panels).toEqual([]);
  });

  it('keeps the triggers on the auto-turn marker', () => {
    useChatStore.setState({ isStreaming: false });
    const trigger = { agent_id: 'ag_000000000001', label: 'build-chart', kind: 'agent' as const, status: 'completed' as const };

    send({ type: 'auto_turn', session_id: 's1', triggers: [trigger], more: 2 });

    expect(useChatStore.getState().streamingBlocks).toEqual([{ type: 'auto', triggers: [trigger], more: 2 }]);
    expect(useChatStore.getState().isStreaming).toBe(true);
  });

  it('appends nothing for a turn that only carried its auto marker', () => {
    useChatStore.setState({ messages: [], isStreaming: false });
    send({ type: 'auto_turn', session_id: 's1' });

    send({ type: 'done', session_id: 's1' });

    expect(useChatStore.getState().messages).toEqual([]);
    expect(useChatStore.getState().streamingBlocks).toEqual([]);
    expect(useChatStore.getState().isStreaming).toBe(false);
  });

  it('keeps a background turn that said something', () => {
    useChatStore.setState({ messages: [], isStreaming: false });
    send({ type: 'auto_turn', session_id: 's1' });
    send(token('build-chart passed'));
    send({ type: 'done', session_id: 's1' });

    expect(useChatStore.getState().messages.map(m => m.blocks.map(b => b.type))).toEqual([['auto', 'text']]);
  });

  it('settles only plan tabs when the turn ends', () => {
    const tab = (id: string, type: 'plan' | 'workflow' | 'agents') => ({
      id, type, label: id, subagentType: id, description: '', content: null, prompt: '',
      streaming: true, status: 'running' as const, startedAt: 1, blocks: [],
    });
    useChatStore.setState({ panels: [tab('p', 'plan'), tab('w', 'workflow'), tab('agents-panel', 'agents')] });

    send({ type: 'stopped', session_id: 's1' });

    expect(useChatStore.getState().panels.map(p => [p.id, p.status])).toEqual([
      ['p', 'complete'], ['w', 'running'], ['agents-panel', 'running'],
    ]);
  });
});

describe('MCP Apps fields of tool events', () => {
  const app = { server: 'example-server', tool: 'get-time', resource_uri: 'ui://example/view.html' };
  const appResult = { content: [{ type: 'text', text: '10:00' }], structuredContent: { time: '10:00' } };
  const toolUse = { type: 'tool_use' as const, session_id: 's1', tool: 'mcp__example-server__get-time', input: { zone: 'UTC' }, tool_use_id: 't1' };

  it('keeps the view of a tool call on its block', () => {
    send({ ...toolUse, mcp_app: app });

    expect(useChatStore.getState().streamingBlocks).toEqual([{
      type: 'tool_call', toolUseId: 't1', tool: 'mcp__example-server__get-time', input: { zone: 'UTC' }, status: 'running',
      mcpApp: { server: 'example-server', tool: 'get-time', resourceUri: 'ui://example/view.html' },
    }]);
  });

  it('adds the result for the view, and keeps the text result', () => {
    send({ ...toolUse, mcp_app: app });
    send({ type: 'tool_result', session_id: 's1', tool_use_id: 't1', result: '10:00', is_error: false, mcp_app_result: appResult });

    expect(useChatStore.getState().streamingBlocks[0]).toMatchObject({
      status: 'complete', result: '10:00', isError: false, mcpAppResult: appResult,
    });
  });

  it('keeps both when the turn ends', () => {
    useChatStore.setState({ messages: [] });
    send({ ...toolUse, mcp_app: app });
    send({ type: 'tool_result', session_id: 's1', tool_use_id: 't1', result: '10:00', mcp_app_result: appResult });
    send({ type: 'done', session_id: 's1' });

    expect(useChatStore.getState().messages[0].blocks[0]).toMatchObject({
      mcpApp: { server: 'example-server', tool: 'get-time', resourceUri: 'ui://example/view.html' },
      mcpAppResult: appResult,
    });
  });

  it('adds no key to an ordinary call', () => {
    send(toolUse);
    // A result for a view on a call that has none is not kept.
    send({ type: 'tool_result', session_id: 's1', tool_use_id: 't1', result: '10:00', mcp_app_result: appResult });

    const [block] = useChatStore.getState().streamingBlocks;
    expect(block).toEqual({
      type: 'tool_call', toolUseId: 't1', tool: 'mcp__example-server__get-time', input: { zone: 'UTC' },
      status: 'complete', result: '10:00', isError: undefined,
    });
    expect('mcpApp' in block).toBe(false);
    expect('mcpAppResult' in block).toBe(false);
  });

  it('shows a call whose mcp_app is not valid as an ordinary call', () => {
    send({ ...toolUse, mcp_app: { ...app, resource_uri: 'https://example.com/view.html' } });

    expect('mcpApp' in useChatStore.getState().streamingBlocks[0]).toBe(false);
  });
});

describe('context usage', () => {
  const usage = {
    input_tokens: 10, output_tokens: 400, cache_read_input_tokens: 60000,
    cache_creation_input_tokens: 6000,
  };

  it('keeps the context use measured after a compact from done', () => {
    send({ type: 'done', session_id: 's1', usage: { ...usage, context_tokens: 17862 }, max_context_tokens: 200000, num_turns: 2 });
    expect(useChatStore.getState().contextUsage).toMatchObject({ context_tokens: 17862, num_turns: 2 });

    send({ type: 'done', session_id: 's1', usage, max_context_tokens: 200000, num_turns: 1 });
    expect(useChatStore.getState().contextUsage?.context_tokens).toBeUndefined();
  });

  it('keeps the input of the last call that Codex reports on done', () => {
    send({ type: 'done', session_id: 's1', usage, max_context_tokens: 272000, num_turns: 3, context_tokens: 180000 });
    expect(useChatStore.getState().contextUsage).toMatchObject({ context_tokens: 180000, num_turns: 3 });
  });

  it('moves the meter after each model call of the running turn', () => {
    useChatStore.setState({ contextUsage: null });
    send({ type: 'context_usage', session_id: 's1', context_tokens: 12000, max_context_tokens: 272000 });
    expect(useChatStore.getState().contextUsage).toMatchObject({
      context_tokens: 12000, max_context_tokens: 272000, input_tokens: 0, num_turns: 0,
    });

    send({ type: 'done', session_id: 's1', usage, max_context_tokens: 272000, num_turns: 3, context_tokens: 30000 });
    send({ type: 'context_usage', session_id: 's1', context_tokens: 41000, max_context_tokens: 272000 });
    // The last turn's numbers stay for the popover.
    expect(useChatStore.getState().contextUsage).toMatchObject({
      context_tokens: 41000, num_turns: 3, cache_read_input_tokens: 60000,
    });
  });

  it('keeps the live value of a running turn when the history comes after the replay', async () => {
    const { api } = await import('../../api/client');
    let answer!: (value: Awaited<ReturnType<typeof api.getMessages>>) => void;
    vi.mocked(api.getMessages).mockReturnValueOnce(new Promise(resolve => { answer = resolve; }));
    const opened = useChatStore.getState().switchSession('s3');
    // The socket's replay of the running turn sets the meter first.
    useChatStore.setState({ isStreaming: true });
    send({ type: 'context_usage', session_id: 's3', context_tokens: 41000, max_context_tokens: 272000 });
    answer({
      messages: [{ role: 'user', content: 'hi' }],
      last_usage: { ...usage, context_tokens: 17862, max_context_tokens: 272000, num_turns: 2 },
    });
    await opened;
    expect(useChatStore.getState().contextUsage).toMatchObject({ context_tokens: 41000, num_turns: 2 });
  });

  it('keeps it from the last usage when a session opens', async () => {
    const { api } = await import('../../api/client');
    vi.mocked(api.getMessages).mockResolvedValueOnce({
      messages: [{ role: 'user', content: 'hi' }],
      last_usage: { ...usage, context_tokens: 17862, max_context_tokens: 200000, num_turns: 2 },
    });
    await useChatStore.getState().switchSession('s2');
    expect(useChatStore.getState().contextUsage).toMatchObject({ context_tokens: 17862, max_context_tokens: 200000 });
  });
});

describe('live cost', () => {
  const live = {
    usage: { input_tokens: 2, output_tokens: 400, cache_read_input_tokens: 100_000, cache_creation_input_tokens: 5_000 },
    context_tokens: 105_002, max_context_tokens: 1_048_576, calls: 2,
    turn_cost_usd: 0.06, agents_cost_usd: 0.5, session_cost_usd: 10.56,
  };

  it('keeps the latest usage_update of the turn', () => {
    send({ type: 'usage_update', session_id: 's1', ...live });
    expect(useChatStore.getState().liveUsage).toEqual(live);
    send({ type: 'usage_update', session_id: 's1', ...live, calls: 3, session_cost_usd: 11 });
    expect(useChatStore.getState().liveUsage).toMatchObject({ calls: 3, session_cost_usd: 11 });
  });

  it('a reconnect to a running turn with no estimate yet drops the one on screen', () => {
    useChatStore.setState({ liveUsage: live });
    send({ type: 'session_status', session_id: 's1', is_running: true, live_usage: null });
    expect(useChatStore.getState().liveUsage).toBeNull();
  });

  it('keeps the estimate when the server leaves the field out', () => {
    useChatStore.setState({ liveUsage: live });
    send({ type: 'session_status', session_id: 's1', is_running: true });
    expect(useChatStore.getState().liveUsage).toEqual(live);
  });

  it('ignores another session\'s estimate', () => {
    useChatStore.setState({ liveUsage: null });
    send({ type: 'usage_update', session_id: 'other', ...live });
    expect(useChatStore.getState().liveUsage).toBeNull();
  });

  it('done swaps the estimate for the billed total and the exact context', () => {
    useChatStore.setState({
      liveUsage: live, agentsCostBase: null,
      sessions: [{ id: 's1', title: 't', total_cost_usd: 10 } as never, { id: 's2', title: 'u', total_cost_usd: 1 } as never],
    });
    send({
      type: 'done', session_id: 's1',
      usage: { input_tokens: 4, output_tokens: 1300, cache_read_input_tokens: 220_000, cache_creation_input_tokens: 10_000 },
      max_context_tokens: 1_048_576, num_turns: 2, context_tokens: 125_002,
      session_cost_usd: 11.5, agents_cost_base: 2.75,
    });
    const s = useChatStore.getState();
    expect(s.liveUsage).toBeNull();
    expect(s.agentsCostBase).toBe(2.75);
    expect(s.contextUsage?.context_tokens).toBe(125_002);
    expect(s.sessions.map(r => r.total_cost_usd)).toEqual([11.5, 1]);
  });

  it('a stopped turn leaves no estimate', () => {
    useChatStore.setState({ liveUsage: live });
    send({ type: 'stopped', session_id: 's1' } as WSMessage);
    expect(useChatStore.getState().liveUsage).toBeNull();
  });
});

describe('a steered message', () => {
  const delivered = (extra: Partial<Extract<WSMessage, { type: 'steer_delivered' }>> = {}): WSMessage => ({
    type: 'steer_delivered', session_id: 's1', client_msg_id: 'm2', content: 'also check the logs',
    blocks: null, actor_id: 'act_alice', retracted_text: '', ...extra,
  });

  beforeEach(() => {
    useChatStore.setState({ messages: [{ role: 'user', blocks: [{ type: 'text', content: 'first' }] }] });
    useAgentStore.setState({ steering: [], pendingSends: {} });
  });

  it('closes the reply so far, shows the message, and streams the rest below it', () => {
    send(token('Working on it. '));
    send(delivered());
    send(token('The logs are clean.'));
    runFrame();
    const s = useChatStore.getState();
    expect(s.messages.map(m => [m.role, m.blocks])).toEqual([
      ['user', [{ type: 'text', content: 'first' }]],
      ['assistant', [{ type: 'text', content: 'Working on it. ' }]],
      ['user', [{ type: 'text', content: 'also check the logs' }]],
    ]);
    expect(s.messages[2]).toMatchObject({ client_msg_id: 'm2', actor_id: 'act_alice', livePart: true });
    expect(s.streamingBlocks).toEqual([{ type: 'text', content: 'The logs are clean.' }]);
    expect(s.isStreaming).toBe(true);
  });

  it('takes back the text that the runtime retracted', () => {
    send(token('Riv'));
    send(delivered({ retracted_text: 'Riv' }));
    expect(useChatStore.getState().messages.map(m => m.role)).toEqual(['user', 'user']);
  });

  it('moves the echo of another tab, and ends this tab’s send', () => {
    useChatStore.setState({ messages: [
      { role: 'user', blocks: [{ type: 'text', content: 'first' }] },
      { role: 'user', blocks: [{ type: 'text', content: 'echo' }], client_msg_id: 'm2' },
    ] });
    useAgentStore.setState({
      steering: [{ client_msg_id: 'm2', preview: 'echo', source: 'web', actor_id: null, created_at: '' }],
      pendingSends: { m2: { clientMsgId: 'm2', content: 'echo', blocks: [], at: 0 } },
    });
    send(token('Reply. '));
    send(delivered());
    const s = useChatStore.getState();
    // One bubble, after the reply so far, made from the delivery.
    expect(s.messages.map(m => m.blocks[0])).toEqual([
      { type: 'text', content: 'first' },
      { type: 'text', content: 'Reply. ' },
      { type: 'text', content: 'also check the logs' },
    ]);
    expect(useAgentStore.getState().steering).toEqual([]);
    expect(useAgentStore.getState().pendingSends).toEqual({});
  });

  it('shows an answer to a question of the agent once, where the agent read it', () => {
    const answer = '[Answer to: Pick one]\n\nyes';
    send(token('Reply. '));
    send({
      type: 'answer_injected', session_id: 's1', notification_id: 'ask-1', title: 'Pick one',
      answer: 'yes', answered_by: 'web', content: answer, actor_id: 'act_alice', client_msg_id: 'a1',
    });
    send(delivered({ client_msg_id: 'a1', content: answer }));
    const s = useChatStore.getState();
    expect(s.messages.map(m => m.blocks[0])).toEqual([
      { type: 'text', content: 'first' },
      { type: 'text', content: 'Reply. ' },
      { type: 'text', content: answer },
    ]);
    expect(s.messages[2]).toMatchObject({ role: 'user', client_msg_id: 'a1', actor_id: 'act_alice', livePart: true });
    // Read by the agent: it has its place.
    expect(s.messages[2].awaitsPlace).toBeUndefined();
  });

  it('lets a message that the server did not place show when the turn ends', () => {
    send(token('Reply.'));
    send({ type: 'user_message', session_id: 's1', content: 'echo', client_msg_id: 'm9' });
    expect(useChatStore.getState().messages.at(-1)).toMatchObject({ client_msg_id: 'm9', awaitsPlace: true });
    send({ type: 'done', session_id: 's1' });
    const s = useChatStore.getState();
    expect(s.messages.some(m => m.awaitsPlace)).toBe(false);
    expect(s.messages.map(m => m.blocks[0])).toEqual([
      { type: 'text', content: 'first' },
      { type: 'text', content: 'echo' },
      { type: 'text', content: 'Reply.' },
    ]);
  });

  it('shows the files of this tab’s send, from the delivery', () => {
    useAgentStore.setState({
      pendingSends: { m2: { clientMsgId: 'm2', content: '', blocks: [], at: 0 } },
    });
    send(delivered({ content: '', blocks: [{ type: 'file', url: '/api/files/uploads/f1', filename: 'report.pdf', size: 10 }] }));
    const bubble = useChatStore.getState().messages.at(-1)!;
    expect(bubble.blocks).toEqual([
      { type: 'text', content: '' },
      { type: 'file', url: '/api/files/uploads/f1', filename: 'report.pdf', size: 10 },
    ]);
  });

  it('puts the result of a call that started before the message on that call', () => {
    send({ type: 'tool_use', session_id: 's1', tool: 'Bash', input: { command: 'sleep 12' }, tool_use_id: 't1' });
    send(delivered());
    send({ type: 'tool_output', session_id: 's1', tool_use_id: 't1', content: 'do' });
    send({ type: 'tool_result', session_id: 's1', tool_use_id: 't1', result: 'done', is_error: false });
    const [, part] = useChatStore.getState().messages;
    expect(part.blocks).toEqual([expect.objectContaining({ type: 'tool_call', toolUseId: 't1', result: 'done', status: 'complete' })]);
    expect(useChatStore.getState().streamingBlocks).toEqual([]);
  });

  it('makes the parts ordinary rows when the turn ends', () => {
    send({ type: 'tool_use', session_id: 's1', tool: 'Bash', input: { command: 'sleep 12' }, tool_use_id: 't1' });
    send(delivered());
    send(token('Done.'));
    send({ type: 'done', session_id: 's1' });
    const s = useChatStore.getState();
    expect(s.messages.some(m => m.livePart)).toBe(false);
    expect(s.messages[1].blocks[0]).toMatchObject({ type: 'tool_call', status: 'complete' });
    expect(s.messages.map(m => m.role)).toEqual(['user', 'assistant', 'user', 'assistant']);
  });
});

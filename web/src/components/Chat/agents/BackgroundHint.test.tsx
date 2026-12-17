import { act, fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ToolCallBlockData } from '../../../types/chat';

vi.mock('../../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../../api/client')>()),
  api: new Proxy({} as Record<string, unknown>, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));
vi.mock('../../../api/websocket', () => ({
  ws: {
    sendMessage: vi.fn(() => 'sent'), switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(),
    subscribeAgent: vi.fn(() => 'sent'), unsubscribeAgent: vi.fn(() => 'sent'), onOpen: vi.fn(() => () => {}),
  },
}));

const { api } = await import('../../../api/client');
const { ApiError } = await import('../../../api/hosted');
const { useAgentStore } = await import('../../../stores/agentStore');
const { FX_CAPABILITIES, FX_SESSION_ID, makeAgentStoreSeed, makeAgentView, makeSnapshot } = await import('../../../test/agentFixtures');
const { BackgroundHint } = await import('./BackgroundHint');
const { BashToolBlock } = await import('../tools/BashToolBlock');

const backgroundTasks = api.backgroundTasks as unknown as ReturnType<typeof vi.fn>;

function bash(overrides: Partial<ToolCallBlockData> = {}): ToolCallBlockData {
  return {
    type: 'tool_call', toolUseId: 'toolu_fg', tool: 'Bash', input: { command: 'uv run pytest -q' },
    status: 'running', ...overrides,
  };
}

beforeEach(() => {
  backgroundTasks.mockReset();
  backgroundTasks.mockResolvedValue({ backgrounded: true });
  useAgentStore.setState(makeAgentStoreSeed([], {
    capabilities: { ...FX_CAPABILITIES, background_task: true },
    foreground: ['toolu_fg'],
  }));
});

describe('BackgroundHint', () => {
  it('shows the words of Claude Code under a call that can move', () => {
    render(<BackgroundHint toolUseId="toolu_fg" running what="command" />);
    expect(screen.getByText('ctrl+b').parentElement).toHaveTextContent('(ctrl+b to run in background)');
  });

  it('shows nothing for a call that is not listed, that ended, or on a runtime that cannot', () => {
    const { container, rerender } = render(<BackgroundHint toolUseId="toolu_other" running what="command" />);
    expect(container).toBeEmptyDOMElement();
    rerender(<BackgroundHint toolUseId="toolu_fg" running={false} what="command" />);
    expect(container).toBeEmptyDOMElement();
    act(() => useAgentStore.setState({ capabilities: { ...FX_CAPABILITIES, background_task: false } }));
    rerender(<BackgroundHint toolUseId="toolu_fg" running what="command" />);
    expect(container).toBeEmptyDOMElement();
  });

  it('moves the call on a click and hides at once', async () => {
    render(<BackgroundHint toolUseId="toolu_fg" running what="command" />);
    await userEvent.click(screen.getByRole('button', { name: 'run in background' }));
    expect(backgroundTasks).toHaveBeenCalledWith(FX_SESSION_ID, 'toolu_fg');
    expect(screen.queryByRole('button', { name: 'run in background' })).toBeNull();
  });

  it('moves the call on Ctrl+B, not on Cmd+B', () => {
    render(<BackgroundHint toolUseId="toolu_fg" running what="command" />);
    fireEvent.keyDown(window, { key: 'b', code: 'KeyB', metaKey: true });
    expect(backgroundTasks).not.toHaveBeenCalled();
    fireEvent.keyDown(window, { key: 'b', code: 'KeyB', ctrlKey: true });
    expect(backgroundTasks).toHaveBeenCalledTimes(1);
    expect(backgroundTasks).toHaveBeenCalledWith(FX_SESSION_ID, 'toolu_fg');
  });

  it('comes back with a note when the server could not move it', async () => {
    backgroundTasks.mockRejectedValue(
      new ApiError(501, JSON.stringify({ detail: { code: 'unsupported', message: 'refused' } })),
    );
    vi.spyOn(console, 'error').mockImplementation(() => {});
    render(<BackgroundHint toolUseId="toolu_fg" running what="command" />);
    await userEvent.click(screen.getByRole('button', { name: 'run in background' }));
    expect(await screen.findByRole('button', { name: 'run in background' })).toBeInTheDocument();
    expect(useAgentStore.getState().stopError).toMatch(/^Couldn't move it to the background/);
  });
});

describe('a call that did not move', () => {
  it('gets its line back with a note when the server found no such call', async () => {
    backgroundTasks.mockResolvedValue({ backgrounded: false });
    render(<BackgroundHint toolUseId="toolu_fg" running what="command" />);
    await userEvent.click(screen.getByRole('button', { name: 'run in background' }));
    expect(await screen.findByRole('button', { name: 'run in background' })).toBeInTheDocument();
    expect(useAgentStore.getState().stopError)
      .toBe("Couldn't move it to the background: it no longer runs in the foreground.");
  });

  it('gets every line back when one Ctrl+B moved none of them', async () => {
    backgroundTasks.mockResolvedValue({ backgrounded: false });
    act(() => useAgentStore.setState({ foreground: ['toolu_fg', 'toolu_two'] }));
    render(<>
      <BackgroundHint toolUseId="toolu_fg" running what="command" />
      <BackgroundHint toolUseId="toolu_two" running what="agent" />
    </>);
    fireEvent.keyDown(window, { key: 'b', code: 'KeyB', ctrlKey: true });
    expect(backgroundTasks).toHaveBeenCalledTimes(2);
    await act(async () => {});
    expect(screen.getAllByRole('button', { name: 'run in background' })).toHaveLength(2);
    expect([...useAgentStore.getState().foreground].sort()).toEqual(['toolu_fg', 'toolu_two']);
  });

  it('keeps a list that the server sent in the meantime', async () => {
    backgroundTasks.mockImplementation(async () => {
      useAgentStore.getState().applyForeground({
        type: 'agent_foreground', session_id: FX_SESSION_ID, tool_use_ids: ['toolu_next'],
        generated_at: '2026-02-27T02:11:00.000Z',
      });
      return { backgrounded: false };
    });
    await useAgentStore.getState().backgroundTask('toolu_fg');
    expect(useAgentStore.getState().foreground).toEqual(['toolu_next']);
  });
});

describe('agent_foreground', () => {
  it('replaces the list of the shown session only', () => {
    const { applyForeground } = useAgentStore.getState();
    applyForeground({ type: 'agent_foreground', session_id: 's-other', tool_use_ids: ['toolu_x'] });
    expect(useAgentStore.getState().foreground).toEqual(['toolu_fg']);
    applyForeground({ type: 'agent_foreground', session_id: FX_SESSION_ID, tool_use_ids: [] });
    expect(useAgentStore.getState().foreground).toEqual([]);
  });

  it('keeps the newer of the event and the snapshot', () => {
    const { applyForeground, hydrate } = useAgentStore.getState();
    applyForeground({
      type: 'agent_foreground', session_id: FX_SESSION_ID, tool_use_ids: ['toolu_new'],
      generated_at: '2026-02-27T02:10:05.000Z',
    });
    // A snapshot made before the event, answered after it.
    hydrate(makeSnapshot([], { foreground: [], generated_at: '2026-02-27T02:10:04.000Z' }));
    expect(useAgentStore.getState().foreground).toEqual(['toolu_new']);
    // An event older than what the store has.
    applyForeground({
      type: 'agent_foreground', session_id: FX_SESSION_ID, tool_use_ids: [],
      generated_at: '2026-02-27T02:10:03.000Z',
    });
    expect(useAgentStore.getState().foreground).toEqual(['toolu_new']);
    hydrate(makeSnapshot([], { foreground: ['toolu_later'], generated_at: '2026-02-27T02:10:06.000Z' }));
    expect(useAgentStore.getState().foreground).toEqual(['toolu_later']);
  });
});

describe('BashToolBlock', () => {
  it('has the line while it runs', () => {
    render(<BashToolBlock block={bash()} />);
    expect(screen.getByRole('button', { name: 'run in background' })).toBeInTheDocument();
  });

  it('says that a moved command runs in the background, then how it ended', () => {
    const shell = makeAgentView({
      id: 'ag_shell', kind: 'shell', status: 'running', background: true, spawn_tool_use_id: 'toolu_fg',
    });
    useAgentStore.setState(makeAgentStoreSeed([shell]));
    const block = bash({ status: 'complete', result: 'Command was manually backgrounded by user with ID: b1.' });
    const { rerender } = render(<BashToolBlock block={block} />);
    expect(screen.getByText('In background')).toBeInTheDocument();
    act(() => useAgentStore.setState(makeAgentStoreSeed([{
      ...shell, status: 'completed', rev: shell.rev + 1,
      summary: 'Background command "Run the tests" completed (exit code 0)',
    }])));
    rerender(<BashToolBlock block={block} />);
    expect(screen.getByText('Background · exit 0')).toBeInTheDocument();
  });
});

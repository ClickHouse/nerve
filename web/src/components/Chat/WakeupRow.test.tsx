import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { SessionWakeup } from '../../api/client';

const mocks = vi.hoisted(() => ({ calls: {} as Record<string, unknown> }));

vi.mock('../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../api/client')>()),
  api: new Proxy(mocks.calls, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));
vi.mock('../../api/websocket', () => ({
  ws: {
    sendMessage: vi.fn(() => 'sent'), switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(),
    subscribeAgent: vi.fn(() => 'sent'), unsubscribeAgent: vi.fn(() => 'sent'), onOpen: vi.fn(() => () => {}),
  },
}));

const { ApiError } = await import('../../api/hosted');
const { useChatStore } = await import('../../stores/chatStore');
const { handleSessionRunning, handleWakeupChanged } = await import('../../stores/handlers/sessionHandlers');
const { WakeupRow } = await import('./WakeupRow');

const SESSION = 'a1b2c3d4';
const inTenMinutes = () => new Date(Date.now() + 10 * 60_000).toISOString();
const clock = (iso: string) => new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

function wakeup(over: Partial<SessionWakeup> = {}): SessionWakeup {
  return {
    id: 7, kind: 'wakeup', fire_at: inTenMinutes(),
    reason: 'The build takes 10 minutes', prompt: 'Check the build and report.', ...over,
  };
}

let onServer: SessionWakeup | null;
const getWakeup = vi.fn(async () => ({ wakeup: onServer }));
const cancelWakeup = vi.fn(async () => ({ cancelled: true }));
const row = () => screen.queryByRole('region', { name: 'Scheduled turn' });

const turnEnded = (over: object = {}) => act(async () => {
  handleSessionRunning(
    { type: 'session_running', session_id: SESSION, is_running: false, ...over },
    useChatStore.getState, useChatStore.setState as never,
  );
});

beforeEach(() => {
  onServer = null;
  getWakeup.mockClear();
  cancelWakeup.mockReset();
  cancelWakeup.mockResolvedValue({ cancelled: true });
  Object.assign(mocks.calls, { getWakeup, cancelWakeup });
  useChatStore.setState({
    activeSession: SESSION, sessions: [], virtualSession: null, messages: [], sessionWakeup: null,
    loadSessions: vi.fn(async () => {}),
  });
});

describe('WakeupRow', () => {
  it('shows nothing without a scheduled turn', () => {
    render(<WakeupRow />);
    expect(row()).toBeNull();
  });

  it('shows the time and the reason, and the prompt after a click', async () => {
    const w = wakeup();
    useChatStore.setState({ sessionWakeup: w });
    render(<WakeupRow />);

    expect(row()).toHaveTextContent(`Wake-up at ${clock(w.fire_at)}`);
    expect(row()).toHaveTextContent('The build takes 10 minutes');
    expect(screen.queryByText('Check the build and report.')).toBeNull();

    const line = screen.getByRole('button', { name: /^Wake-up at/ });
    expect(line).toHaveAttribute('aria-expanded', 'false');
    await userEvent.click(line);
    expect(line).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByText('Check the build and report.')).toBeInTheDocument();
  });

  it('names the day of a turn that does not run today', () => {
    const at = new Date();
    at.setDate(at.getDate() + 2);
    useChatStore.setState({ sessionWakeup: wakeup({ fire_at: at.toISOString() }) });
    render(<WakeupRow />);
    expect(row()).toHaveTextContent(`Wake-up on ${at.toLocaleDateString(undefined, { month: 'short', day: 'numeric' })}`);
  });

  it('shows a deferred message without a prompt to open', () => {
    const w = wakeup({ kind: 'run_later', reason: '', prompt: '' });
    useChatStore.setState({ sessionWakeup: w });
    render(<WakeupRow />);
    expect(row()).toHaveTextContent(`Message runs at ${clock(w.fire_at)}`);
    expect(screen.getAllByRole('button').map(b => b.textContent)).toEqual(['Cancel']);
  });

  it('cancels the turn that it shows, and goes', async () => {
    useChatStore.setState({ sessionWakeup: wakeup() });
    render(<WakeupRow />);
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(cancelWakeup).toHaveBeenCalledWith(SESSION, 7);
    expect(row()).toBeNull();
  });

  it('shows the newer turn when the cancelled one is not pending any more', async () => {
    const newer = wakeup({ id: 8, reason: 'Second look' });
    onServer = newer;
    cancelWakeup.mockRejectedValue(new ApiError(409, '{"detail": {"code": "wakeup_not_pending"}}'));
    useChatStore.setState({ sessionWakeup: wakeup() });
    render(<WakeupRow />);
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(row()).toHaveTextContent('Second look');
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('stays, and says so, when the cancel fails', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    cancelWakeup.mockRejectedValue(new Error('offline'));
    useChatStore.setState({ sessionWakeup: wakeup() });
    render(<WakeupRow />);
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(screen.getByRole('alert')).toHaveTextContent('Could not cancel');
    expect(row()).toHaveTextContent('Wake-up at');
  });
});

describe('the scheduled turn of the open session', () => {
  it('comes when a turn ends with one, and goes when it starts', async () => {
    render(<WakeupRow />);
    onServer = wakeup();
    await turnEnded({ pending_wakeup_at: onServer.fire_at });
    expect(row()).toHaveTextContent('Wake-up at');

    await turnEnded({ is_running: true, pending_wakeup_at: null });
    expect(row()).toBeNull();
  });

  it('goes when it is cancelled in another tab, and the reply that streams goes on', async () => {
    const w = wakeup();
    useChatStore.setState({
      sessionWakeup: w, isStreaming: true, streamingBlocks: [{ type: 'text', content: 'On it' }],
      sessions: [{ id: SESSION, title: 'Build', source: 'web', updated_at: w.fire_at, is_running: true, pending_wakeup_at: w.fire_at }],
    });
    render(<WakeupRow />);
    act(() => handleWakeupChanged({
      type: 'wakeup_changed', session_id: SESSION, pending_wakeup_at: null,
      pending_wakeup_created_by_actor_id: null, pending_wakeup_caused_by_actor_id: null,
    }, useChatStore.getState, useChatStore.setState as never));
    expect(row()).toBeNull();
    const state = useChatStore.getState();
    expect(state.sessions[0]).toMatchObject({ is_running: true, pending_wakeup_at: null });
    expect(state.isStreaming).toBe(true);
    expect(state.streamingBlocks).toEqual([{ type: 'text', content: 'On it' }]);
    useChatStore.setState({ isStreaming: false, streamingBlocks: [] });
  });

  it('ignores the events of other sessions', async () => {
    useChatStore.setState({ sessionWakeup: wakeup() });
    await turnEnded({ session_id: 'other', pending_wakeup_at: null });
    expect(useChatStore.getState().sessionWakeup).not.toBeNull();
    expect(getWakeup).not.toHaveBeenCalled();
  });

  it('drops an answer that is older than the start of the turn', async () => {
    let answer: (v: { wakeup: SessionWakeup }) => void = () => {};
    getWakeup.mockImplementationOnce(() => new Promise(resolve => { answer = resolve; }));
    const read = useChatStore.getState().loadWakeup(SESSION);
    await turnEnded({ is_running: true, pending_wakeup_at: null });
    answer({ wakeup: wakeup() });
    await read;
    expect(useChatStore.getState().sessionWakeup).toBeNull();
  });

  it('is read when the chat opens, and is not the one of the chat before', async () => {
    useChatStore.setState({ sessionWakeup: wakeup() });
    onServer = wakeup({ id: 9, reason: 'Of the other chat' });
    const opened = useChatStore.getState().switchSession('b2c3d4e5');
    expect(useChatStore.getState().sessionWakeup).toBeNull();
    await act(async () => { await opened; });
    expect(getWakeup).toHaveBeenCalledWith('b2c3d4e5');
    expect(useChatStore.getState().sessionWakeup?.id).toBe(9);
  });
});

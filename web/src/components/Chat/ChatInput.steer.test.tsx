import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The composer while a turn runs on a runtime that can steer (Codex): Enter
 * and Send put the message into the turn, and Cmd/Ctrl+Enter or the caret of
 * Send queue it for after the turn. Idle, Cmd/Ctrl+Enter sends as before.
 */

vi.mock('../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../api/client')>()),
  api: new Proxy({} as Record<string, unknown>, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));
vi.mock('../../api/websocket', () => ({
  ws: {
    sendMessage: vi.fn(() => 'sent'), switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(),
    subscribeAgent: vi.fn(() => 'sent'), unsubscribeAgent: vi.fn(() => 'sent'), onOpen: vi.fn(() => () => {}),
    takePendingMessages: vi.fn(() => []),
  },
}));

const { useAgentStore } = await import('../../stores/agentStore');
const { useChatStore } = await import('../../stores/chatStore');
const { FX_CAPABILITIES, FX_SESSION_ID, makeAgentStoreSeed } = await import('../../test/agentFixtures');
const { ChatInput } = await import('./ChatInput');

const onSend = vi.fn();
const onStop = vi.fn(async () => {});

/** Makes `(pointer: coarse)` match or not; every other query does not match. */
function setTouch(touch: boolean) {
  vi.spyOn(window, 'matchMedia').mockImplementation((query: string) => ({
    matches: touch && query === '(pointer: coarse)',
    media: query,
    onchange: null,
    addListener: () => {},
    removeListener: () => {},
    addEventListener: () => {},
    removeEventListener: () => {},
    dispatchEvent: () => false,
  }));
}

async function renderComposer(isStreaming: boolean) {
  render(<ChatInput onSend={onSend} onStop={onStop} isStreaming={isStreaming} />);
  await act(async () => {});
}

const textbox = () => screen.getByRole('textbox') as HTMLTextAreaElement;
const sent = () => onSend.mock.calls.map(([text, , , opts]) => [text, opts]);

beforeEach(() => {
  onSend.mockClear();
  onStop.mockClear();
  setTouch(false);
  useChatStore.setState({
    activeSession: FX_SESSION_ID, drafts: {}, messages: [{ role: 'user', blocks: [{ type: 'text', content: 'go' }] }],
    sessions: [{ id: FX_SESSION_ID, title: 'Wave', source: 'web', updated_at: '2026-02-27T02:00:00Z', backend: 'codex', model: 'model-a' }],
    virtualSession: null, quoteDrafts: {},
    availableModels: [{ id: 'model-a', provider: 'openai', backend: 'codex' }],
    modelDefaults: { codex: 'model-a' },
    loadModels: vi.fn(async () => {}),
  });
  useAgentStore.setState(makeAgentStoreSeed([], { capabilities: { ...FX_CAPABILITIES, steer: true } }));
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe('a turn that takes steering', () => {
  it('sends into the turn on Enter and on Send', async () => {
    const user = userEvent.setup();
    await renderComposer(true);
    expect(screen.queryByRole('button', { name: 'Queue message' })).toBeNull();
    expect(textbox()).toHaveAttribute('placeholder', expect.stringContaining('Add to this turn'));

    await user.type(textbox(), 'also check the logs{Enter}');
    await user.type(textbox(), 'and the metrics');
    await user.click(screen.getByRole('button', { name: 'Send into this turn' }));
    expect(sent()).toEqual([
      ['also check the logs', { queue: false }],
      ['and the metrics', { queue: false }],
    ]);
  });

  it('queues on Ctrl+Enter and from the caret of Send', async () => {
    const user = userEvent.setup();
    await renderComposer(true);

    await user.type(textbox(), 'after this{Control>}{Enter}{/Control}');
    await user.type(textbox(), 'and later');
    await user.click(screen.getByRole('button', { name: 'Send options' }));
    await user.click(screen.getByRole('button', { name: /Queue for after this turn/ }));
    expect(sent()).toEqual([
      ['after this', { queue: true }],
      ['and later', { queue: true }],
    ]);
  });

  it('queues on Ctrl+Enter with a hardware keyboard on a touch device', async () => {
    setTouch(true);
    const user = userEvent.setup();
    await renderComposer(true);

    await user.type(textbox(), 'one{Enter}two');
    expect(onSend).not.toHaveBeenCalled();
    await user.type(textbox(), '{Control>}{Enter}{/Control}');
    expect(sent()).toEqual([['one\ntwo', { queue: true }]]);
  });

  it('queues the message of "Stop turn and send"', async () => {
    const user = userEvent.setup();
    await renderComposer(true);
    await user.type(textbox(), 'now this instead');
    await user.click(screen.getByRole('button', { name: 'Stop options' }));
    await user.click(screen.getByRole('button', { name: /Stop turn and send/ }));
    await act(async () => {});
    expect(onStop).toHaveBeenCalledTimes(1);
    expect(sent()).toEqual([['now this instead', { queue: true }]]);
  });
});

describe('the instruction field of a quote', () => {
  it('sends into the turn on Enter, and queues on Ctrl+Enter', async () => {
    useChatStore.setState({ quoteDrafts: { [FX_SESSION_ID]: [{ id: 'q1', text: 'a quoted line', action: 'add', instruction: '' }] } });
    const user = userEvent.setup();
    await renderComposer(true);
    const field = screen.getByPlaceholderText('Instructions...');
    await user.type(field, 'use this{Enter}');
    act(() => useChatStore.setState({ quoteDrafts: { [FX_SESSION_ID]: [{ id: 'q2', text: 'another line', action: 'add', instruction: '' }] } }));
    await user.type(await screen.findByPlaceholderText('Instructions...'), 'and this{Control>}{Enter}{/Control}');
    expect(onSend.mock.calls.map(([, , , opts]) => opts)).toEqual([{ queue: false }, { queue: true }]);
  });
});

describe('the queue item of Send', () => {
  it('waits for an upload as Send does', async () => {
    const { SendSplitButton } = await import('./agents/SendSplitButton');
    const onQueue = vi.fn();
    const user = userEvent.setup();
    const view = render(<SendSplitButton onSend={vi.fn()} onQueue={onQueue} disabled={false} />);
    await user.click(screen.getByRole('button', { name: 'Send options' }));
    view.rerender(<SendSplitButton onSend={vi.fn()} onQueue={onQueue} disabled />);
    expect(screen.getByRole('button', { name: /Queue for after this turn/ })).toBeDisabled();
  });
});

describe('without steering', () => {
  it('sends on Ctrl+Enter when no turn runs', async () => {
    const user = userEvent.setup();
    await renderComposer(false);
    await user.type(textbox(), 'hello{Control>}{Enter}{/Control}');
    expect(sent()).toEqual([['hello', { queue: false }]]);
  });

  it('queues every message of a turn that cannot take it', async () => {
    useAgentStore.setState({ capabilities: { ...FX_CAPABILITIES, steer: false } });
    const user = userEvent.setup();
    await renderComposer(true);
    expect(screen.queryByRole('button', { name: 'Send into this turn' })).toBeNull();
    await user.type(textbox(), 'after this{Enter}');
    await user.type(textbox(), 'and this');
    await user.click(screen.getByRole('button', { name: 'Queue message' }));
    expect(sent()).toEqual([
      ['after this', { queue: true }],
      ['and this', { queue: true }],
    ]);
  });
});

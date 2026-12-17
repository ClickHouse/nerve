import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The quote cards of the composer (text selected in a chat and what to do
 * with it) are part of that chat's draft: the composer shows and sends the
 * cards of the chat on screen, and another chat's cards wait in that chat.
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
    takePendingMessages: vi.fn(() => []),
  },
}));

const { useChatStore } = await import('../../stores/chatStore');
const { ChatInput } = await import('./ChatInput');

const onSend = vi.fn();

const card = (id: string, text: string, instruction = '') => ({ id, text, action: 'note' as const, instruction });

async function renderComposer() {
  render(<ChatInput onSend={onSend} onStop={vi.fn(async () => {})} isStreaming={false} />);
  await act(async () => {});
}

/** Open another chat, and let the composer's focus timers run. */
async function openChat(id: string) {
  act(() => useChatStore.setState({ activeSession: id }));
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
}

const messageBox = () => screen.getByPlaceholderText(/Send a message|Add context/) as HTMLTextAreaElement;

beforeEach(() => {
  onSend.mockClear();
  localStorage.clear();
  useChatStore.setState({
    activeSession: 'first', drafts: {}, messages: [], sessions: [], virtualSession: null,
    quoteDrafts: { first: [card('q1', 'a line of the first chat', 'check this')] },
    loadModels: vi.fn(async () => {}),
  });
});

describe('the quote cards of the composer', () => {
  it('show in the chat they were made in, and come back with it', async () => {
    await renderComposer();
    expect(screen.getByText(/a line of the first chat/)).toBeInTheDocument();

    await openChat('second');
    expect(screen.queryByText(/a line of the first chat/)).not.toBeInTheDocument();

    await openChat('first');
    expect(screen.getByText(/a line of the first chat/)).toBeInTheDocument();
    expect(screen.getByDisplayValue('check this')).toBeInTheDocument();
  });

  it('go out with the message of their chat only', async () => {
    useChatStore.setState({
      quoteDrafts: {
        first: [card('q1', 'a line of the first chat', 'check this')],
        second: [card('q2', 'a line of the second chat', 'and this')],
      },
    });
    const user = userEvent.setup();
    await renderComposer();
    await openChat('second');

    await user.type(messageBox(), 'go on{Enter}');

    expect(onSend.mock.calls.map(([text]) => text)).toEqual([
      '> a line of the second chat\nNote: and this\n\ngo on',
    ]);
    expect(useChatStore.getState().quoteDrafts).toEqual({
      first: [card('q1', 'a line of the first chat', 'check this')],
    });
  });

  it('take the focus when one is added, not when a chat opens with its cards', async () => {
    await renderComposer();
    await openChat('second');
    await openChat('first');
    expect(messageBox()).toHaveFocus();

    act(() => useChatStore.getState().addQuote('one more line', 'note'));
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });

    const fields = screen.getAllByPlaceholderText('Your note...');
    expect(fields).toHaveLength(2);
    expect(fields[1]).toHaveFocus();
  });
});

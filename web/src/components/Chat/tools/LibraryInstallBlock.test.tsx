import { act, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Notification } from '../../../stores/notificationStore';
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
    answerInteraction: vi.fn(),
  },
}));

const { api } = await import('../../../api/client');
const { ws } = await import('../../../api/websocket');
const { useChatStore } = await import('../../../stores/chatStore');
const { useNotificationStore } = await import('../../../stores/notificationStore');
const { LibraryInstallBlock } = await import('./LibraryInstallBlock');
const { ToolCallBlock } = await import('../ToolCallBlock');

interface Item {
  id: string;
  name: string;
  description: string;
  version: number;
  tags: string[];
}

const PR_REVIEW: Item = {
  id: '@org/pr-review', name: 'PR review', version: 3, tags: ['github', 'review'],
  // Library data: shown as it is, not as Markdown.
  description: 'Reviews pull requests and **leaves** comments.',
};
const RELEASE_NOTES: Item = {
  id: '@org/release-notes', name: 'Release notes', version: 1, tags: [],
  description: 'Writes release notes from merged changes.',
};
const DECK: Item = {
  id: '@nerve/deck', name: 'Deck', version: 2, tags: ['slides'],
  description: 'Builds a slide deck from an outline.',
};
const ALL = [PR_REVIEW, RELEASE_NOTES, DECK];
const REASON = 'These fit the **pull request** review work.';
const FAILED_MESSAGE = 'The organization does not offer this skill to this agent now.';

/** The call as the agent made it. */
function offer(ids: string[], overrides: Partial<ToolCallBlockData> = {}): ToolCallBlockData {
  return {
    type: 'tool_call', toolUseId: 'tu-library', tool: 'mcp__nerve__library_offer_install',
    input: { items: ids, reason: REASON }, status: 'running', ...overrides,
  };
}

/** The agent's turn waits on an offer of these items (the library's data). */
function pause(items: Item[]) {
  useChatStore.setState({
    pendingInteraction: {
      interactionId: 'i-library', interactionType: 'library_install', toolName: 'library_offer_install',
      toolInput: { reason: REASON, items },
    },
  });
}

/** A live card, waiting for these items. */
function show(items: Item[], ids: string[] = items.map(i => i.id)) {
  pause(items);
  return render(<LibraryInstallBlock block={offer(ids)} />);
}

/** The tool result as the server writes it: lines for the agent, then one line of JSON. */
function resultOf(json: object): string {
  const text = ['The person answered the offer.', '', JSON.stringify(json)].join('\n');
  return JSON.stringify([{ type: 'text', text }]);
}

function errorOf(text: string): string {
  return JSON.stringify([{ type: 'text', text }]);
}

const card = () => within(screen.getByRole('form', { name: 'Skills from the library' }));
const tick = (name: string) => screen.getByRole('checkbox', { name });
const installButton = () => screen.getByRole('button', { name: /^Install/ });
const answered = (install: string[]) =>
  expect(ws.answerInteraction).toHaveBeenCalledWith('session-1', 'i-library', { install });

/** The row of the skill with this name, in a card that takes no answer. */
function rowOf(name: string): HTMLElement {
  const list = within(screen.getByRole('group', { name: 'Skills from the library' })).getByRole('list', { name: 'Skills' });
  const row = within(list).getAllByRole('listitem').find(li => within(li).queryByText(name, { exact: true }));
  if (!row) throw new Error(`no row for ${name}`);
  return row;
}

beforeEach(() => {
  vi.mocked(ws.answerInteraction).mockClear();
  useChatStore.setState({ activeSession: 'session-1', pendingInteraction: null });
});

describe('library_offer_install: the live card', () => {
  it('shows the library data of each waiting item, every box ticked', () => {
    show(ALL);
    const form = card();
    expect(form.getAllByRole('checkbox')).toHaveLength(3);
    for (const item of ALL) expect(tick(item.name)).toBeChecked();

    // The description is plain text and describes the box.
    expect(tick('PR review')).toHaveAccessibleDescription('Reviews pull requests and **leaves** comments.');
    expect(form.queryByText('leaves', { selector: 'strong' })).not.toBeInTheDocument();
    expect(form.getByText('@org/pr-review')).toBeInTheDocument();
    expect(form.getByText('v3')).toBeInTheDocument();
    expect(form.getByText('github')).toBeInTheDocument();
    expect(form.getByText('review')).toBeInTheDocument();
    expect(form.getByText('slides')).toBeInTheDocument();

    const view = form.getByRole('link', { name: /^View PR review/ });
    expect(view).toHaveAttribute('href', '/library?item=%40org%2Fpr-review');
    expect(view).toHaveAttribute('target', '_blank');
    expect(view).toHaveAttribute('rel', 'noopener noreferrer');
    expect(form.getByRole('link', { name: /^View Deck/ })).toHaveAttribute('href', '/library?item=%40nerve%2Fdeck');

    expect(installButton()).toHaveTextContent('Install 3 skills');
    expect(installButton()).toBeEnabled();
    expect(screen.getByRole('button', { name: 'Not now' })).toBeEnabled();
  });

  it('shows the agent\'s reason above the card, as the agent\'s Markdown', () => {
    show(ALL);
    const reason = screen.getByTestId('library-offer-reason');
    expect(within(reason).getByText('pull request').tagName).toBe('STRONG');
    expect(reason.compareDocumentPosition(screen.getByRole('form')) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it('installs the ticked items only, in the order of the card', async () => {
    show(ALL);
    await userEvent.click(tick('Release notes'));
    expect(tick('Release notes')).not.toBeChecked();
    expect(installButton()).toHaveTextContent('Install 2 skills');
    await userEvent.click(installButton());

    answered(['@org/pr-review', '@nerve/deck']);
    expect(ws.answerInteraction).toHaveBeenCalledTimes(1);
    // Locked until the result is in.
    expect(screen.getByRole('status')).toHaveTextContent('Installing…');
    expect(screen.queryByRole('button', { name: /^Install/ })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Not now' })).not.toBeInTheDocument();
    for (const item of ALL) expect(tick(item.name)).toBeDisabled();
    expect(tick('PR review')).toBeChecked();
    expect(tick('Release notes')).not.toBeChecked();
  });

  it('ticks a box from its name too', async () => {
    show([PR_REVIEW, DECK]);
    await userEvent.click(screen.getByText('Deck'));
    expect(tick('Deck')).not.toBeChecked();
    expect(installButton()).toHaveTextContent(/^Install$/);
  });

  it('keeps Install disabled while nothing is ticked', async () => {
    show([PR_REVIEW]);
    expect(installButton()).toHaveTextContent(/^Install$/);
    await userEvent.click(tick('PR review'));
    expect(installButton()).toBeDisabled();
    await userEvent.click(installButton());
    expect(ws.answerInteraction).not.toHaveBeenCalled();

    await userEvent.click(tick('PR review'));
    expect(installButton()).toBeEnabled();
  });

  it('sends no items for Not now', async () => {
    show(ALL);
    await userEvent.click(screen.getByRole('button', { name: 'Not now' }));
    answered([]);
    expect(screen.getByRole('status')).toHaveTextContent('Not installed');
    for (const item of ALL) {
      expect(tick(item.name)).toBeDisabled();
      expect(tick(item.name)).not.toBeChecked();
    }
  });

  it('shows only the items that the server offers', () => {
    // The server left out @org/release-notes (installed already).
    show([PR_REVIEW, DECK], [PR_REVIEW.id, RELEASE_NOTES.id, DECK.id]);
    expect(card().getAllByRole('checkbox')).toHaveLength(2);
    expect(screen.queryByRole('checkbox', { name: 'Release notes' })).not.toBeInTheDocument();
  });

  it('does not answer a waiting offer of other items', async () => {
    // A newer offer waits; this card is left over from a stopped turn.
    pause([DECK]);
    render(<LibraryInstallBlock block={offer([PR_REVIEW.id])} fallback={<p>plain tool call</p>} />);
    expect(screen.queryByRole('form')).not.toBeInTheDocument();
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.getByText('plain tool call')).toBeInTheDocument();
  });

  it('does not take a waiting offer when one of its items is not in the call', () => {
    pause([PR_REVIEW, DECK]);
    render(<LibraryInstallBlock block={offer([PR_REVIEW.id])} />);
    expect(screen.queryByRole('form')).not.toBeInTheDocument();
  });

  it('keeps Escape from stopping the waiting turn, wherever the focus is in the card', async () => {
    const onDocumentKey = vi.fn();
    document.addEventListener('keydown', onDocumentKey);
    try {
      show(ALL);
      await userEvent.click(tick('Deck'));
      await userEvent.keyboard('{Escape}');
      screen.getByRole('link', { name: /^View PR review/ }).focus();
      await userEvent.keyboard('{Escape}');
      installButton().focus();
      await userEvent.keyboard('{Escape}');

      expect(onDocumentKey.mock.calls.some(([e]) => (e as KeyboardEvent).key === 'Escape')).toBe(false);
      expect(ws.answerInteraction).not.toHaveBeenCalled();
      expect(screen.getByRole('form')).toBeInTheDocument();
    } finally {
      document.removeEventListener('keydown', onDocumentKey);
    }
  });

  it('keeps Escape in the card after Install, while the installs run', async () => {
    const onDocumentKey = vi.fn();
    document.addEventListener('keydown', onDocumentKey);
    try {
      show(ALL);
      await userEvent.click(installButton());
      answered(ALL.map(i => i.id));
      // The buttons are gone: the status line holds the focus.
      expect(screen.getByRole('status')).toHaveFocus();
      await userEvent.keyboard('{Escape}');
      expect(onDocumentKey.mock.calls.some(([e]) => (e as KeyboardEvent).key === 'Escape')).toBe(false);
    } finally {
      document.removeEventListener('keydown', onDocumentKey);
    }
  });

  it('shows a skill that Nerve installed and could not turn on as installed and off', () => {
    const offMessage = 'The skill is installed, but Nerve could not turn it on.';
    render(<LibraryInstallBlock block={offer([PR_REVIEW.id, DECK.id], {
      status: 'complete',
      result: resultOf({
        outcome: 'installed', items: [PR_REVIEW, DECK], installed: [PR_REVIEW.id],
        not_on: [{ id: DECK.id, message: offMessage }], failed: [], not_chosen: [], left_out: [],
      }),
    })} />);
    expect(within(rowOf('PR review')).getByText('Installed')).toBeInTheDocument();
    const deck = within(rowOf('Deck'));
    expect(deck.getByText('Installed, off')).toBeInTheDocument();
    expect(deck.getByText(offMessage)).toBeInTheDocument();
    expect(deck.queryByText('Failed')).not.toBeInTheDocument();
  });

  it('locks when the wait ends elsewhere, and shows the outcome once the result is in', () => {
    const block = offer([PR_REVIEW.id, DECK.id]);
    pause([PR_REVIEW, DECK]);
    const { rerender } = render(<LibraryInstallBlock block={block} />);
    // Answered in another tab: the wait ends here, the result not in yet.
    act(() => useChatStore.setState({ pendingInteraction: null }));
    expect(screen.queryByRole('form')).not.toBeInTheDocument();
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^Install/ })).not.toBeInTheDocument();
    expect(rowOf('Deck')).toBeInTheDocument();

    const result = resultOf({
      outcome: 'installed', items: [PR_REVIEW, DECK], installed: [DECK.id], failed: [],
      not_chosen: [PR_REVIEW.id], left_out: [],
    });
    rerender(<LibraryInstallBlock block={{ ...block, status: 'complete', result }} />);
    expect(within(rowOf('Deck')).getByText('Installed')).toBeInTheDocument();
    expect(within(rowOf('PR review')).getByText('Not installed')).toBeInTheDocument();
    expect(ws.answerInteraction).not.toHaveBeenCalled();
  });
});

describe('library_offer_install: the outcome', () => {
  const INSTALLED = {
    outcome: 'installed',
    items: ALL,
    installed: [PR_REVIEW.id],
    failed: [{ id: RELEASE_NOTES.id, message: FAILED_MESSAGE }],
    not_chosen: [DECK.id],
    left_out: [{ id: '@org/handover-notes', why: 'installed' }, { id: '@org/old-skill', why: 'not_offered' }],
  };

  it('shows each item with its state, from the result alone after a reload', () => {
    render(<LibraryInstallBlock block={offer([...ALL.map(i => i.id), '@org/handover-notes', '@org/old-skill'], {
      status: 'complete', result: resultOf(INSTALLED),
    })} />);
    expect(screen.queryByRole('form')).not.toBeInTheDocument();
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.queryByRole('button')).not.toBeInTheDocument();

    const review = within(rowOf('PR review'));
    expect(review.getByText('Installed')).toBeInTheDocument();
    expect(review.getByText('v3')).toBeInTheDocument();
    expect(review.getByText('@org/pr-review')).toBeInTheDocument();
    expect(review.getByRole('link', { name: /^View PR review/ })).toHaveAttribute('href', '/library?item=%40org%2Fpr-review');
    const notes = within(rowOf('Release notes'));
    expect(notes.getByText('Failed')).toBeInTheDocument();
    expect(notes.getByText(FAILED_MESSAGE)).toBeInTheDocument();
    expect(within(rowOf('Deck')).getByText('Not installed')).toBeInTheDocument();

    const leftOut = within(screen.getByRole('list', { name: 'Left out' }));
    const [handover, old] = leftOut.getAllByRole('listitem');
    expect(handover).toHaveTextContent('@org/handover-notes');
    expect(handover).toHaveTextContent('Already installed');
    expect(old).toHaveTextContent('@org/old-skill');
    expect(old).toHaveTextContent('Not offered');
    // The reason stays above the card.
    expect(screen.getByTestId('library-offer-reason')).toHaveTextContent('These fit the pull request review work.');
  });

  it('shows the outcome when the result comes in after Install here', async () => {
    const block = offer(ALL.map(i => i.id));
    pause(ALL);
    const { rerender } = render(<LibraryInstallBlock block={block} />);
    await userEvent.click(installButton());
    answered(ALL.map(i => i.id));

    rerender(<LibraryInstallBlock block={{ ...block, status: 'complete', result: resultOf({ ...INSTALLED, not_chosen: [], installed: [PR_REVIEW.id, DECK.id] }) }} />);
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
    expect(within(rowOf('Deck')).getByText('Installed')).toBeInTheDocument();
    expect(within(rowOf('Release notes')).getByText(FAILED_MESSAGE)).toBeInTheDocument();
  });

  it('shows every item as not installed when the person declined', () => {
    const result = resultOf({
      outcome: 'declined', items: [PR_REVIEW, DECK], installed: [], failed: [],
      not_chosen: [PR_REVIEW.id, DECK.id], left_out: [],
    });
    render(<LibraryInstallBlock block={offer([PR_REVIEW.id, DECK.id], { status: 'complete', result })} />);
    expect(within(rowOf('PR review')).getByText('Not installed')).toBeInTheDocument();
    expect(within(rowOf('Deck')).getByText('Not installed')).toBeInTheDocument();
    expect(screen.queryByText('Installed')).not.toBeInTheDocument();
    expect(screen.queryByRole('list', { name: 'Left out' })).not.toBeInTheDocument();
  });

  it('says in one line that there was nothing to offer, with the items left out', () => {
    const result = resultOf({
      outcome: 'nothing_to_offer', items: [], installed: [], failed: [], not_chosen: [],
      left_out: [{ id: PR_REVIEW.id, why: 'installed' }, { id: '@org/old-skill', why: 'not_offered' }],
    });
    render(<LibraryInstallBlock block={offer([PR_REVIEW.id, '@org/old-skill'], { status: 'complete', result })} />);
    expect(screen.getByText(
      'Nothing to offer from the library: @org/pr-review (already installed), @org/old-skill (not offered).',
    )).toBeInTheDocument();
    expect(screen.queryByRole('group')).not.toBeInTheDocument();
    expect(screen.queryByTestId('library-offer-reason')).not.toBeInTheDocument();
  });

  it('shows the items it saw, closed with no answer, for an error result', () => {
    const block = offer([PR_REVIEW.id, DECK.id]);
    pause([PR_REVIEW, DECK]);
    const { rerender } = render(<LibraryInstallBlock block={block} />);
    act(() => useChatStore.setState({ pendingInteraction: null }));
    const result = errorOf('No answer within 1 hour: offer the skills again when the person writes.');
    rerender(<LibraryInstallBlock block={{ ...block, status: 'complete', isError: true, result }} />);

    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.queryByRole('button')).not.toBeInTheDocument();
    expect(rowOf('PR review')).toBeInTheDocument();
    expect(rowOf('Deck')).toBeInTheDocument();
    expect(screen.queryByText('Installed')).not.toBeInTheDocument();
    expect(screen.getByText('No answer')).toHaveAttribute(
      'title', 'No answer within 1 hour: offer the skills again when the person writes.',
    );
  });

  it('shows the fallback for an error result when it saw no items', () => {
    const result = errorOf('library_offer_install: this instance is locked.');
    render(<LibraryInstallBlock
      block={offer([PR_REVIEW.id], { status: 'complete', isError: true, result })}
      fallback={<p>plain tool call</p>}
    />);
    expect(screen.getByText('plain tool call')).toBeInTheDocument();
    expect(screen.queryByRole('group')).not.toBeInTheDocument();
  });

  it('reads no outcome from a JSON line of an error result', () => {
    const result = errorOf(['Stopped.', '', JSON.stringify(INSTALLED)].join('\n'));
    render(<LibraryInstallBlock
      block={offer([PR_REVIEW.id], { status: 'complete', isError: true, result })}
      fallback={<p>plain tool call</p>}
    />);
    expect(screen.getByText('plain tool call')).toBeInTheDocument();
  });
});

describe('library_offer_install: an offer that waits as notifications', () => {
  const NID = { [PR_REVIEW.id]: 'approval-1', [DECK.id]: 'approval-2' };

  function notification(id: string, overrides: Partial<Notification> = {}): Notification {
    return {
      id, session_id: 's1', session_title: 'Cron: skill-extractor', type: 'approval', title: 'Install the skill?',
      body: '', priority: 'normal', status: 'pending', options: ['approve', 'decline'], answer: null,
      answered_by: null, answered_at: null, created_at: '2026-01-01T00:00:00Z', expires_at: null,
      target_kind: 'library-install', ...overrides,
    };
  }

  function sent(items: Item[], left_out: object[] = []) {
    return offer([...items.map(i => i.id), '@org/handover-notes'], {
      status: 'complete',
      result: resultOf({
        outcome: 'sent', items, installed: [], failed: [], not_chosen: [], left_out,
        sent: items.map(i => ({ id: i.id, notification_id: NID[i.id] })),
      }),
    });
  }

  beforeEach(() => {
    useNotificationStore.setState({ notifications: [], toastQueue: [], byId: {}, pendingCount: 0 });
    vi.mocked(api.listNotifications).mockResolvedValue({ notifications: [], pending_count: 0, pending_answer_count: 0 });
    vi.mocked(api.getNotification).mockImplementation(async id => notification(id));
    vi.mocked(api.answerNotification).mockReset().mockResolvedValue({ ok: true } as never);
  });

  it('takes an answer for each skill, and shows the state of each', async () => {
    render(<LibraryInstallBlock block={sent([PR_REVIEW, DECK], [{ id: '@org/handover-notes', why: 'waiting' }])} />);
    const review = within(rowOf('PR review'));
    expect(await review.findByText(PR_REVIEW.description)).toBeInTheDocument();
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.getByRole('list', { name: 'Left out' })).toHaveTextContent('Offered before, waits for an answer');

    vi.mocked(api.getNotification).mockImplementation(async id => (
      notification(id, id === 'approval-1' ? { status: 'answered', answer: 'approve' } : {})
    ));
    await userEvent.click(review.getByRole('button', { name: 'Install' }));
    expect(api.answerNotification).toHaveBeenCalledExactlyOnceWith('approval-1', 'approve');
    expect(await review.findByText('Installed')).toBeInTheDocument();
    expect(review.queryByRole('button')).not.toBeInTheDocument();
    expect(within(rowOf('Deck')).getByRole('button', { name: "Don't install" })).toBeEnabled();
  });

  it('shows an answer from another place, with the reason of a failed install', async () => {
    render(<LibraryInstallBlock block={sent([PR_REVIEW])} />);
    const review = within(rowOf('PR review'));
    await review.findByRole('button', { name: 'Install' });
    act(() => useNotificationStore.getState().handleWSNotificationAnswered({
      notification_id: 'approval-1', answer: 'approve', answered_by: 'slack', dispatch_ok: false,
      dispatch_error: FAILED_MESSAGE,
    }));
    expect(review.getByText('Failed')).toBeInTheDocument();
    expect(review.getByText(FAILED_MESSAGE)).toBeInTheDocument();
    expect(review.queryByRole('button')).not.toBeInTheDocument();
  });

  it.each([
    ['declined', { status: 'answered', answer: 'decline' }],
    ['dismissed', { status: 'dismissed' }],
  ])('shows a %s skill as not installed', async (_name, state) => {
    vi.mocked(api.getNotification).mockImplementation(async id => notification(id, state));
    render(<LibraryInstallBlock block={sent([DECK])} />);
    expect(await within(rowOf('Deck')).findByText('Not installed')).toBeInTheDocument();
    expect(screen.queryByRole('button')).not.toBeInTheDocument();
  });

  it('names the page that takes the answer when the offer could not be loaded', async () => {
    vi.mocked(api.getNotification).mockRejectedValue(new Error('offline'));
    render(<LibraryInstallBlock block={sent([DECK])} />);
    expect(screen.getByText(DECK.description)).toBeInTheDocument();
    expect(await screen.findByText(/answer it on the Notifications page/)).toBeInTheDocument();
    expect(screen.queryByRole('button')).not.toBeInTheDocument();
  });

  it('says that the answer was not sent', async () => {
    vi.mocked(api.answerNotification).mockRejectedValue(new Error('offline'));
    render(<LibraryInstallBlock block={sent([DECK])} />);
    await userEvent.click(await screen.findByRole('button', { name: 'Install' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Could not send the answer. Try again.');
    expect(screen.getByRole('button', { name: 'Install' })).toBeEnabled();
  });
});

describe('library_offer_install in the chat', () => {
  it('shows the card for mcp__nerve__library_offer_install, and a plain tool call when it shows nothing', () => {
    pause([PR_REVIEW]);
    const { unmount } = render(<ToolCallBlock block={offer([PR_REVIEW.id])} />);
    expect(screen.getByRole('form', { name: 'Skills from the library' })).toBeInTheDocument();
    unmount();
    act(() => useChatStore.setState({ pendingInteraction: null }));

    const result = errorOf('library_offer_install: the call is invalid: give 1 to 5 item ids.');
    render(<ToolCallBlock block={offer([], { status: 'complete', isError: true, result })} />);
    expect(screen.getByText('mcp__nerve__library_offer_install')).toBeInTheDocument();
    expect(screen.queryByRole('form')).not.toBeInTheDocument();
  });
});

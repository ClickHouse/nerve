import { act, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The composer writes its text to the chat's draft a moment after the last
 * keystroke, so for that moment the draft is older than the composer. What
 * the store does with a draft in that moment must count the text that waits.
 *
 * A new chat exists only in the browser until its first message or its first
 * upload. Then the server creates it, and the chat takes the server's id.
 * The chat is the same chat: the composer keeps what is in it, the draft of
 * the server's id gets that text, and nothing is written under the id that
 * is gone.
 *
 * A new chat that the person leaves is discarded when nothing was typed in
 * it. Text typed a moment ago counts as typed.
 *
 * A composer that goes out of sight, because the person opens another page,
 * saves the text that waits.
 *
 * A sign-out wipes the drafts, so that nothing is left for the next person at
 * the browser. Text that waited through the wipe is not saved after it.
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

const { api } = await import('../../api/client');
const { useChatStore } = await import('../../stores/chatStore');
const { useAuthStore } = await import('../../stores/authStore');
const { ChatInput } = await import('./ChatInput');

const TEMPORARY = '11111111-2222-4333-8444-555555555555';
const REAL = 'abcd1234';
const OTHER = 'ffff0000';
const NOW = '2026-11-05T12:00:00Z';
/** Longer than the composer waits before it writes its text to the draft. */
const AFTER_THE_DRAFT_DELAY = 1000;

/** The server's answer to the creation of the chat, given when the test says so. */
let serverCreates: (session: { id: string; source: string }) => void;

async function renderComposer() {
  const view = render(
    <ChatInput
      onSend={(message, fileIds, imageBlocks, opts) => {
        void useChatStore.getState().sendMessage(message, fileIds, imageBlocks, opts);
      }}
      onStop={vi.fn(async () => {})}
      isStreaming={false}
    />,
  );
  await act(async () => {});
  return view;
}

const box = () => screen.getByRole('textbox') as HTMLTextAreaElement;

/** Text arrives in the composer as typing does: one change, no pause after it. */
const type = (text: string) => fireEvent.change(box(), { target: { value: text } });

/** Paste a picture into the composer, as from the clipboard. */
function pastePicture() {
  const file = new File(['picture'], 'chart.png', { type: 'image/png' });
  fireEvent.paste(box(), { clipboardData: { items: [{ kind: 'file', getAsFile: () => file }] } });
}

/** The server answers the creation of the chat, and everything that waits for it runs. */
async function serverAnswers() {
  await act(async () => {
    serverCreates({ id: REAL, source: 'web' });
    await Promise.resolve();
  });
}

/** The chats that have a draft text in the browser's storage, by storage key. */
const storedDraftKeys = () => Array.from({ length: localStorage.length }, (_, i) => localStorage.key(i) ?? '')
  .filter(key => key.startsWith('nerve_draft_') && key !== 'nerve_draft_orphans');

beforeEach(() => {
  vi.useFakeTimers();
  localStorage.clear();
  URL.createObjectURL = vi.fn(() => 'blob:picture');
  URL.revokeObjectURL = vi.fn();
  vi.mocked(api.createSession).mockReset();
  vi.mocked(api.createSession).mockImplementation(() => new Promise((resolve) => { serverCreates = resolve; }));
  vi.mocked(api.uploadFiles).mockReset();
  vi.mocked(api.uploadFiles).mockResolvedValue({
    files: [{ id: 'file-1', filename: 'chart.png', media_type: 'image/png', file_type: 'image', size: 7 }],
  });
  useChatStore.setState({
    virtualSession: { id: TEMPORARY, title: '', source: 'web', status: 'created', updated_at: NOW, is_running: false },
    activeSession: TEMPORARY, adoptedSession: null, messages: [], sessions: [],
    archivedSessions: null, systemSessions: null, drafts: {}, quoteDrafts: {},
    isStreaming: false, newChatReviewLoop: null,
    loadModels: vi.fn(async () => {}),
  });
});

afterEach(() => {
  vi.useRealTimers();
});

describe('the composer of a new chat that gets its id from the server', () => {
  it('keeps text typed right before a picture is pasted', async () => {
    await renderComposer();
    type('Compare this with the chart');
    // Typing alone writes nothing: the write waits for a pause.
    expect(useChatStore.getState().drafts[TEMPORARY]).toBeUndefined();
    pastePicture();
    await serverAnswers();

    expect(useChatStore.getState().activeSession).toBe(REAL);
    expect(box()).toHaveValue('Compare this with the chart');
    expect(useChatStore.getState().drafts[REAL]).toBe('Compare this with the chart');
    expect(api.uploadFiles).toHaveBeenCalledWith(expect.anything(), REAL);
  });

  it('keeps the text typed after the last pause, not only the text before it', async () => {
    await renderComposer();
    type('First thought.');
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });
    expect(useChatStore.getState().drafts[TEMPORARY]).toBe('First thought.');

    type('First thought. Second thought');
    pastePicture();
    await serverAnswers();

    expect(box()).toHaveValue('First thought. Second thought');
    expect(useChatStore.getState().drafts[REAL]).toBe('First thought. Second thought');
  });

  it('keeps what is typed while the server creates the chat', async () => {
    await renderComposer();
    type('One');
    pastePicture();
    type('One two');
    await serverAnswers();

    expect(box()).toHaveValue('One two');
    expect(useChatStore.getState().drafts[REAL]).toBe('One two');
  });

  it('writes nothing under the temporary id afterwards', async () => {
    await renderComposer();
    type('Compare this with the chart');
    pastePicture();
    await serverAnswers();
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });

    expect(useChatStore.getState().drafts[TEMPORARY]).toBeUndefined();
    expect(storedDraftKeys()).toEqual([`nerve_draft_${REAL}`]);
    expect(localStorage.getItem(`nerve_draft_${REAL}`)).toBe('Compare this with the chart');
  });

  it('stays empty after the first message, which does not come back as a draft', async () => {
    await renderComposer();
    type('The first message');
    fireEvent.keyDown(box(), { key: 'Enter' });
    await serverAnswers();
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });

    expect(useChatStore.getState().activeSession).toBe(REAL);
    expect(box()).toHaveValue('');
    expect(useChatStore.getState().drafts[REAL] ?? '').toBe('');
    expect(storedDraftKeys()).toEqual([]);
  });

  it('keeps the next message typed while the first one creates the chat', async () => {
    await renderComposer();
    type('The first message');
    fireEvent.keyDown(box(), { key: 'Enter' });
    expect(box()).toHaveValue('');

    type('The next one');
    await serverAnswers();

    expect(box()).toHaveValue('The next one');
    expect(useChatStore.getState().drafts[REAL]).toBe('The next one');
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });
    expect(storedDraftKeys()).toEqual([`nerve_draft_${REAL}`]);
  });

  it('saves the text for the chat when the person has opened another chat meanwhile', async () => {
    useChatStore.setState({ sessions: [{ id: OTHER, title: 'Another chat', source: 'web', updated_at: NOW }] });
    useChatStore.getState().setDraft(OTHER, 'text of the other chat');
    await renderComposer();
    type('Compare this with the chart');
    pastePicture();
    // Another chat comes on screen before the server has answered.
    act(() => { useChatStore.setState({ activeSession: OTHER }); });
    expect(box()).toHaveValue('text of the other chat');
    await serverAnswers();
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });

    expect(useChatStore.getState().activeSession).toBe(OTHER);
    expect(box()).toHaveValue('text of the other chat');
    expect(useChatStore.getState().drafts[OTHER]).toBe('text of the other chat');
    expect(useChatStore.getState().drafts[REAL]).toBe('Compare this with the chart');
    expect(useChatStore.getState().drafts[TEMPORARY]).toBeUndefined();
    expect(storedDraftKeys().sort()).toEqual([`nerve_draft_${REAL}`, `nerve_draft_${OTHER}`].sort());
  });

  it('saves the text for the chat when the person types in another chat meanwhile', async () => {
    useChatStore.setState({ sessions: [{ id: OTHER, title: 'Another chat', source: 'web', updated_at: NOW }] });
    await renderComposer();
    type('Compare this with the chart');
    pastePicture();
    // Another chat comes on screen, with no call of the store's chat switch (so
    // only the composer can save the text), and the person types there before
    // the server has answered.
    act(() => { useChatStore.setState({ activeSession: OTHER }); });
    type('A word in the other chat');
    await serverAnswers();
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });

    expect(box()).toHaveValue('A word in the other chat');
    expect(useChatStore.getState().drafts[OTHER]).toBe('A word in the other chat');
    expect(useChatStore.getState().drafts[REAL]).toBe('Compare this with the chart');
    expect(storedDraftKeys().sort()).toEqual([`nerve_draft_${REAL}`, `nerve_draft_${OTHER}`].sort());
  });
});

describe('the composer of a new chat that the person leaves', () => {
  it('keeps the chat and its text when another chat opens right after the typing', async () => {
    useChatStore.setState({ sessions: [{ id: OTHER, title: 'Another chat', source: 'web', updated_at: NOW }] });
    vi.mocked(api.getMessages).mockResolvedValue({ messages: [] });
    await renderComposer();
    type('A thought for later');
    // No pause, and the focus stays in the composer: a step back in the
    // browser's history, not a click in the sidebar.
    await act(async () => { await useChatStore.getState().switchSession(OTHER); });

    expect(useChatStore.getState().activeSession).toBe(OTHER);
    expect(box()).toHaveValue('');
    expect(useChatStore.getState().virtualSession?.id).toBe(TEMPORARY);
    expect(useChatStore.getState().drafts[TEMPORARY]).toBe('A thought for later');
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });
    expect(storedDraftKeys()).toEqual([`nerve_draft_${TEMPORARY}`]);
  });
});

describe('the composer that goes out of sight', () => {
  it('saves text typed right before, and shows it when it comes back', async () => {
    const view = await renderComposer();
    type('A thought for later');
    // No pause, and no click that takes the focus: the person opens another page.
    view.unmount();

    expect(useChatStore.getState().drafts[TEMPORARY]).toBe('A thought for later');
    expect(localStorage.getItem(`nerve_draft_${TEMPORARY}`)).toBe('A thought for later');
    await renderComposer();
    expect(box()).toHaveValue('A thought for later');
  });

  it('saves nothing for a message that was sent right before', async () => {
    const view = await renderComposer();
    type('The first message');
    fireEvent.keyDown(box(), { key: 'Enter' });
    view.unmount();
    await serverAnswers();
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });

    expect(useChatStore.getState().drafts[REAL] ?? '').toBe('');
    expect(storedDraftKeys()).toEqual([]);
  });
});

describe('a sign-out', () => {
  it('drops the text that waited, and what is typed afterwards is saved as before', async () => {
    vi.mocked(api.authStatus).mockRejectedValue(new Error('no answer'));
    const view = await renderComposer();
    type('A thought for later');
    // The sign-out comes at once, and no click took the focus from the composer.
    act(() => { useAuthStore.getState().logout(); });
    // The login page takes the place of the application.
    view.unmount();
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });

    expect(storedDraftKeys()).toEqual([]);
    expect(useChatStore.getState().drafts[TEMPORARY]).toBeUndefined();

    await renderComposer();
    type('Another text');
    act(() => { vi.advanceTimersByTime(AFTER_THE_DRAFT_DELAY); });
    expect(localStorage.getItem(`nerve_draft_${TEMPORARY}`)).toBe('Another text');
  });
});

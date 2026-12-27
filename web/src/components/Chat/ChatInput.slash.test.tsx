import { act, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

/** The composer's slash menu: what it lists in which chat, which keys it
 *  takes, and that a command never goes out as a message. */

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
const { useAgentStore } = await import('../../stores/agentStore');
const { useChatStore } = await import('../../stores/chatStore');
const { useContextPanelStore } = await import('../../stores/contextPanelStore');
const { useSideQuestionStore } = await import('../../stores/sideQuestionStore');
const { useSkillsStore } = await import('../../stores/skillsStore');
const { useStarredModels } = await import('../../stores/starredModelsStore');
const { FX_COMPLETED, FX_SESSION_ID, FX_WAVE, makeAgentStoreSeed } = await import('../../test/agentFixtures');
const { ChatInput } = await import('./ChatInput');

const NOW = '2026-11-05T12:00:00Z';
const VIRTUAL_ID = 'virtual-chat';
const onSend = vi.fn();

async function renderComposer(isStreaming = false) {
  render(<ChatInput onSend={onSend} onStop={vi.fn(async () => {})} isStreaming={isStreaming} />);
  await act(async () => {});
  const user = userEvent.setup();
  await user.click(box());
  return user;
}

const box = () => screen.getByPlaceholderText(/message|this turn|add context/i) as HTMLTextAreaElement;
const menu = () => screen.queryByRole('listbox', { name: /Commands|Choices/ });
const rows = () => within(menu()!).getAllByRole('option').map(r => r.textContent);
const row = (name: RegExp) => within(menu()!).getByRole('option', { name });
const selected = () => within(menu()!).getByRole('option', { selected: true });

function newChat() {
  useChatStore.setState({
    virtualSession: { id: VIRTUAL_ID, title: '', source: 'web', status: 'created', updated_at: NOW, is_running: false },
    activeSession: VIRTUAL_ID, messages: [], contextUsage: null,
  });
}

function chatOn(backend: string, model: string) {
  useChatStore.setState({
    sessions: [{ id: FX_SESSION_ID, title: 'Wave', source: 'web', updated_at: NOW, backend, model }],
  });
}

beforeEach(() => {
  onSend.mockClear();
  vi.mocked(api.updateSession).mockClear();
  vi.mocked(api.askSideQuestion).mockReset().mockResolvedValue({ answer: 'Because of the **rate limit**.' });
  useSideQuestionStore.setState({ cards: {} });
  vi.mocked(api.listSkills).mockReset().mockResolvedValue({ skills: [], library: null });
  useSkillsStore.setState({ skills: [] });
  useStarredModels.setState({ starred: [] });
  useContextPanelStore.setState({ request: null });
  useChatStore.setState({
    activeSession: FX_SESSION_ID, virtualSession: null,
    drafts: {}, quoteDrafts: {}, archivedSessions: null, systemSessions: null,
    messages: [{ role: 'user', blocks: [{ type: 'text', content: 'an earlier prompt' }] }],
    contextUsage: {
      input_tokens: 0, output_tokens: 0, cache_creation_input_tokens: 0, cache_read_input_tokens: 0,
      max_context_tokens: 200_000, num_turns: 1, context_tokens: 84_000,
    },
    availableModels: [
      { id: 'claude-opus-5-6', provider: 'anthropic', backend: 'claude' },
      { id: 'claude-sonnet-5-6', provider: 'anthropic', backend: 'claude' },
      { id: 'gpt-6-sol', provider: 'openai', backend: 'codex' },
      { id: 'gpt-6-luna', provider: 'openai', backend: 'codex' },
    ],
    backendOptions: [
      { id: 'claude', label: 'Claude', model: 'claude-opus-5-6', available: true, compact: true, side_question: true },
      { id: 'codex', label: 'Codex', model: 'gpt-6-sol', available: true, compact: false },
    ],
    backendDefault: 'claude', newChatBackend: null, newChatModels: {}, newChatEffort: null,
    modelDefaults: { claude: 'claude-opus-5-6', codex: 'gpt-6-sol' },
    effortDefault: 'high', effortLevels: { 'claude-sonnet-5-6': ['low', 'medium', 'high'] },
    loadModels: vi.fn(async () => {}),
  });
  chatOn('claude', 'claude-opus-5-6');
  useAgentStore.setState(makeAgentStoreSeed([FX_COMPLETED]));
});

describe('the command list', () => {
  it('opens on a slash, with the value now of each setting', async () => {
    const user = await renderComposer();
    expect(menu()).toBeNull();
    await user.keyboard('/');
    expect(rows()).toEqual([
      '/modelChange the model of this chatOpus 5.6',
      '/effortChange how hard the model thinksDefault (high)',
      '/contextSee what fills the context window42% used',
      '/compactSummarize the chat to free up context',
      '/btw <question>Ask about this chat without adding to it',
    ]);
    expect(box()).toHaveAttribute('aria-activedescendant', selected().id);
  });

  it('hides a command that the backend can never run', async () => {
    chatOn('codex', 'gpt-6-sol');
    const user = await renderComposer();
    await user.keyboard('/');
    expect(within(menu()!).queryByRole('option', { name: /compact|btw/ })).toBeNull();
  });

  it('greys out what needs an earlier reply', async () => {
    newChat();
    const user = await renderComposer();
    await user.keyboard('/con');
    expect(row(/context/)).toHaveAttribute('aria-disabled', 'true');
    expect(row(/context/)).toHaveTextContent('After the first reply');
    await user.keyboard('{Enter}');
    expect(useContextPanelStore.getState().request).toBeNull();
    expect(onSend).not.toHaveBeenCalled();
    expect(box()).toHaveValue('/con');
  });

  it('sends a text that is no command as a message', async () => {
    const user = await renderComposer();
    await user.keyboard('/etc/hosts');
    expect(menu()).toBeNull();
    await user.keyboard(' is wrong{Enter}');
    expect(onSend).toHaveBeenCalledWith('/etc/hosts is wrong', undefined, undefined, { queue: false });
  });

  it('closes on Escape without stopping the turn, and the text is then a message', async () => {
    const stop = vi.fn();
    document.addEventListener('keydown', stop);
    const user = await renderComposer();
    await user.keyboard('/compact{Escape}');
    document.removeEventListener('keydown', stop);
    expect(stop.mock.calls.map(([e]) => (e as KeyboardEvent).key)).not.toContain('Escape');
    expect(menu()).toBeNull();
    await user.keyboard('{Enter}');
    expect(onSend).toHaveBeenCalledWith('/compact', undefined, undefined, { queue: false });
    // The next slash opens the menu again.
    await user.keyboard('/');
    expect(menu()).not.toBeNull();
  });

  it('does not send a command with text that it does not take', async () => {
    const user = await renderComposer();
    await user.keyboard('/compact keep the names{Enter}');
    expect(row(/compact/)).toHaveTextContent('Takes no text');
    expect(onSend).not.toHaveBeenCalled();
    expect(useContextPanelStore.getState().request).toBeNull();
    // The person can still send it as a message, also without an Escape key.
    await user.click(screen.getByRole('button', { name: /close/i }));
    await user.click(screen.getByRole('button', { name: 'Send' }));
    expect(onSend).toHaveBeenCalledWith('/compact keep the names', undefined, undefined, { queue: false });
  });

  it('takes the arrow keys before the prompt history', async () => {
    const user = await renderComposer();
    await user.keyboard('/');
    expect(selected()).toHaveTextContent('/model');
    await user.keyboard('{ArrowDown}');
    expect(selected()).toHaveTextContent('/effort');
    await user.keyboard('{ArrowUp}{ArrowUp}');
    expect(selected()).toHaveTextContent('/btw');
    expect(box()).toHaveValue('/');
  });

  it('leaves the arrow keys to the history on a recalled prompt', async () => {
    useChatStore.setState({
      messages: [
        { role: 'user', blocks: [{ type: 'text', content: 'the first prompt' }] },
        { role: 'user', blocks: [{ type: 'text', content: '/compact' }] },
      ],
    });
    const user = await renderComposer();
    await user.keyboard('{ArrowUp}');
    expect(box()).toHaveValue('/compact');
    expect(menu()).toBeNull();
    await user.keyboard('{ArrowUp}');
    expect(box()).toHaveValue('the first prompt');
    // It went out as a message before, so it does again.
    await user.keyboard('{ArrowDown}{Enter}');
    expect(onSend).toHaveBeenCalledWith('/compact', undefined, undefined, { queue: false });
    expect(useContextPanelStore.getState().request).toBeNull();
  });

  it('says that an archived chat takes no compact and no side question', async () => {
    useChatStore.setState(s => ({ sessions: s.sessions.map(row => ({ ...row, status: 'archived' })) }));
    const user = await renderComposer();
    await user.keyboard('/');
    for (const name of [/^\/compact/, /^\/btw/]) {
      expect(row(name)).toHaveAttribute('aria-disabled', 'true');
      expect(row(name)).toHaveTextContent('Unarchive the chat first');
    }
  });

  it('runs a command by click and by the Send button, and keeps the quote cards', async () => {
    const quote = { id: 'q-1', text: 'quoted', action: 'note' as const, instruction: '' };
    useChatStore.setState({ quoteDrafts: { [FX_SESSION_ID]: [quote] } });
    const user = await renderComposer();
    await user.type(box(), '/con');
    await user.click(row(/context/));
    expect(useContextPanelStore.getState().request).toMatchObject({ sessionId: FX_SESSION_ID, action: 'open' });
    expect(box()).toHaveValue('');
    await user.type(box(), '/compact');
    await user.click(screen.getByRole('button', { name: 'Send' }));
    expect(useContextPanelStore.getState().request).toMatchObject({ action: 'compact' });
    expect(onSend).not.toHaveBeenCalled();
    expect(useChatStore.getState().quoteDrafts[FX_SESSION_ID]).toEqual([quote]);
  });
});

describe('/model', () => {
  it('offers a started chat the models of its backend and switches its row', async () => {
    const user = await renderComposer();
    await user.keyboard('/mod{Enter}');
    expect(box()).toHaveValue('/model ');
    expect(rows()).toEqual(['Opus 5.6current', 'Sonnet 5.6']);
    expect(selected()).toHaveTextContent('Opus 5.6');
    expect(screen.getByText('ChatGPT models need a new chat')).toBeInTheDocument();
    await user.keyboard('{ArrowDown}{Enter}');
    expect(api.updateSession).toHaveBeenCalledWith(FX_SESSION_ID, { model: 'claude-sonnet-5-6' });
    expect(box()).toHaveValue('');
    expect(onSend).not.toHaveBeenCalled();
  });

  it('opens its list from the Send button', async () => {
    const user = await renderComposer();
    await user.keyboard('/model');
    await user.click(screen.getByRole('button', { name: 'Send' }));
    expect(box()).toHaveFocus();
    expect(rows()).toEqual(['Opus 5.6current', 'Sonnet 5.6']);
  });

  it('offers a new chat the models of every backend, filters them, and binds the backend', async () => {
    newChat();
    const user = await renderComposer();
    await user.keyboard('/model so');
    expect(rows()).toEqual(['Sonnet 5.6', 'GPT-6 Sol']);
    await user.keyboard('l{Enter}');
    expect(useChatStore.getState().newChatBackend).toBe('codex');
    expect(box()).toHaveValue('');
  });

  it('puts starred models first, once', async () => {
    useStarredModels.setState({ starred: ['claude/claude-sonnet-5-6'] });
    const user = await renderComposer();
    await user.keyboard('/model ');
    expect(rows()).toEqual(['Sonnet 5.6', 'Opus 5.6current']);
  });

  it('never sends a filter that matches nothing', async () => {
    const user = await renderComposer();
    await user.keyboard('/model zzz{Enter}');
    expect(screen.getByText(/Nothing matches/)).toBeInTheDocument();
    expect(onSend).not.toHaveBeenCalled();
    expect(box()).toHaveValue('/model zzz');
  });

  it.each([
    ['a turn runs', true, 'Available when the agent is idle'],
    ['agents run', false, 'Would stop'],
  ])('does not switch and does not send while %s', async (_, streaming, reason) => {
    if (!streaming) useAgentStore.setState(makeAgentStoreSeed(FX_WAVE));
    const user = await renderComposer(streaming);
    await user.keyboard('/model sonnet');
    expect(rows()).toHaveLength(1);
    expect(row(/model/)).toHaveTextContent(reason);
    await user.keyboard('{Enter}');
    expect(api.updateSession).not.toHaveBeenCalled();
    expect(onSend).not.toHaveBeenCalled();
  });
});

describe('/effort', () => {
  it('greys out the levels that the model does not take', async () => {
    chatOn('claude', 'claude-sonnet-5-6');
    const user = await renderComposer();
    await user.keyboard('/effort ');
    expect(row(/^max/)).toHaveAttribute('aria-disabled', 'true');
    await user.keyboard('med{Enter}');
    expect(api.updateSession).toHaveBeenCalledWith(FX_SESSION_ID, { effort: 'medium' });
  });

  it.each([['high', 'high'], ['hi', 'high'], ['xhigh', 'xhigh'], ['def', null]])(
    'takes %s as the level that it names, not as the default that contains it', async (typed, effort) => {
      useChatStore.setState({ effortDefault: 'xhigh' });
      const user = await renderComposer();
      await user.keyboard(`/effort ${typed}{Enter}`);
      expect(api.updateSession).toHaveBeenCalledWith(FX_SESSION_ID, { effort });
    });
});

describe('/btw', () => {
  const card = () => screen.queryByRole('region', { name: 'Side question' });
  const asked = () => vi.mocked(api.askSideQuestion).mock.calls.map(([id, question, history]) => ({ id, question, history }));

  it('completes its name, waits for a question, and answers in a card while a turn runs', async () => {
    let answer: (a: { answer: string }) => void = () => {};
    vi.mocked(api.askSideQuestion).mockReturnValue(new Promise(resolve => { answer = resolve; }));
    const user = await renderComposer(true);
    await user.keyboard('/bt{Enter}');
    expect(box()).toHaveValue('/btw ');
    await user.keyboard('{Enter}');
    expect(rows()).toHaveLength(1);
    expect(api.askSideQuestion).not.toHaveBeenCalled();
    await user.keyboard('why a delay?');
    expect(menu()).toBeNull();
    await user.keyboard('{Enter}');
    expect(asked()).toEqual([{ id: FX_SESSION_ID, question: 'why a delay?', history: [] }]);
    expect(onSend).not.toHaveBeenCalled();
    expect(box()).toHaveValue('');
    expect(box()).toHaveFocus();
    expect(within(card()!).getByText('why a delay?')).toBeInTheDocument();
    expect(within(card()!).getByRole('status')).toHaveTextContent('Answering');
    await act(async () => answer({ answer: 'Because of the **rate limit**.' }));
    expect(within(card()!).queryByRole('status')).toBeNull();
    expect(within(card()!).getByText('rate limit').tagName).toBe('STRONG');
  });

  it('cannot run before the first message', async () => {
    newChat();
    const user = await renderComposer();
    await user.keyboard('/btw why?{Enter}');
    expect(row(/btw/)).toHaveTextContent('After the first message');
    expect(api.askSideQuestion).not.toHaveBeenCalled();
    expect(onSend).not.toHaveBeenCalled();
    expect(box()).toHaveValue('/btw why?');
  });

  it('is a message after Escape', async () => {
    const user = await renderComposer();
    await user.keyboard('/btw{Escape} hello{Enter}');
    expect(onSend).toHaveBeenCalledWith('/btw hello', undefined, undefined, { queue: false });
    expect(api.askSideQuestion).not.toHaveBeenCalled();
  });

  it('takes a follow-up with the earlier answers, and quotes the newest one', async () => {
    const user = await renderComposer();
    await user.keyboard('/btw why?{Enter}');
    vi.mocked(api.askSideQuestion).mockResolvedValue({ answer: 'Up to 30 s.' });
    await user.type(within(card()!).getByRole('textbox', { name: 'Follow-up question' }), 'how long?{Enter}');
    expect(asked()[1]).toEqual({
      id: FX_SESSION_ID, question: 'how long?',
      history: [{ question: 'why?', answer: 'Because of the **rate limit**.' }],
    });
    expect(within(card()!).getByText('why?')).toBeInTheDocument();
    await user.click(within(card()!).getByRole('button', { name: 'Quote in message' }));
    expect(useChatStore.getState().quoteDrafts[FX_SESSION_ID]).toMatchObject([{ text: 'Up to 30 s.', action: 'note' }]);
    expect(card()).not.toBeNull();
  });

  it('starts a new card without the follow-up text of the last one', async () => {
    const user = await renderComposer();
    await user.keyboard('/btw why?{Enter}');
    await user.type(within(card()!).getByRole('textbox', { name: 'Follow-up question' }), 'and');
    await user.click(box());
    await user.keyboard('/btw when?{Enter}');
    expect(within(card()!).getByText('when?')).toBeInTheDocument();
    expect(within(card()!).getByRole('textbox', { name: 'Follow-up question' })).toHaveValue('');
  });

  it('shows the reason of a failure, and asks the same question again', async () => {
    vi.mocked(api.askSideQuestion).mockRejectedValueOnce(
      new Error('409: {"detail":{"code":"busy","message":"Too many side questions run in this chat."}}'));
    const user = await renderComposer();
    await user.keyboard('/btw why?{Enter}');
    expect(within(card()!).getByRole('alert')).toHaveTextContent('Too many side questions run in this chat.');
    await user.click(within(card()!).getByRole('button', { name: 'Retry' }));
    expect(asked().map(a => a.question)).toEqual(['why?', 'why?']);
    expect(within(card()!).getByText('rate limit')).toBeInTheDocument();
    expect(within(card()!).queryByRole('alert')).toBeNull();
  });

  it.each([
    ['the message box', () => box()],
    ['the card', () => within(card()!).getByRole('textbox', { name: 'Follow-up question' })],
  ])('closes on Escape in %s without stopping the turn', async (_, field) => {
    const stop = vi.fn();
    const user = await renderComposer(true);
    await user.keyboard('/btw why?{Enter}');
    await user.click(field());
    document.addEventListener('keydown', stop);
    await user.keyboard('{Escape}');
    expect(card()).toBeNull();
    expect(stop).not.toHaveBeenCalled();
    expect(box()).toHaveFocus();
    // The next Escape is for the turn.
    await user.keyboard('{Escape}');
    document.removeEventListener('keydown', stop);
    expect(stop).toHaveBeenCalledTimes(1);
  });

  it('belongs to its chat', async () => {
    const user = await renderComposer();
    await user.keyboard('/btw why?{Enter}');
    act(() => useChatStore.setState({ activeSession: 'another-chat' }));
    expect(card()).toBeNull();
    act(() => useChatStore.setState({ activeSession: FX_SESSION_ID }));
    expect(card()).not.toBeNull();
  });
});

describe('skills', () => {
  const skill = (id: string, extra: object = {}) => ({
    id, name: id, description: `About ${id}`, version: 1, enabled: true, source: 'workspace',
    user_invocable: true, model_invocable: true, allowed_tools: null, total_invocations: 0, success_count: 0,
    avg_duration_ms: null, last_used: null, created_at: '', updated_at: '', ...extra,
  });
  const offer = (...skills: ReturnType<typeof skill>[]) =>
    vi.mocked(api.listSkills).mockResolvedValue({ skills, library: null });

  it('lists the skills that a person can start, below the commands', async () => {
    offer(
      skill('release-notes'), skill('off', { enabled: false }), skill('agent-only', { user_invocable: false }),
      skill('@org/no-files', { failed: true }), skill('@org/deploy', { source: 'library' }),
      // A name that is taken: the id of the library skill, and no row for an own skill.
      skill('@org/release-notes', { source: 'library' }), skill('context'),
    );
    const user = await renderComposer();
    await user.keyboard('/');
    await screen.findByText('Skills');
    expect(rows().slice(5)).toEqual([
      '/@org/release-notesAbout @org/release-notes@org',
      '/deployAbout @org/deploy@org',
      '/release-notesAbout release-notes',
    ]);
  });

  it('completes the name, and sends the skill with the text after it', async () => {
    offer(skill('@org/release-notes', { source: 'library' }));
    const user = await renderComposer();
    await user.keyboard('/rel');
    await screen.findByText('Skills');
    await user.keyboard('{Enter}');
    expect(box()).toHaveValue('/release-notes ');
    expect(onSend).not.toHaveBeenCalled();
    await user.keyboard('for v2');
    expect(menu()).toBeNull();
    await user.keyboard('{Enter}');
    expect(onSend).toHaveBeenCalledExactlyOnceWith(
      '/release-notes for v2', undefined, undefined, { queue: false, skill: '@org/release-notes' });
    expect(box()).toHaveValue('');
  });

  it('knows a skill name that is pasted and sent at once, and puts it before the quote cards', async () => {
    offer(skill('release-notes'));
    useChatStore.setState({ quoteDrafts: { [FX_SESSION_ID]: [
      { id: 'q-1', text: 'quoted', action: 'note', instruction: '' },
    ] } });
    const user = await renderComposer();
    vi.mocked(api.listSkills).mockReturnValue(new Promise(() => {}));
    await user.paste('/release-notes v2');
    await user.keyboard('{Enter}');
    expect(onSend).toHaveBeenLastCalledWith(
      '/release-notes v2\n\n> quoted', undefined, undefined, { queue: false, skill: 'release-notes' });
  });

  it('sends a skill without text by its full name', async () => {
    offer(skill('release'), skill('release-notes'));
    const user = await renderComposer();
    await user.keyboard('/release');
    await screen.findByText('Skills');
    await user.keyboard('{ArrowDown}{Enter}');
    expect(box()).toHaveValue('/release-notes ');
    await user.clear(box());
    await user.keyboard('/release{Enter}');
    expect(onSend).toHaveBeenCalledExactlyOnceWith(
      '/release', undefined, undefined, { queue: false, skill: 'release' });
  });

  it('is a message without the skill after Escape, and with it from the prompt history', async () => {
    offer(skill('release-notes'));
    useChatStore.setState({ messages: [{ role: 'user', blocks: [{ type: 'text', content: '/release-notes v1' }] }] });
    const user = await renderComposer();
    await user.keyboard('/release-notes');
    await screen.findByText('Skills');
    await user.keyboard('{Escape}{Enter}');
    expect(onSend).toHaveBeenLastCalledWith('/release-notes', undefined, undefined, { queue: false, skill: undefined });
    await user.keyboard('{ArrowUp}{Enter}');
    expect(onSend).toHaveBeenLastCalledWith(
      '/release-notes v1', undefined, undefined, { queue: false, skill: 'release-notes' });
  });

  it('goes into a running turn, or waits for its end with Ctrl+Enter', async () => {
    offer(skill('release-notes'));
    useAgentStore.setState({ capabilities: { ...useAgentStore.getState().capabilities, steer: true } });
    const user = await renderComposer(true);
    await user.keyboard('/release-notes');
    await screen.findByText('Skills');
    await user.keyboard('{Enter}');
    expect(onSend).toHaveBeenLastCalledWith('/release-notes', undefined, undefined, { queue: false, skill: 'release-notes' });
    await user.keyboard('/release-notes{Control>}{Enter}{/Control}');
    expect(onSend).toHaveBeenLastCalledWith('/release-notes', undefined, undefined, { queue: true, skill: 'release-notes' });
  });

  it('selects the skill that the text names best before a command that only contains the text', async () => {
    offer(skill('del'), skill('compact-notes'));
    const user = await renderComposer(true);
    await user.keyboard('/del');
    await screen.findByText('Skills');
    expect(rows()[0]).toContain('/model');
    expect(selected()).toHaveTextContent('/del');
    // The full name of a command that cannot run now stays selected.
    await user.clear(box());
    await user.keyboard('/compact{Enter}');
    expect(selected()).toHaveTextContent('/compact');
    expect(box()).toHaveValue('/compact');
  });
});

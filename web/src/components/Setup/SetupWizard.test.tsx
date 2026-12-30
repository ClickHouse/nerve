import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation, useParams } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type {
  SetupAutomationDetail, SetupModeDetail, SetupSourcesDetail, SetupState, SetupStep, TelegramSyncSession,
  TelegramSyncSessionSummary, WorkCatalogItem, WorkSelection,
} from '../../api/client';

vi.mock('../../api/client', async () => {
  const actual = await vi.importActual<typeof import('../../api/client')>('../../api/client');
  return {
    ...actual,
    api: {
      authStatus: vi.fn(async () => ({ auth_required: true, login: 'password' })),
      getViewer: vi.fn(),
      login: vi.fn(),
      listActors: vi.fn(async () => ({ actors: [] })),
      setupState: vi.fn(),
      setupStep: vi.fn(),
      setupSkip: vi.fn(),
      setupFinish: vi.fn(),
      setupProviderTest: vi.fn(),
      setupHostLogin: vi.fn(),
      setupModels: vi.fn(),
      setupMemoryTest: vi.fn(),
      setupTelegramTest: vi.fn(),
      setupSlackTest: vi.fn(),
      setupPairing: vi.fn(),
      setupPairingStart: vi.fn(),
      setupSourcesPreflight: vi.fn(),
      setupTelegramSession: vi.fn(),
      setupTelegramSessionStart: vi.fn(),
      setupTelegramSessionCode: vi.fn(),
      setupTelegramSessionPassword: vi.fn(),
      setupTelegramSessionCancel: vi.fn(),
      setupTelegramSessionLogout: vi.fn(),
      setupAgentsDetect: vi.fn(),
      setupEnvironment: vi.fn(),
      restartSystem: vi.fn(),
      healthGeneration: vi.fn(),
    },
    setUnauthorizedHandler: vi.fn(),
  };
});
vi.mock('../../stores/helpers/draftStorage', () => ({ clearAllDrafts: vi.fn() }));
vi.mock('../../stores/helpers/readStorage', () => ({ clearAllReads: vi.fn() }));

const { api } = await import('../../api/client');
const { ApiError, useHostedStore } = await import('../../api/hosted');
const { useAuthStore } = await import('../../stores/authStore');
const { useSetupStore } = await import('../../stores/setupStore');
const { browserTimeZone } = await import('../../utils/timeZones');
const {
  CHANNELS, MODE_LOCK_REASON, NO_WORK, WAITS_FOR_MODE, WORKER_AUTOMATION, WORKER_PROFILE, WORK_CATALOG,
  makeExternalState, makeState,
  makeWorkerState, on, step, withStep,
} = await import('../../test/setupFixtures');
const { SetupPage } = await import('../../pages/SetupPage');
const { ReadyScreen } = await import('./ReadyScreen');

type Mock = ReturnType<typeof vi.fn>;
const m = (fn: unknown) => fn as Mock;

let current: SetupState;

function ChatProbe() {
  const location = useLocation();
  const { sessionId } = useParams();
  const seed = (location.state as { suggestedMessage?: string } | null)?.suggestedMessage;
  return <div>chat page {sessionId ?? ''} {seed ?? ''}</div>;
}

function renderAt(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route path="/setup" element={<SetupPage />} />
        <Route path="/setup/:stepId" element={<SetupPage />} />
        <Route path="/chat" element={<ChatProbe />} />
        <Route path="/chat/:sessionId" element={<ChatProbe />} />
      </Routes>
    </MemoryRouter>,
  );
}

const heading = (name: string | RegExp) => screen.findByRole('heading', { level: 1, name });
const continueButton = () => screen.getByRole('button', { name: /^(Continue|Next|Save anyway)/ });
/** Every step decided, as the Review sees it at the end of the forward flow. */
const decided = (overrides: Partial<SetupState> = {}) => makeState({
  steps: makeState().steps.map((s) => (s.status === 'pending' ? step(s.id, { status: 'done' }) : s)),
  ...overrides,
});

const ENVIRONMENT = {
  checks: [
    { id: 'claude_cli', label: 'Claude Code CLI', status: 'ok', detail: '2.1.0', hint: null },
    { id: 'gh', label: 'GitHub CLI', status: 'missing', detail: null, hint: 'Install gh and run gh auth login.' },
  ],
  served: { scheme: 'http', host_is_loopback: true, client_is_loopback: true, https_hint: false },
  bind_host: '127.0.0.1', port: 8977, in_container: false, supervision: 'none', passwordless: false,
  restart_mode: 'restart', restart_message: 'Restarting stops this process and starts a new one.',
  checked_at: '2026-10-10T09:12:03Z',
};

/** What the Models API advertises for a normal key, the configured one first. */
const MODELS = {
  models: [
    { id: 'claude-opus-5-5', label: 'Claude Opus 5.5', family: 'opus', recommended: true },
    { id: 'claude-fable-5-1', label: 'Claude Fable 5.1', family: 'fable', recommended: false },
    { id: 'claude-sonnet-5-5', label: 'Claude Sonnet 5.5', family: 'sonnet', recommended: false },
    { id: 'claude-haiku-5-5', label: 'Claude Haiku 5.5', family: 'haiku', recommended: false },
  ],
  current: { model: 'claude-opus-5-5', effort: 'high' },
  efforts: ['max', 'xhigh', 'high', 'medium', 'low'],
  discovered: true,
  default_model: 'claude-opus-5-5',
};

/** The Telegram sync's user session: nobody signed in / signed in as alice. */
const SESSION_OUT: TelegramSyncSession = {
  configured: true, session_present: false, authorized: false, user: null, pending: null, phone_masked: null, reason: null,
};
const ALICE = { id: 1, username: 'alice_example', first_name: 'Alice' };
const SESSION_IN: TelegramSyncSession = { ...SESSION_OUT, session_present: true, authorized: true, user: ALICE };

/** The sources preflight while the channel gateway polls GitHub: gh is not run. */
const HOSTED_PREFLIGHT = {
  github: {
    cli: false, authenticated: false, login: null, hosted: true,
    hint: 'The channel gateway polls GitHub for this agent once a GitHub credential is connected to it; gh is not needed on the server.',
  },
  gmail: { cli: false, hint: 'Install gog.' },
  telegram: { credentials_configured: false },
  checked_at: '2026-10-10T09:12:03Z',
};
/** The Sources step's reason while the channel gateway polls GitHub and the operator holds its switch. */
const GITHUB_HELD = 'GitHub arrives from the channel gateway of this deployment once a GitHub credential is connected to this agent; nothing to switch here.';
/** The same, with the switch held off. */
const GITHUB_HELD_OFF = 'GitHub is switched off for this agent by the operator of this deployment; nothing to switch here.';
/** The Sources step as the server sends it then: done, GitHub on, Gmail and Telegram still on offer. */
const githubHeld = (overrides: Partial<SetupStep> = {}, detail: Partial<SetupSourcesDetail> = {}) => step('sources', { status: 'done', ...overrides }, {
  github: { enabled: true, source: null, managed: true }, available: ['gmail', 'telegram'], unavailable_reason: GITHUB_HELD, ...detail,
});

const realMatchMedia = window.matchMedia;

beforeEach(() => {
  vi.clearAllMocks();
  sessionStorage.clear();
  current = makeState();
  useHostedStore.setState({ mode: 'local', problem: null, reentering: false, principalId: null });
  useSetupStore.getState().reset();
  useAuthStore.setState({
    authenticated: true, ready: true, loading: false, error: null, sessionExpired: false,
    loginMode: 'password',
    viewer: { id: 'actor-1', kind: 'human', display_name: 'Alice', username: 'alice' },
    account: { id: 'acc-1', username: 'alice' },
  });
  m(api.setupState).mockImplementation(async () => current);
  m(api.setupStep).mockImplementation(async () => current);
  m(api.setupSkip).mockImplementation(async () => current);
  m(api.setupHostLogin).mockResolvedValue({ available: false, kind: null, source: null });
  m(api.setupModels).mockResolvedValue(MODELS);
  m(api.setupTelegramSession).mockResolvedValue(SESSION_OUT);
  m(api.setupProviderTest).mockResolvedValue({ ok: true, checked: 'api', code: 'ok', detail: 'claude-haiku answered', hint: null, latency_ms: 800 });
  m(api.setupSourcesPreflight).mockResolvedValue({
    github: { cli: true, authenticated: false, login: null, hint: 'Run gh auth login on the server.' },
    gmail: { cli: false, hint: 'Install gog.' },
    telegram: { credentials_configured: false },
    checked_at: '2026-10-10T09:12:03Z',
  });
  m(api.setupAgentsDetect).mockResolvedValue({ agents: [
    { id: 'codex', label: 'Codex', installed: true, version: 'codex-cli 0.40.0', config_paths: ['~/.codex/config.toml'], config_exists: false, enabled: false },
    { id: 'claude-code', label: 'Claude Code', installed: false, version: null, config_paths: ['~/.claude/settings.json'], config_exists: false, enabled: false },
  ] });
  m(api.setupEnvironment).mockResolvedValue(ENVIRONMENT);
  m(api.setupPairing).mockResolvedValue({
    available: true, reason: null, live: true, bot_username: 'example_assistant_bot',
    link: 'https://t.me/example_assistant_bot', allowed_users_count: 0, code_active: false, expires_at: null,
  });
  m(api.setupPairingStart).mockResolvedValue({
    code: '483920', expires_at: new Date(Date.now() + 3_600_000).toISOString(),
    bot_username: 'example_assistant_bot', link: 'https://t.me/example_assistant_bot', allowed_users_count: 0,
  });
  m(api.getViewer).mockResolvedValue({ actor: { id: 'actor-1', kind: 'human', display_name: 'Alice', username: 'alice' }, account: null });
});

afterEach(() => {
  window.matchMedia = realMatchMedia;
  vi.useRealTimers();
});

describe('rail and overview', () => {
  it('marks the current step and shows a status per step', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    const nav = screen.getByRole('navigation', { name: 'Setup steps' });
    const model = within(nav).getByRole('link', { name: /^Model/ });
    expect(model).toHaveAttribute('aria-current', 'step');
    expect(model).toHaveTextContent('To do');
    expect(within(nav).getByRole('link', { name: /^Mode(?!l)/ })).toHaveTextContent('Done');
    expect(within(nav).getByRole('link', { name: /^Mode(?!l)/ })).not.toHaveAttribute('aria-current');
    expect(within(nav).getByRole('link', { name: /Review/ })).toBeInTheDocument();
    // One <h1> per page: the step heading. The header title is plain text.
    expect(screen.getAllByRole('heading', { level: 1 })).toHaveLength(1);
    expect(screen.getByText('Set up Nerve').tagName).not.toBe('H1');
  });

  it('steps that wait for Mode read "After Mode", not "Blocked" with a lock', async () => {
    const waiting = (id: Parameters<typeof step>[0]) => step(id, {
      status: 'blocked', read_only: true,
      blocked_reason: 'Choose a mode first — the files this step fills in depend on it',
    });
    current = makeState({
      mode: null,
      steps: [
        step('claim', { status: 'done' }), step('mode', {}, { mode: null, templates_present: [] }), step('provider'),
        waiting('profile'), step('memory'), step('channels'), waiting('sources'), waiting('automation'), waiting('agents'),
      ],
    });
    renderAt('/setup');
    await heading(/^Welcome, /);
    const nav = screen.getByRole('navigation', { name: 'Setup steps' });
    expect(within(nav).getAllByText('After Mode')).toHaveLength(4);
    expect(within(nav).queryByText('Blocked')).not.toBeInTheDocument();
    expect(within(nav).queryByText(/Choose a mode first/)).not.toBeInTheDocument();
    expect(screen.queryByText(/Choose a mode first/)).not.toBeInTheDocument();   // nor on the overview list
  });

  it('Overview orients the person and Continue goes to the first pending step', async () => {
    renderAt('/setup');
    await heading('Welcome, Alice');
    // Locally the heading has said who; the line under it moves on instead
    // of repeating the name.
    expect(screen.queryByText(/Signed in as/)).not.toBeInTheDocument();
    expect(screen.getByText('The Mode and Model steps are required. You can skip the others and come back to them later.')).toBeInTheDocument();
    expect(screen.getByText(/2 of 9/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
    expect(await heading('Connect a model')).toBeInTheDocument();
  });

  it('external mode: no claim step, the actor name, no account controls', async () => {
    useHostedStore.setState({ mode: 'external' });
    useAuthStore.setState({
      viewer: { id: '11111111-2222-4333-8444-555555555555', kind: 'human', display_name: 'Alice Example', username: null },
      account: null,
    });
    current = makeExternalState();
    renderAt('/setup');
    await heading(/^Welcome, /);
    expect(screen.getByText(/Signed in as/)).toHaveTextContent("Alice Example through your organisation's sign-in");
    expect(screen.getByText(/apply to everyone who uses this instance/)).toBeInTheDocument();
    const nav = screen.getByRole('navigation', { name: 'Setup steps' });
    expect(within(nav).queryByRole('link', { name: /Claim/ })).not.toBeInTheDocument();
    expect(within(nav).getByRole('link', { name: /^Mode(?!l)/ })).toBeInTheDocument();

    await userEvent.click(within(nav).getByRole('link', { name: /About you/ }));
    await heading('About you');
    expect(screen.getByLabelText('Your name')).toHaveValue('Alice Example');
    expect(screen.getByLabelText('Your name')).toHaveAccessibleDescription(/Prefilled from your organisation's sign-in/);
    expect(screen.getByLabelText('Your name')).toHaveAccessibleDescription(/signed in as Alice Example/);
    expect(screen.queryByLabelText(/password/i)).not.toBeInTheDocument();
    expect(screen.queryByLabelText(/setup token/i)).not.toBeInTheDocument();
  });

  it('external mode: a saved USER.md name is called shared, and the help still says who is signed in', async () => {
    useHostedStore.setState({ mode: 'external' });
    useAuthStore.setState({
      viewer: { id: '11111111-2222-4333-8444-555555555555', kind: 'human', display_name: 'Alice Example', username: null },
      account: null,
    });
    // Somebody else saved "Bob" into USER.md; Alice opens the step.
    current = withStep(makeExternalState(), step('profile', { status: 'done' }, {
      name: 'Bob', name_source: 'user_md', actor_name: 'Alice Example', display_name_editable: false,
    }));
    renderAt('/setup/profile');
    await heading('About you');
    const field = screen.getByLabelText('Your name');
    expect(field).toHaveValue('Bob');
    expect(field).toHaveAccessibleDescription(/shared by everyone on this instance/);
    expect(field).toHaveAccessibleDescription(/You are signed in as Alice Example/);
    expect(field).not.toHaveAccessibleDescription(/Prefilled from/);
  });

  it('the agent name the environment gives stands in and is saved on Continue', async () => {
    // A hosted deployment seeds the agent's display name; IDENTITY.md has no
    // name yet, so the prefill differs from what the file holds and is sent.
    current = withStep(makeState(), step('profile', { status: 'pending' }, {
      agent_name: null, agent_name_prefill: 'Ada',
    }));
    renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByLabelText('Agent name')).toHaveValue('Ada');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledTimes(1));
    expect(api.setupStep).toHaveBeenCalledWith('profile', expect.objectContaining({ agent_name: 'Ada' }));
  });

  it('a saved agent name is not sent again, prefill or not', async () => {
    current = withStep(makeState(), step('profile', { status: 'pending' }, {
      agent_name: 'Lovelace', agent_name_prefill: null,
    }));
    renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByLabelText('Agent name')).toHaveValue('Lovelace');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledTimes(1));
    expect(api.setupStep).toHaveBeenCalledWith('profile', expect.not.objectContaining({ agent_name: expect.anything() }));
  });

  it('the model picker names the server default instead of "keep the current model"', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'), model: 'claude-sonnet-4-6', effort: 'high',
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(await screen.findByRole('option', { name: 'Server default (claude-sonnet-4-6)' })).toBeInTheDocument();
    expect(screen.queryByRole('option', { name: /Keep the current model/ })).not.toBeInTheDocument();
    // The guidance says which effort the server currently has, instead of
    // calling one of them "recommended" while another is the default.
    expect(screen.getByText(/This is the server's current default/)).toBeInTheDocument();
    expect(screen.queryByText(/recommended setting/)).not.toBeInTheDocument();
  });

  it('Sources points back at Automation when a source is on but the inbox job is off', async () => {
    const automation = makeState().steps.find((s) => s.id === 'automation')!.detail as SetupAutomationDetail;
    current = withStep(makeState(), step('automation', { status: 'done' }, {
      optional: automation.optional.map((job) => (job.id === 'inbox-processor' ? { ...job, enabled: false } : job)),
    }));
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(screen.queryByText(/Inbox processor job is off/)).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole('checkbox', { name: /GitHub/ }));
    const notice = screen.getByText(/Inbox processor job is off/).closest('[role="status"]') as HTMLElement;
    expect(within(notice).getByRole('link', { name: 'Automation' })).toHaveAttribute('href', '/setup/automation');
    await userEvent.click(screen.getByRole('checkbox', { name: /GitHub/ }));
    expect(screen.queryByText(/Inbox processor job is off/)).not.toBeInTheDocument();
  });

  it('a finished instance opens the Overview with Change links and counts the skips', async () => {
    current = makeState({
      finished: true, steps_left: 0,
      steps: makeState().steps.map((s) => (
        s.id === 'mode' || s.id === 'claim' ? s
          : s.id === 'memory' || s.id === 'channels' ? step(s.id, { status: 'skipped' })
            : step(s.id, { status: 'done' })
      )),
    });
    renderAt('/setup');
    await heading('Everything is set up');
    expect(screen.getAllByRole('link', { name: 'Change' }).length).toBeGreaterThan(0);
    expect(screen.getByText('7 done · 2 skipped')).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Your operator has configured' })).not.toBeInTheDocument();
    // Done means chat: the primary action goes there; the review is a link.
    expect(screen.getByRole('link', { name: 'Open review' })).toHaveAttribute('href', '/setup/review');
    await userEvent.click(screen.getByRole('button', { name: /Back to chat/ }));
    expect(await screen.findByText(/chat page/)).toBeInTheDocument();
  });

  it('greets the person by name and leaves "Set up Nerve" to the page header alone', async () => {
    renderAt('/setup');
    const h1 = await heading('Welcome, Alice');
    expect(screen.getAllByRole('heading', { level: 1 })).toEqual([h1]);
    expect(screen.getByText('Set up Nerve').tagName).not.toBe('H1');
    // The claim step is the person's account once it is done.
    const nav = screen.getByRole('navigation', { name: 'Setup steps' });
    expect(within(nav).getByRole('link', { name: /^Account/ })).toBeInTheDocument();
    expect(within(nav).queryByRole('link', { name: /^Claim/ })).not.toBeInTheDocument();
  });

  it('a done step that the person can still change stays in the list, also with a credential from the environment', async () => {
    // The model and effort picker stays open beside the operator's credential.
    current = withStep(makeState(), step('provider', { status: 'done' }, { credential: 'environment' }));
    renderAt('/setup');
    await heading(/^Welcome, /);
    const row = within(screen.getByRole('list', { name: 'Steps' })).getByRole('link', { name: 'Model' }).closest('li')!;
    expect(within(row).getByRole('link', { name: 'Change' })).toHaveAttribute('href', '/setup/provider');
    expect(screen.getByText(/3 of 9 steps done/)).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Your operator has configured' })).not.toBeInTheDocument();
  });

  it('the Account row points at Accounts instead of a Change that changes nothing', async () => {
    const view = renderAt('/setup');
    await heading(/^Welcome, /);
    // The claim is the only done, writable step here, and it gets no Change.
    expect(screen.queryByRole('link', { name: 'Change' })).not.toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Accounts' })).toHaveAttribute('href', '/accounts');
    view.unmount();

    renderAt('/setup/review');
    await heading('Review and finish');
    const checklist = screen.getByRole('region', { name: 'Checklist' });
    expect(within(checklist).queryByRole('link', { name: 'Change' })).not.toBeInTheDocument();
    expect(within(checklist).getByRole('link', { name: 'Accounts' })).toHaveAttribute('href', '/accounts');
  });
});

describe('editing a step from the Overview or the Review', () => {
  const profileDone = () => withStep(makeState(), step('profile', { status: 'done' }, {
    timezone: 'Europe/Berlin', timezone_is_default: false,
    quiet_start: '23:00', quiet_end: '06:30', quiet_is_default: false, language: 'English',
  }));

  it('"Change" on the Overview opens the step to edit it: the primary reads Save and returns to the Overview', async () => {
    current = profileDone();
    renderAt('/setup');
    await heading(/^Welcome, /);
    await userEvent.click(screen.getByRole('link', { name: 'Change' }));
    await heading('About you');
    expect(screen.queryByRole('button', { name: /^Continue/ })).not.toBeInTheDocument();
    const language = screen.getByLabelText('Response language');
    await userEvent.clear(language);
    await userEvent.type(language, 'Deutsch');
    await userEvent.click(screen.getByRole('button', { name: /^Save/ }));
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', { language: 'Deutsch' }));
    // Back where it was opened from — not on /setup/memory.
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
    expect(screen.queryByRole('heading', { level: 1, name: 'Memory' })).not.toBeInTheDocument();
  });

  it('Back from a step opened with "Change" also returns to where it was opened from', async () => {
    current = profileDone();
    renderAt('/setup');
    await heading(/^Welcome, /);
    await userEvent.click(screen.getByRole('link', { name: 'Change' }));
    await heading('About you');
    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
  });

  it('"Change" on the Review returns to the Review', async () => {
    current = profileDone();
    renderAt('/setup/review');
    await heading('Review and finish');
    const checklist = screen.getByRole('region', { name: 'Checklist' });
    await userEvent.click(within(checklist).getByRole('link', { name: 'Change' }));
    await heading('About you');
    await userEvent.click(screen.getByRole('button', { name: /^Save/ }));   // nothing changed: no request
    expect(await heading('Review and finish')).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
  });

  it('the forward flow is unchanged: a done step reached directly still continues to the next one', async () => {
    current = profileDone();
    renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByRole('button', { name: /^Continue/ })).toBeInTheDocument();
    await userEvent.click(continueButton());
    expect(await heading('Memory')).toBeInTheDocument();
  });

  it('Back from Mode lands on the Overview, not on the read-only Account card', async () => {
    renderAt('/setup/mode');
    await heading('Choose a mode');
    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
    expect(screen.queryByRole('heading', { level: 1, name: 'Account' })).not.toBeInTheDocument();
  });
});

describe('navigation semantics', () => {
  it('a blocked step shows its reason, reads Next and writes nothing', async () => {
    current = withStep(makeState(), step('sources', {
      status: 'blocked', blocked_reason: 'Choose a mode first — the files this step fills in depend on it', read_only: true,
    }));
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(screen.getAllByRole('status').some((el) => /Choose a mode first/.test(el.textContent ?? ''))).toBe(true);
    const next = screen.getByRole('button', { name: /Next/ });
    await userEvent.click(next);
    expect(api.setupStep).not.toHaveBeenCalled();
    expect(await heading('Scheduled jobs')).toBeInTheDocument();
  });

  it('Skip for now records the skip and moves on; Undo skip undoes it', async () => {
    const skipped = withStep(makeState(), step('memory', { status: 'skipped' }));
    m(api.setupSkip).mockImplementation(async (_id: string, on: boolean) => (on ? skipped : makeState()));
    renderAt('/setup/memory');
    await heading('Memory');
    await userEvent.click(screen.getByRole('button', { name: 'Skip for now' }));
    expect(api.setupSkip).toHaveBeenCalledWith('memory', true);
    expect(await heading('Connect Telegram or Slack')).toBeInTheDocument();

    current = skipped;
    const nav = screen.getByRole('navigation', { name: 'Setup steps' });
    await userEvent.click(within(nav).getByRole('link', { name: /Memory/ }));
    await heading('Memory');
    await userEvent.click(await screen.findByRole('button', { name: 'Undo skip' }));
    expect(api.setupSkip).toHaveBeenCalledWith('memory', false);
  });

  it('a required step cannot be skipped', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.queryByRole('button', { name: 'Skip for now' })).not.toBeInTheDocument();
  });

  it('Back on a dirty form asks before leaving', async () => {
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.type(screen.getByLabelText('Your name'), ' B');
    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    const dialog = screen.getByRole('alertdialog', { name: 'Leave without saving?' });
    // Focus moves into the dialog, onto the safe answer.
    const keep = within(dialog).getByRole('button', { name: 'Keep editing' });
    await waitFor(() => expect(keep).toHaveFocus());
    await userEvent.click(keep);
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument();
    expect(screen.getByRole('heading', { level: 1, name: 'About you' })).toBeInTheDocument();
    // ... and back to the Back button that opened it.
    expect(screen.getByRole('button', { name: 'Back' })).toHaveFocus();
  });

  it('Escape in the leave dialog means Keep editing', async () => {
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.type(screen.getByLabelText('Your name'), ' B');
    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    const dialog = screen.getByRole('alertdialog', { name: 'Leave without saving?' });
    await waitFor(() => expect(within(dialog).getByRole('button', { name: 'Keep editing' })).toHaveFocus());
    await userEvent.keyboard('{Escape}');
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument();
    expect(screen.getByLabelText('Your name')).toHaveValue('Alice B');   // the edit is kept
    expect(screen.getByRole('button', { name: 'Back' })).toHaveFocus();
  });

  it('moves focus to the heading when the step changes', async () => {
    renderAt('/setup/memory');
    await heading('Memory');
    await userEvent.click(screen.getByRole('button', { name: 'Skip for now' }));
    const next = await heading('Connect Telegram or Slack');
    await waitFor(() => expect(next).toHaveFocus());
  });

  it('focuses the heading on the first mount too, once the state has loaded', async () => {
    // The claim lands here: the heading only exists after load() answers.
    renderAt('/setup/mode');
    const h1 = await heading('Choose a mode');
    await waitFor(() => expect(h1).toHaveFocus());
  });

  it('Enter in a single-line field submits the step', async () => {
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.type(screen.getByLabelText('Your name'), '{Enter}');
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', expect.any(Object)));
  });
});

describe('forms open on server values and send the right payload', () => {
  it('accepting the prefill still saves it: a pending profile sends the browser zone and 22:00–07:00', async () => {
    renderAt('/setup/profile');
    await heading('About you');
    const zone = browserTimeZone() || 'America/New_York';
    expect(screen.getByLabelText('Time zone')).toHaveValue(zone);
    expect(screen.getByRole('checkbox', { name: 'Quiet hours' })).toBeChecked();
    expect(screen.getByLabelText('Quiet hours start')).toHaveValue('22:00');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledTimes(1));
    expect(api.setupStep).toHaveBeenCalledWith('profile', expect.objectContaining({
      timezone: zone, quiet_enabled: true, quiet_start: '22:00', quiet_end: '07:00',
    }));
  });

  it('a pending profile without a server name starts from the signed-in person\'s name; theme pills are sentence case', async () => {
    current = withStep(makeState(), step('profile', {}, { name: null }));
    renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByLabelText('Your name')).toHaveValue('Alice');
    expect(screen.getByRole('radio', { name: 'System' })).toBeInTheDocument();
    expect(screen.getByRole('radio', { name: 'Light' })).toBeInTheDocument();
    expect(screen.getByRole('radio', { name: 'Dark' })).toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', expect.objectContaining({ name: 'Alice' })));
  });

  it('external mode never prefills a short-id label as the name', async () => {
    useHostedStore.setState({ mode: 'external' });
    useAuthStore.setState({
      viewer: { id: '11111111-2222-4333-8444-555555555555', kind: 'human', display_name: null, username: null },
      account: null,
    });
    current = withStep(makeExternalState(), step('profile', {}, { name: null, name_source: 'actor_header', display_name_editable: false }));
    renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByLabelText('Your name')).toHaveValue('');
  });

  it('a done profile sends only what changed', async () => {
    current = withStep(makeState(), step('profile', { status: 'done' }, {
      timezone: 'Europe/Berlin', timezone_is_default: false,
      quiet_start: '23:00', quiet_end: '06:30', quiet_is_default: false, language: 'English',
    }));
    renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByLabelText('Time zone')).toHaveValue('Europe/Berlin');
    const language = screen.getByLabelText('Response language');
    await userEvent.clear(language);
    await userEvent.type(language, 'Deutsch');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', { language: 'Deutsch' }));
  });

  it('a done profile with nothing changed sends no request and just advances', async () => {
    current = withStep(makeState(), step('profile', { status: 'done' }, {
      timezone: 'Europe/Berlin', timezone_is_default: false, quiet_is_default: false,
    }));
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.click(continueButton());
    expect(await heading('Memory')).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
  });

  it('quiet hours: turning them off hides the times and sends quiet_enabled: false without them', async () => {
    renderAt('/setup/profile');
    await heading('About you');
    const quiet = screen.getByRole('checkbox', { name: 'Quiet hours' });
    expect(quiet).toBeChecked();
    expect(quiet).toHaveAccessibleDescription('Nerve records these for the agent, which keeps non-urgent messages outside them.');
    expect(screen.getByLabelText('Quiet hours end')).toHaveValue('07:00');
    await userEvent.click(quiet);
    expect(screen.queryByLabelText('Quiet hours start')).not.toBeInTheDocument();
    expect(screen.queryByLabelText('Quiet hours end')).not.toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledTimes(1));
    const body = m(api.setupStep).mock.calls[0][1];
    expect(body).toMatchObject({ quiet_enabled: false });
    expect(body).not.toHaveProperty('quiet_start');
    expect(body).not.toHaveProperty('quiet_end');
  });

  it('quiet hours: a worker opens with them off and Continue records that; an older backend opens them on', async () => {
    current = makeWorkerState();
    const view = renderAt('/setup/profile');
    await heading('Operator');
    expect(screen.getByRole('checkbox', { name: 'Quiet hours' })).not.toBeChecked();
    expect(screen.queryByLabelText('Quiet hours start')).not.toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledTimes(1));
    const body = m(api.setupStep).mock.calls[0][1];
    expect(body).toMatchObject({ timezone: browserTimeZone() || 'America/New_York', quiet_enabled: false });
    expect(body).not.toHaveProperty('quiet_start');
    view.unmount();

    // No `quiet_enabled` and both times set: on, with the pending prefill, as before.
    useSetupStore.getState().reset();
    current = withStep(makeWorkerState(), step('profile', { title: 'Operator' }, {
      ...WORKER_PROFILE, quiet_enabled: undefined, quiet_start: '02:00', quiet_end: '08:00',
    }));
    renderAt('/setup/profile');
    await heading('Operator');
    expect(screen.getByRole('checkbox', { name: 'Quiet hours' })).toBeChecked();
    expect(screen.getByLabelText('Quiet hours start')).toHaveValue('22:00');
  });

  it('quiet hours: turning them on shows 22:00–07:00, checks the times, and sends the switch with both', async () => {
    current = makeWorkerState();
    renderAt('/setup/profile');
    await heading('Operator');
    await userEvent.click(screen.getByRole('checkbox', { name: 'Quiet hours' }));
    const start = screen.getByLabelText('Quiet hours start');
    expect(start).toHaveValue('22:00');
    expect(screen.getByLabelText('Quiet hours end')).toHaveValue('07:00');

    fireEvent.change(start, { target: { value: '' } });
    await userEvent.click(continueButton());
    await waitFor(() => expect(start).toHaveAccessibleDescription('Use 24-hour times such as 22:00.'));
    expect(api.setupStep).not.toHaveBeenCalled();

    fireEvent.change(start, { target: { value: '23:30' } });
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', expect.objectContaining({
      quiet_enabled: true, quiet_start: '23:30', quiet_end: '07:00',
    })));
  });

  it('quiet hours on a done profile: left as they are, nothing is sent; turned off, the switch goes alone', async () => {
    const done = (quiet: Record<string, unknown>) => withStep(makeState(), step('profile', { status: 'done' }, {
      timezone: 'Europe/Berlin', timezone_is_default: false, quiet_is_default: false, ...quiet,
    }));
    current = done({ quiet_start: '', quiet_end: '', quiet_enabled: false });
    const view = renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByRole('checkbox', { name: 'Quiet hours' })).not.toBeChecked();
    await userEvent.click(continueButton());
    expect(await heading('Memory')).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
    view.unmount();

    useSetupStore.getState().reset();
    current = done({ quiet_start: '23:00', quiet_end: '06:30', quiet_enabled: true });
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.click(screen.getByRole('checkbox', { name: 'Quiet hours' }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', { quiet_enabled: false }));
  });

  it('quiet hours on a done profile: one changed time sends the switch with both times', async () => {
    current = withStep(makeState(), step('profile', { status: 'done' }, {
      timezone: 'Europe/Berlin', timezone_is_default: false,
      quiet_start: '23:00', quiet_end: '06:30', quiet_enabled: true, quiet_is_default: false,
    }));
    renderAt('/setup/profile');
    await heading('About you');
    fireEvent.change(screen.getByLabelText('Quiet hours end'), { target: { value: '07:30' } });
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', {
      quiet_enabled: true, quiet_start: '23:00', quiet_end: '07:30',
    }));
  });

  it('automation: a pending step opens on what the file enables, flags an idle job, and always sends the full set', async () => {
    renderAt('/setup/automation');
    await heading('Scheduled jobs');
    // The file enables the inbox processor; no source is connected yet, so it
    // stays on (Continue must not silently switch it off) and wears "idle".
    expect(screen.getByRole('checkbox', { name: /Inbox processor/ })).toBeChecked();
    expect(screen.getByText('idle')).toBeInTheDocument();
    expect(screen.getByText(/stays idle until a source is connected \(Sources step\)/)).toBeInTheDocument();
    expect(screen.getByRole('checkbox', { name: /Task planner/ })).not.toBeChecked();
    // Off in this file by choice, not by the mode's default: no worker hint.
    expect(screen.queryByText(/Off for workers/)).not.toBeInTheDocument();
    expect(screen.getByText(/every 30 minutes \(America\/New_York\)/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('checkbox', { name: /Task planner/ }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('automation', { crons: ['inbox-processor', 'task-planner'] }));
  });

  it('a save refused with a field error moves focus to that field and announces the text', async () => {
    m(api.setupStep).mockRejectedValue(new ApiError(400, '{"detail": "Not a time zone name. Use an IANA name such as Europe/Berlin.", "field": "timezone"}'));
    renderAt('/setup/profile');
    await heading('About you');
    const zone = screen.getByLabelText('Time zone');
    await userEvent.clear(zone);
    await userEvent.type(zone, 'Mars/Olympus');
    await userEvent.click(continueButton());
    await waitFor(() => expect(zone).toHaveAttribute('aria-invalid', 'true'));
    await waitFor(() => expect(zone).toHaveFocus());
    expect(zone).toHaveAccessibleDescription(/Not a time zone name/);
    expect(screen.getByRole('alert')).toHaveTextContent('Not a time zone name');
    // Nothing was `disabled` while saving, so focus was never dropped on <body>.
    expect(continueButton()).toBeEnabled();
    expect(screen.getByRole('button', { name: 'Back' })).toBeEnabled();
  });

  it('choice cards are one tab stop, and the arrow keys move the choice and the focus', async () => {
    current = withStep(makeState({ mode: null }), step('mode', {}, { mode: null, templates_present: [] }));
    renderAt('/setup/mode');
    await heading('Choose a mode');
    const personal = screen.getByRole('radio', { name: /Personal assistant/ });
    const worker = screen.getByRole('radio', { name: /Worker/ });
    expect(personal).toHaveAttribute('tabindex', '0');
    expect(worker).toHaveAttribute('tabindex', '-1');
    personal.focus();
    await userEvent.keyboard('{ArrowDown}');
    expect(worker).toBeChecked();
    expect(worker).toHaveFocus();
    expect(worker).toHaveAttribute('tabindex', '0');
    expect(personal).toHaveAttribute('tabindex', '-1');
    await userEvent.keyboard('{ArrowUp}');
    expect(personal).toBeChecked();
    expect(personal).toHaveFocus();
    await userEvent.keyboard('{End}');
    expect(worker).toBeChecked();
  });

  it('the Mode step says what the onboarding is doing in words, never the session id', async () => {
    const chosen = (onboarding: 'pending' | 'running' | 'skipped', id: string | null) => makeState({
      mode: 'personal',
      steps: [
        step('claim', { status: 'done' }),
        step('mode', { status: 'done', read_only: true, read_only_reason: MODE_LOCK_REASON }, {
          mode: 'personal', onboarding, onboarding_session_id: id,
        }),
        step('provider', { status: 'done' }),
      ],
    });
    current = chosen('running', 'onboarding-1');
    const view = renderAt('/setup/mode');
    await heading('Choose a mode');
    const line = screen.getByText(/waits for you in its onboarding conversation/);
    expect(line).not.toHaveTextContent('onboarding-1');
    expect(within(line).getByRole('link', { name: 'Continue the conversation' }))
      .toHaveAttribute('href', '/chat/onboarding-1');
    view.unmount();

    for (const [status, text] of [
      ['pending', 'The onboarding conversation starts when you finish setup.'],
      ['skipped', 'Onboarding was skipped.'],
    ] as const) {
      useSetupStore.getState().reset();
      current = chosen(status, null);
      const again = renderAt('/setup/mode');
      await heading('Choose a mode');
      expect(await screen.findByText(text)).toBeInTheDocument();
      again.unmount();
    }

    useSetupStore.getState().reset();
    const running = chosen('running', 'onboarding-2');
    const mode = running.steps.find((x) => x.id === 'mode')!;
    current = withStep(running, { ...mode, detail: { ...mode.detail, onboarding_kind: 'autonomous' } });
    renderAt('/setup/mode');
    await heading('Choose a mode');
    const autonomous = await screen.findByText(/setting itself up from its task description/);
    expect(within(autonomous).getByRole('link', { name: 'Open the session' }))
      .toHaveAttribute('href', '/chat/onboarding-2');
  });

  it('automation: a done step opens on the file exactly', async () => {
    current = withStep(makeState(), step('automation', { status: 'done' }));
    renderAt('/setup/automation');
    await heading('Scheduled jobs');
    expect(screen.getByRole('checkbox', { name: /Inbox processor/ })).toBeChecked();
  });

  it('automation: a worker\'s task planner opens off and says onboarding decides; an older backend shows no hint', async () => {
    current = makeWorkerState();
    const view = renderAt('/setup/automation');
    await heading('Scheduled jobs');
    const planner = screen.getByRole('checkbox', { name: /Task planner/ });
    expect(planner).not.toBeChecked();
    expect(planner).toHaveAccessibleDescription(
      'Off for workers until onboarding decides. The onboarding conversation turns it on when this worker should plan through the approval loop.',
    );
    expect(screen.getByRole('checkbox', { name: /Skill reviser/ })).toBeChecked();
    expect(screen.getByRole('checkbox', { name: /Skill extractor/ })).toBeChecked();
    expect(screen.getAllByText(/Off for workers/)).toHaveLength(1);
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('automation', { crons: ['skill-reviser', 'skill-extractor'] }));
    view.unmount();

    // Without `default_enabled`, and `default` still true: the row renders as before.
    useSetupStore.getState().reset();
    const [reviser, extractor, planned] = WORKER_AUTOMATION.optional!;
    current = withStep(makeWorkerState(), step('automation', {}, {
      optional: [reviser, extractor, { ...planned, default: true, default_enabled: undefined }],
    }));
    renderAt('/setup/automation');
    await heading('Scheduled jobs');
    expect(screen.getByRole('checkbox', { name: /Task planner/ })).not.toBeChecked();
    expect(screen.queryByText(/Off for workers/)).not.toBeInTheDocument();
  });

  it('sources: "Turn all off" is a decision with all three booleans', async () => {
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(await screen.findByText(/Run gh auth login/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Turn all off' }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('sources', { github: false, gmail: false, telegram: false }));
  });

  it('sources: enabling a card whose tool failed preflight warns that it stays idle', async () => {
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    await screen.findByText(/Run gh auth login/);
    await userEvent.click(screen.getByRole('checkbox', { name: /GitHub/ }));
    expect(screen.getByText(/stays idle until the tool is set up/)).toBeInTheDocument();
  });

  it('sources: hosted GitHub needs no gh, says so, and does not warn when enabled', async () => {
    m(api.setupSourcesPreflight).mockResolvedValue(HOSTED_PREFLIGHT);
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(await screen.findByText(/gh is not needed on the server/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('checkbox', { name: /GitHub/ }));
    expect(screen.queryByText(/stays idle until the tool is set up/)).not.toBeInTheDocument();
    expect(screen.queryByText(/gh is installed and signed in/)).not.toBeInTheDocument();
  });

  it('agents: nothing is pre-checked, the footer line says what Continue writes, and [] is a decision', async () => {
    renderAt('/setup/agents');
    await heading('Connect coding agents');
    expect(await screen.findByText(/codex-cli 0\.40\.0/)).toBeInTheDocument();
    expect(screen.getByRole('checkbox', { name: /Codex/ })).not.toBeChecked();
    expect(screen.getByRole('checkbox', { name: /Claude Code/ })).not.toBeChecked();
    expect(screen.getByText(/not on PATH/)).toBeInTheDocument();
    expect(screen.getByText(/Nothing is written on this server/)).toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('agents', { agents: [], conflict_policy: 'backup' }));
  });

  it('agents: an existing config file gets the policy under its own row and the write line names it', async () => {
    m(api.setupAgentsDetect).mockResolvedValue({ agents: [
      { id: 'codex', label: 'Codex', installed: true, version: 'codex-cli 0.40.0', config_paths: ['~/.codex/config.toml'], config_exists: true, enabled: false },
      { id: 'claude-code', label: 'Claude Code', installed: true, version: '2.1.0', config_paths: ['~/.claude/settings.json'], config_exists: false, enabled: false },
    ] });
    renderAt('/setup/agents');
    await heading('Connect coding agents');
    await screen.findByText(/codex-cli 0\.40\.0/);
    expect(screen.queryByRole('radiogroup', { name: 'Conflict policy' })).not.toBeInTheDocument();

    await userEvent.click(screen.getByRole('checkbox', { name: /Claude Code/ }));
    expect(screen.getByText(/Will write ~\/\.claude\/settings\.json \(new file\)\./)).toBeInTheDocument();
    expect(screen.queryByRole('radiogroup', { name: 'Conflict policy' })).not.toBeInTheDocument();

    await userEvent.click(screen.getByRole('checkbox', { name: /Codex/ }));
    const row = screen.getByRole('checkbox', { name: /Codex/ }).closest('li')!;
    expect(within(row).getByRole('radiogroup', { name: 'Conflict policy' })).toBeInTheDocument();
    expect(screen.getByText(/Will write ~\/\.codex\/config\.toml; a backup of the existing file is kept\./)).toBeInTheDocument();
    await userEvent.click(within(row).getByRole('radio', { name: /Merge/ }));
    expect(screen.getByText(/the Nerve entry is added and the rest is left alone/)).toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('agents', { agents: ['claude-code', 'codex'], conflict_policy: 'merge' }));
  });

  it('memory: embeddings are the opening choice; declining them is a decision; a key is sent when chosen', async () => {
    renderAt('/setup/memory');
    await heading('Memory');
    expect(screen.getByRole('radio', { name: /Use embeddings/ })).toBeChecked();
    expect(screen.getByRole('radio', { name: /No embeddings/ })).not.toBeChecked();
    // Continue with the recommended choice but no key asks for one; nothing is sent.
    await userEvent.click(continueButton());
    expect(screen.getByText(/Paste an OpenAI key, or choose No embeddings\./)).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole('radio', { name: /No embeddings/ }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('memory', { openai_api_key: null, embeddings: false }));

    m(api.setupStep).mockClear();
    const nav = screen.getByRole('navigation', { name: 'Setup steps' });
    await userEvent.click(within(nav).getByRole('link', { name: /Memory/ }));
    await heading('Memory');
    await userEvent.click(screen.getByRole('radio', { name: /Use embeddings/ }));
    await userEvent.type(screen.getByLabelText('OpenAI API key'), 'sk-REPLACE');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('memory', { openai_api_key: 'sk-REPLACE' }));
  });

  it('mode is read-only once chosen, with the reason', async () => {
    renderAt('/setup/mode');
    await heading('Choose a mode');
    expect(screen.getByRole('radio', { name: /Personal assistant/ })).toBeDisabled();
    expect(screen.getByRole('radio', { name: /Personal assistant/ })).toBeChecked();
    expect(screen.queryByText('Recommended')).not.toBeInTheDocument();
    expect(screen.getByText(MODE_LOCK_REASON)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: /Next/ }));
    expect(api.setupStep).not.toHaveBeenCalled();
  });

  it('mode: Personal assistant is preselected and tagged, so Continue is live on arrival', async () => {
    current = withStep(makeState({ mode: null }), step('mode', {}, { mode: null, templates_present: [] }));
    renderAt('/setup/mode');
    await heading('Choose a mode');
    expect(screen.getByText(/You choose this once\./)).toBeInTheDocument();
    const personal = screen.getByRole('radio', { name: /Personal assistant/ });
    expect(personal).toBeChecked();
    expect(within(personal).getByText('Recommended')).toBeInTheDocument();
    expect(continueButton()).toBeEnabled();
    // The preselection is the opening value, not an edit: Back does not ask.
    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument();
    await waitFor(() => expect(screen.queryByRole('heading', { level: 1, name: 'Choose a mode' })).not.toBeInTheDocument());
  });

  it('automation: a job that jobs.yaml replaces shows its state and cannot be changed here', async () => {
    current = withStep(makeWorkerState(), step('automation', {}, {
      ...WORKER_AUTOMATION,
      optional: WORKER_AUTOMATION.optional!.map((job) => (
        job.id === 'task-planner' ? { ...job, enabled: true, overridden: true } : job
      )),
    }));
    renderAt('/setup/automation');
    await heading('Scheduled jobs');
    const planner = screen.getByRole('checkbox', { name: /Task planner/ });
    expect(planner).toBeChecked();
    expect(planner).toBeDisabled();
    expect(planner).toHaveAccessibleDescription('Set in jobs.yaml. Change it there, or ask the agent.');
  });

});

describe('a worker\'s work on the Mode step', () => {
  const RULES = 'Anything it must know or never do? (optional)';
  const byGroup = (group: string) => WORK_CATALOG.filter((item) => item.group === group);
  /** A fresh instance on the Mode step, with the server's catalog. */
  const fresh = (catalog: WorkCatalogItem[] = WORK_CATALOG) => withStep(
    makeState({ mode: null }),
    step('mode', {}, { mode: null, templates_present: [], work_catalog: catalog, work: NO_WORK }),
  );
  async function openWorker(catalog?: WorkCatalogItem[]) {
    current = fresh(catalog);
    renderAt('/setup/mode');
    await heading('Choose a mode');
    await userEvent.click(screen.getByRole('radio', { name: /Worker/ }));
  }
  const box = (name: string) => screen.getByRole('checkbox', { name });
  /** A worker past the Mode step whose detail carries `work` (or none: an older backend). */
  const workerWith = (work: WorkSelection | undefined) => {
    const base = makeWorkerState();
    const mode = base.steps.find((s) => s.id === 'mode')!;
    return withStep(base, { ...mode, detail: { ...mode.detail, work_catalog: WORK_CATALOG, work } as SetupModeDetail });
  };
  const modeRow = () => within(screen.getByRole('region', { name: 'Checklist' })).getByText('Worker').closest('li')!;

  it('lists the catalog in groups, code · operations · communication · knowledge, each item with its line', async () => {
    // The groups' order is the page's, not the order they arrive in.
    await openWorker([...byGroup('knowledge'), ...byGroup('communication'), ...byGroup('code'), ...byGroup('operations')]);
    const section = screen.getByRole('region', { name: 'What should it do?' });
    expect(within(section).getByText('Tick what applies; the conversation sorts out the details.')).toBeInTheDocument();
    expect(within(section).getAllByRole('heading', { level: 3 }).map((h) => h.textContent))
      .toEqual(['Code', 'Operations', 'Communication', 'Knowledge']);
    const code = within(section).getByRole('group', { name: 'Code' });
    expect(within(code).getAllByRole('checkbox')).toHaveLength(5);
    expect(within(code).getByRole('checkbox', { name: 'Review pull requests' }))
      .toHaveAccessibleDescription('Reads diffs, runs targeted checks, posts review comments.');
    expect(within(section).getByRole('group', { name: 'Knowledge' })).toHaveTextContent('Research and reports');
    expect(within(section).getByRole('group', { name: 'Communication' })).toHaveTextContent('Channel digests and answers');
    // The alerts item carries its connection note under the description; no other item has one.
    const operations = within(section).getByRole('group', { name: 'Operations' });
    expect(within(operations).getByRole('checkbox', { name: 'First response to alerts' })).toHaveAccessibleDescription(
      'Reads where alerts land, does the first investigation, posts findings, escalates by rule. '
      + 'Needs an alert source; a Slack channel is the first-class one today.',
    );
    expect(within(operations).getByText('Needs an alert source; a Slack channel is the first-class one today.')).toBeInTheDocument();
    expect(within(code).getByRole('checkbox', { name: 'Review pull requests' }))
      .not.toHaveAccessibleDescription(/Needs an alert source/);
    // Headings are text, not "select all" boxes; nothing is ticked on arrival.
    expect(screen.queryByRole('checkbox', { name: 'Code' })).not.toBeInTheDocument();
    expect(within(section).getAllByRole('checkbox').filter((c) => (c as HTMLInputElement).checked)).toHaveLength(0);
    expect(box('Custom…')).not.toBeChecked();
    expect(screen.queryByRole('textbox', { name: 'Other work' })).not.toBeInTheDocument();
    expect(screen.getByLabelText(RULES)).toHaveAttribute('placeholder', 'For example: never merge anything on its own.');
    expect(screen.queryByText(/Anything it should know/)).not.toBeInTheDocument();
  });

  it('an item without a `note` shows its description as the server wrote it, note and all', async () => {
    const note = 'Needs an alert source; a Slack channel is the first-class one today.';
    await openWorker(WORK_CATALOG.map((item) => {
      const plain: WorkCatalogItem = { ...item };
      delete plain.note;
      return plain.id === 'alert-response' ? { ...plain, description: `${plain.description} ${note}` } : plain;
    }));
    expect(box('First response to alerts')).toHaveAccessibleDescription(
      `Reads where alerts land, does the first investigation, posts findings, escalates by rule. ${note}`,
    );
    // Within the description, not again on a line of its own.
    expect(screen.queryByText(note)).not.toBeInTheDocument();
  });

  it('ticked items go to the server in catalog order, with the rules; unticking takes one out', async () => {
    await openWorker();
    await userEvent.click(box('Research and reports'));
    await userEvent.click(box('Triage issues'));
    await userEvent.click(box('Review pull requests'));
    expect(box('Triage issues')).toBeChecked();
    await userEvent.click(box('Triage issues'));
    expect(box('Triage issues')).not.toBeChecked();
    // The whole row is the hit area: its description ticks it too.
    await userEvent.click(screen.getByText('Failures on main, flaky tests, quarantines, perf regressions where benchmarks exist.'));
    expect(box('Keep CI healthy')).toBeChecked();
    // Space on a focused box, as a keyboard ticks it.
    box('Docs and release notes').focus();
    await userEvent.keyboard(' ');
    expect(box('Docs and release notes')).toBeChecked();
    await userEvent.type(screen.getByLabelText(RULES), '  Never merge anything on its own.  ');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('mode', {
      mode: 'worker',
      work: {
        items: ['review-prs', 'ci-health', 'research-reports', 'docs-release-notes'],
        custom: '',
        rules: 'Never merge anything on its own.',
      },
    }));
  });

  it('Custom… opens a field for other work; unticking clears and hides it; ticked, it needs words', async () => {
    await openWorker();
    await userEvent.click(box('Custom…'));
    const field = screen.getByRole('textbox', { name: 'Other work' });
    expect(field).toHaveAttribute('placeholder', 'Describe other work, in your own words');
    expect(field).toHaveFocus();
    await userEvent.type(field, 'Watch the nightly benchmark job in org/repo-a.');
    await userEvent.click(box('Custom…'));
    expect(screen.queryByRole('textbox', { name: 'Other work' })).not.toBeInTheDocument();
    await userEvent.click(box('Custom…'));
    expect(screen.getByRole('textbox', { name: 'Other work' })).toHaveValue('');

    await userEvent.click(continueButton());
    expect(screen.getByRole('textbox', { name: 'Other work' }))
      .toHaveAccessibleDescription('Untick Custom… or describe the other work.');
    expect(api.setupStep).not.toHaveBeenCalled();

    await userEvent.type(screen.getByRole('textbox', { name: 'Other work' }), '  Watch the nightly benchmark job in org/repo-a.  ');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('mode', {
      mode: 'worker', work: { items: [], custom: 'Watch the nightly benchmark job in org/repo-a.', rules: '' },
    }));
  });

  it('nothing ticked is an answer; the length caps are checked before anything is sent', async () => {
    await openWorker();
    await userEvent.click(box('Custom…'));
    fireEvent.change(screen.getByRole('textbox', { name: 'Other work' }), { target: { value: 'x'.repeat(4001) } });
    fireEvent.change(screen.getByLabelText(RULES), { target: { value: 'y'.repeat(2001) } });
    await userEvent.click(continueButton());
    expect(screen.getByRole('textbox', { name: 'Other work' })).toHaveAccessibleDescription('Keep this under 4000 characters.');
    expect(screen.getByLabelText(RULES)).toHaveAccessibleDescription('Keep this under 2000 characters.');
    // Focus lands on the first field to fix.
    expect(screen.getByRole('textbox', { name: 'Other work' })).toHaveFocus();
    expect(api.setupStep).not.toHaveBeenCalled();

    await userEvent.click(box('Custom…'));
    fireEvent.change(screen.getByLabelText(RULES), { target: { value: '' } });
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('mode', {
      mode: 'worker', work: { items: [], custom: '', rules: '' },
    }));
  });

  it('a refusal from the server lands beside the field it names', async () => {
    m(api.setupStep)
      .mockRejectedValueOnce(new ApiError(400, '{"detail": "Unknown work item: review-everything.", "field": "work.items"}'))
      .mockRejectedValueOnce(new ApiError(400, '{"detail": "Keep the rules under 2000 characters.", "field": "work.rules"}'));
    await openWorker();
    await userEvent.click(box('Review pull requests'));
    await userEvent.click(continueButton());
    const section = screen.getByRole('region', { name: 'What should it do?' });
    expect(await within(section).findByRole('alert')).toHaveTextContent('Unknown work item: review-everything.');

    await userEvent.type(screen.getByLabelText(RULES), 'Never merge.');
    await userEvent.click(continueButton());
    await waitFor(() => expect(screen.getByLabelText(RULES)).toHaveAccessibleDescription('Keep the rules under 2000 characters.'));
    expect(within(section).queryByRole('alert')).not.toBeInTheDocument();
    expect(screen.getByRole('heading', { level: 1, name: 'Choose a mode' })).toBeInTheDocument();
  });

  it('personal is unchanged: no catalog, no fields, and the mode alone is sent', async () => {
    current = fresh();
    renderAt('/setup/mode');
    await heading('Choose a mode');
    expect(screen.getByRole('radio', { name: /Personal assistant/ })).toBeChecked();
    expect(screen.queryByRole('region', { name: 'What should it do?' })).not.toBeInTheDocument();
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument();
    // Ticks made under Worker stay behind when the choice goes back to Personal.
    await userEvent.click(screen.getByRole('radio', { name: /Worker/ }));
    await userEvent.click(box('Review pull requests'));
    await userEvent.click(screen.getByRole('radio', { name: /Personal assistant/ }));
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('mode', { mode: 'personal' }));
  });

  it('the Review lists the work chosen, the other work and the rules under the Mode row', async () => {
    current = workerWith({
      items: ['triage-issues', 'review-prs'],
      custom: 'Watch the nightly benchmark job in org/repo-a.',
      rules: 'Never merge anything on its own.',
    });
    const view = renderAt('/setup/review');
    await heading('Review and finish');
    expect(modeRow()).toHaveTextContent('Work: Triage issues; Review pull requests');
    expect(modeRow()).toHaveTextContent('Also: Watch the nightly benchmark job in org/repo-a.');
    expect(modeRow()).toHaveTextContent('Must know or never do: Never merge anything on its own.');
    expect(modeRow()).not.toHaveTextContent('No work chosen yet');
    view.unmount();

    // Nothing chosen: the conversation asks. The rules still show.
    useSetupStore.getState().reset();
    current = workerWith({ items: [], custom: '', rules: 'Never merge anything on its own.' });
    const again = renderAt('/setup/review');
    await heading('Review and finish');
    expect(modeRow()).toHaveTextContent('No work chosen yet — the conversation will ask');
    expect(modeRow()).toHaveTextContent('Must know or never do: Never merge anything on its own.');
    expect(modeRow()).not.toHaveTextContent('Work:');
    expect(modeRow()).not.toHaveTextContent('Also:');
    again.unmount();

    // Other work alone is work chosen.
    useSetupStore.getState().reset();
    current = workerWith({ items: [], custom: 'Answer questions about org/repo-a.', rules: '' });
    const third = renderAt('/setup/review');
    await heading('Review and finish');
    expect(modeRow()).toHaveTextContent('Also: Answer questions about org/repo-a.');
    expect(modeRow()).not.toHaveTextContent('No work chosen yet');
    expect(modeRow()).not.toHaveTextContent('Must know');
    third.unmount();

    // An older backend sends no `work`: no lines, rather than a wrong "nothing chosen".
    useSetupStore.getState().reset();
    current = workerWith(undefined);
    const older = renderAt('/setup/review');
    await heading('Review and finish');
    expect(modeRow()).not.toHaveTextContent('No work chosen yet');
    older.unmount();

    // A personal install has no work lines.
    useSetupStore.getState().reset();
    current = decided();
    renderAt('/setup/review');
    await heading('Review and finish');
    const personal = within(screen.getByRole('region', { name: 'Checklist' })).getByText('Personal assistant').closest('li')!;
    expect(personal).not.toHaveTextContent('No work chosen yet');
    expect(personal).not.toHaveTextContent('Work:');
  });
});

describe('provider', () => {
  it('offers the host login card only when the server found one', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    await waitFor(() => expect(api.setupHostLogin).toHaveBeenCalled());
    expect(screen.queryByRole('radio', { name: /Claude Code login/ })).not.toBeInTheDocument();
    expect(screen.getByText('No Claude Code login was found on this server.')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Look again' })).toBeInTheDocument();

    m(api.setupHostLogin).mockResolvedValue({ available: true, kind: 'oauth', source: 'macOS Keychain (Claude Code)' });
    await userEvent.click(screen.getByRole('button', { name: 'Look again' }));
    expect(api.setupHostLogin).toHaveBeenLastCalledWith(true);
    expect(await screen.findByRole('radio', { name: /Claude Code login/ })).toHaveTextContent('macOS Keychain');
    expect(screen.getAllByRole('status').some((el) => /A Claude Code login was found \(macOS Keychain/.test(el.textContent ?? ''))).toBe(true);
    expect(screen.queryByText('No Claude Code login was found on this server.')).not.toBeInTheDocument();
  });

  it('a pending step stays after the first save and shows the picker with what the server applied', async () => {
    const saved = withStep(makeState(), step('provider', { status: 'done', etag: 'provider-etag-2', summary: 'Anthropic API key (…ab12) · claude-opus-5-5 · effort max' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'), model: 'claude-opus-5-5', effort: 'max',
    }));
    m(api.setupStep).mockImplementation(async () => { current = saved; return saved; });
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.queryByLabelText('Model')).not.toBeInTheDocument();   // nothing to pick before a credential
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'sk-ant-REPLACE');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { type: 'anthropic', anthropic_api_key: 'sk-ant-REPLACE' }));

    // Still here, saved, and the defaults are on screen rather than silent.
    expect(screen.getByRole('heading', { level: 1, name: 'Connect a model' })).toBeInTheDocument();
    expect(await screen.findByText(/Saved\. Pick the default model and effort/)).toBeInTheDocument();
    expect(await screen.findByLabelText('Model')).toHaveValue('claude-opus-5-5');
    expect(screen.getByRole('radio', { name: 'max' })).toBeChecked();
    expect(screen.getByText(/leave blank to keep/)).toHaveTextContent('…ab12');
    // The picker as it stands is the choice, and the choice is the cron model too.
    expect(screen.getByLabelText('Model')).toHaveAccessibleDescription(/Scheduled jobs run on this model too\./);

    // Change the effort: the next Continue sends that and the model on
    // screen — the preselected default counts as the pick — then advances.
    await userEvent.click(screen.getByRole('radio', { name: 'high' }));
    m(api.setupStep).mockClear();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { effort: 'high', model: 'claude-opus-5-5' }));
    expect(await heading('About you')).toBeInTheDocument();
    expect(screen.queryByText(/Saved\. Pick the default model/)).not.toBeInTheDocument();
  });

  it('tests live, shows the model picker after success and saves type, key and model', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'sk-ant-REPLACE');
    await userEvent.click(screen.getByRole('button', { name: 'Test connection' }));
    expect(api.setupProviderTest).toHaveBeenCalledWith({ type: 'anthropic', anthropic_api_key: 'sk-ant-REPLACE' });
    expect(await screen.findByText('claude-haiku answered')).toBeInTheDocument();
    await waitFor(() => expect(api.setupModels).toHaveBeenCalled());
    const model = await screen.findByLabelText('Model');
    await userEvent.selectOptions(model, 'claude-fable-5-1');
    expect(screen.getByText(/The newest generation/)).toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', {
      type: 'anthropic', anthropic_api_key: 'sk-ant-REPLACE', model: 'claude-fable-5-1',
    }));
  });

  it('a live test then Continue sends the preselected model with the credential', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'sk-ant-REPLACE');
    await userEvent.click(screen.getByRole('button', { name: 'Test connection' }));
    const model = await screen.findByLabelText('Model');
    expect(model).toHaveAccessibleDescription(/Scheduled jobs run on this model too\./);
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', {
      type: 'anthropic', anthropic_api_key: 'sk-ant-REPLACE', model: 'claude-opus-5-5',
    }));
  });

  it('Bedrock after a live test sends no model: the one on screen is the Anthropic catalogue\'s, the server applies the region\'s ids', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.click(screen.getByRole('radio', { name: /AWS Bedrock/ }));
    await userEvent.click(screen.getByRole('button', { name: 'Test connection' }));
    await screen.findByLabelText('Model');
    m(api.setupStep).mockClear();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { type: 'bedrock', aws_region: 'us-east-1' }));
  });

  it('a "Saved" notice does not outlive the wizard: coming back later confirms nothing', async () => {
    const saved = withStep(makeState(), step('provider', { status: 'done', etag: 'provider-etag-2' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'), model: 'claude-opus-5-5', effort: 'max',
      cron_model: 'claude-haiku-4-5-20251001',
    }));
    m(api.setupStep).mockImplementation(async () => { current = saved; return saved; });
    const first = renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'sk-ant-REPLACE');
    await userEvent.click(continueButton());
    expect(await screen.findByText(/Saved\. Pick the default model and effort/)).toBeInTheDocument();

    first.unmount();   // off to the chat page, no Continue
    m(api.setupStep).mockClear();
    renderAt('/setup/provider');
    await heading('Connect a model');
    await screen.findByLabelText('Model');
    expect(screen.queryByText(/Saved\. Pick the default model and effort/)).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole('radio', { name: 'high' }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { effort: 'high' }));
  });

  it('lists every model the API returns, marks the configured one recommended, and explains Fable', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'), model: 'claude-opus-5-5', effort: 'high',
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    const model = await screen.findByLabelText('Model');
    const names = within(model).getAllByRole('option').map((o) => o.textContent ?? '')
      .filter((name) => !name.startsWith('Server default'));
    expect(names).toEqual(['Claude Opus 5.5 · recommended', 'Claude Fable 5.1', 'Claude Sonnet 5.5', 'Claude Haiku 5.5']);
    expect(model).toHaveAccessibleDescription(/Most capable of the classic line/);
    // Nerve's default and the instance's model agree, so nothing is said about it.
    expect(model).not.toHaveAccessibleDescription(/Nerve's default/);
    // A done step visited later: the cron model set by hand is named, and
    // only a different pick would move scheduled jobs.
    expect(model).toHaveAccessibleDescription(
      /Scheduled jobs run on claude-sonnet-4-6; choosing a different model here moves them to it\./,
    );
    await userEvent.selectOptions(model, 'claude-fable-5-1');
    // The family guidance, then the line that the pick is the cron model too.
    expect(model).toHaveAccessibleDescription(
      'The newest generation; strongest on long, open-ended work. Scheduled jobs run on this model too.',
    );
  });

  it('says which model is Nerve\'s default when the instance was set to another', async () => {
    m(api.setupModels).mockResolvedValue({
      ...MODELS,
      models: MODELS.models.map((x) => ({ ...x, recommended: x.id === 'claude-sonnet-5-5' })),
      current: { model: 'claude-sonnet-5-5', effort: 'high' },
    });
    current = withStep(makeState(), step('provider', { status: 'done' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'), model: 'claude-sonnet-5-5', effort: 'high',
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    const model = await screen.findByLabelText('Model');
    expect(model).toHaveAccessibleDescription(/Nerve's default is Claude Opus 5\.5; this instance is set to Claude Sonnet 5\.5\./);
    expect(screen.getByRole('option', { name: 'Claude Sonnet 5.5 · recommended' })).toBeInTheDocument();
    expect(screen.getByRole('option', { name: 'Claude Opus 5.5' })).toBeInTheDocument();
  });

  it('reports a precise failure from the server-side test', async () => {
    m(api.setupProviderTest).mockResolvedValue({
      ok: false, checked: 'api', code: 'invalid_key',
      detail: 'Anthropic rejected this key (401 authentication_error).',
      hint: 'Keys start with sk-ant-. Check for a missing last character or a revoked key.', latency_ms: 640,
    });
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'sk-ant-REPLACE');
    await userEvent.click(screen.getByRole('button', { name: 'Test connection' }));
    expect(await screen.findByText(/Anthropic rejected this key/)).toBeInTheDocument();
    expect(screen.getByText(/missing last character/)).toBeInTheDocument();
    expect(screen.queryByLabelText('Model')).not.toBeInTheDocument();
  });

  it('"Save anyway" after a key that does not look right', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'not-a-key');
    await userEvent.click(continueButton());
    expect(screen.getByText(/does not look like an Anthropic API key/)).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole('button', { name: /Save anyway/ }));
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { type: 'anthropic', anthropic_api_key: 'not-a-key' }));
  });

  it('renders a configured secret as its last four, never a value, and Replace opens an empty field', async () => {
    current = withStep(makeState(), step('provider', { status: 'done', summary: 'Anthropic API key (…ab12)' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'),
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.getByText(/leave blank to keep/)).toHaveTextContent('…ab12');
    expect(screen.queryByLabelText('Anthropic API key', { selector: 'input' })).not.toBeInTheDocument();
    expect(document.body.textContent).not.toContain('sk-ant');
    expect(screen.getByRole('link', { name: 'Finish now' })).toHaveAttribute('href', '/setup/review');
    await userEvent.click(screen.getByRole('button', { name: 'Replace' }));
    const input = screen.getByLabelText('Anthropic API key', { selector: 'input' });
    expect(input).toHaveValue('');
    expect(input).toHaveAttribute('type', 'password');
  });

  it('a credential from the environment is read-only; the model picker is not', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, { credential: 'environment' }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.getByText(/Configured by your operator \(environment\)\./)).toHaveTextContent(/Change it where the server process gets its environment/);
    // No way to type or replace a key: the cards, the key field, Replace,
    // Remove and Test are all absent, so a PUT can never carry a credential.
    expect(screen.queryByRole('radiogroup', { name: 'Model provider' })).not.toBeInTheDocument();
    expect(screen.queryByLabelText(/API key|subscription token/)).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^(Replace|Remove|Test connection)$/ })).not.toBeInTheDocument();
    // The model and effort are still this instance's to choose.
    expect(await screen.findByLabelText('Model')).toBeEnabled();
    await userEvent.click(screen.getByRole('radio', { name: 'medium' }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { effort: 'medium' }));
  });

  it('a model and an effort the operator names are not offered: the credential save carries neither and goes on', async () => {
    const managed = { model_managed: true, effort_managed: true, model: 'claude-opus-5-5', effort: 'max' };
    current = withStep(makeState(), step('provider', {}, managed));
    const saved = withStep(makeState(), step('provider', { status: 'done', etag: 'provider-etag-2' }, {
      ...managed, credential: 'api_key', anthropic_api_key: on('ab12'),
    }));
    m(api.setupStep).mockImplementation(async () => { current = saved; return saved; });
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.getByText('This instance runs claude-opus-5-5 at effort max. Your operator provides the default, so it is not chosen here.')).toBeInTheDocument();
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'sk-ant-REPLACE');
    // A live test brings no picker either: a pick would be written over the operator's default.
    await userEvent.click(screen.getByRole('button', { name: 'Test connection' }));
    expect(await screen.findByText('claude-haiku answered')).toBeInTheDocument();
    expect(screen.queryByLabelText('Model')).not.toBeInTheDocument();
    expect(screen.queryByRole('radio', { name: 'max' })).not.toBeInTheDocument();
    expect(api.setupModels).not.toHaveBeenCalled();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { type: 'anthropic', anthropic_api_key: 'sk-ant-REPLACE' }));
    // Nothing to pick afterwards, so the save goes on to the next step.
    expect(await heading('About you')).toBeInTheDocument();
    expect(screen.queryByText(/Saved\. Pick the default model/)).not.toBeInTheDocument();
    expect(api.setupStep).toHaveBeenCalledTimes(1);
  });

  it('with the model named by the operator, the effort is still this instance\'s to choose', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, { credential: 'environment', model_managed: true }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.getByText('This instance runs claude-opus-5-5. Your operator provides the default, so it is not chosen here.')).toBeInTheDocument();
    expect(await screen.findByRole('radio', { name: 'high' })).toBeChecked();
    expect(screen.queryByLabelText('Model')).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole('radio', { name: 'medium' }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { effort: 'medium' }));
  });

  it('with the effort named by the operator, the model is still this instance\'s to choose', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, { credential: 'environment', effort_managed: true }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.getByText('This instance runs at effort high. Your operator provides the default, so it is not chosen here.')).toBeInTheDocument();
    expect(screen.queryByRole('radio', { name: 'high' })).not.toBeInTheDocument();
    await userEvent.selectOptions(await screen.findByLabelText('Model'), 'claude-fable-5-1');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { model: 'claude-fable-5-1' }));
  });

  it('after a failed live test, Continue warns and relabels before it saves the key unverified', async () => {
    m(api.setupProviderTest).mockResolvedValue({
      ok: false, checked: 'api', code: 'invalid_key',
      detail: 'Anthropic rejected this key (401 authentication_error).', hint: null, latency_ms: 640,
    });
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'sk-ant-REPLACE');
    await userEvent.click(screen.getByRole('button', { name: 'Test connection' }));
    await screen.findByText(/Anthropic rejected this key/);

    await userEvent.click(continueButton());
    expect(api.setupStep).not.toHaveBeenCalled();
    expect(screen.getByText(/would be saved unverified/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Save anyway/ })).toBeInTheDocument();

    // Editing the key withdraws the warning (it was about the old value) …
    await userEvent.type(screen.getByLabelText('Anthropic API key'), 'X');
    expect(screen.queryByText(/would be saved unverified/)).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: /^Continue/ })).toBeInTheDocument();

    // … and a key that failed again needs the second press to be saved.
    await userEvent.click(screen.getByRole('button', { name: 'Test connection' }));
    await waitFor(() => expect(api.setupProviderTest).toHaveBeenCalledTimes(2));
    await userEvent.click(continueButton());
    expect(api.setupStep).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole('button', { name: /Save anyway/ }));
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { type: 'anthropic', anthropic_api_key: 'sk-ant-REPLACEX' }));
  });

  it('says the login could not be read — not that there is none — when the server could not consult the Keychain', async () => {
    m(api.setupHostLogin).mockResolvedValue({
      available: false, kind: null, source: null, lookup: 'unreadable',
      reason: 'The Keychain is not readable from a background process. On the server, nerve init --terminal runs the same detection interactively; or paste an API key here.',
    });
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(await screen.findByText('No Claude Code login could be read on this server.')).toBeInTheDocument();
    expect(screen.getByText(/nerve init --terminal runs the same detection/)).toBeInTheDocument();
    expect(screen.queryByText(/was found on this server/)).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Look again' })).toBeInTheDocument();
  });

  it('a done step opens compact: the cards wait behind Replace, Remove follows Test, effort is one tab stop', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'), model: 'claude-sonnet-4-6', effort: 'high',
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.queryByRole('radiogroup', { name: 'Model provider' })).not.toBeInTheDocument();
    expect(screen.queryByText(/No Claude Code login/)).not.toBeInTheDocument();
    expect(screen.getByText(/leave blank to keep/)).toHaveTextContent('…ab12');
    const test = screen.getByRole('button', { name: 'Test connection' });
    const remove = screen.getByRole('button', { name: 'Remove' });
    expect(test.compareDocumentPosition(remove) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    await screen.findByLabelText('Model');
    const pills = screen.getAllByRole('radio', { name: /^(max|xhigh|high|medium|low)$/ });
    expect(pills.filter((p) => p.getAttribute('tabindex') === '0')).toHaveLength(1);
    const high = screen.getByRole('radio', { name: 'high' });
    expect(high).toHaveAttribute('tabindex', '0');
    high.focus();
    await userEvent.keyboard('{ArrowRight}');
    expect(screen.getByRole('radio', { name: 'medium' })).toBeChecked();
    expect(screen.getByRole('radio', { name: 'medium' })).toHaveFocus();

    // Replace reveals the chooser, with the key field open and empty.
    await userEvent.click(screen.getByRole('button', { name: 'Replace' }));
    expect(screen.getByRole('radiogroup', { name: 'Model provider' })).toBeInTheDocument();
    expect(screen.getByLabelText('Anthropic API key', { selector: 'input' })).toHaveValue('');
  });

  it('Remove on a done step is confirmed by the note and sent as null on Continue', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'),
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.click(screen.getByRole('button', { name: 'Remove' }));
    expect(screen.getByText('Will be removed when you continue.')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Remove' })).not.toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { type: 'anthropic', anthropic_api_key: null }));
  });

  it('warns when the only credential is a subscription token, and names where background jobs get a key', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, {
      type: 'oauth', credential: 'oauth_token', claude_oauth_token: on('9z8y'), warning: 'oauth_background_jobs',
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    const warning = screen.getByText(/Chat works, but memory, titles and scheduled jobs cannot use it/);
    expect(warning).toHaveTextContent('Replace the token with an Anthropic API key on this step');
    expect(warning).toHaveTextContent("set ANTHROPIC_API_KEY in the server's environment");
    // The Memory step only takes an OpenAI key, so it is never named as the way.
    expect(warning).not.toHaveTextContent(/Memory step/);
    expect(within(warning).getByText('ANTHROPIC_API_KEY').tagName).toBe('CODE');
  });

  it('the subscription card says where background jobs get a key, never the Memory step', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    await userEvent.click(screen.getByRole('radio', { name: /Claude subscription/ }));
    const notice = screen.getByText(/Memory, titles and scheduled jobs cannot use a subscription token/);
    expect(notice).toHaveTextContent('choose Anthropic API key above instead');
    expect(notice).toHaveTextContent("set ANTHROPIC_API_KEY in the server's environment");
    expect(notice).toHaveTextContent('set up the proxy with nerve init --terminal');
    expect(notice).not.toHaveTextContent(/Memory step/);
    expect(notice.textContent).not.toContain('`');
  });
});

describe('channels', () => {
  const configured = (extra: Record<string, unknown> = {}) => withStep(makeState(), step('channels', { status: 'done' }, {
    telegram: {
      enabled: true, bot_token: on('Xw9z'), bot_username: 'example_assistant_bot', live: false, start_error: null,
      dm_policy: 'pairing', allowed_users_count: 0, pairing_available: false,
      pairing_unavailable_reason: 'The bot starts with this token after the restart at the end of setup.',
      ...extra,
    },
    slack: CHANNELS.slack,
  }));
  /** The Telegram card; both cards have a "Bot token" field. */
  const telegramCard = () => within(screen.getByRole('region', { name: 'Telegram' }));

  it('shows the unavailable notice and takes a manual user id', async () => {
    current = configured();
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    expect(screen.getByText(/after the restart at the end of setup/)).toBeInTheDocument();
    expect(screen.getByText(/@example_assistant_bot/)).toBeInTheDocument();
    await userEvent.type(screen.getByLabelText(/numeric Telegram user id/), '123456789');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('channels', { telegram: { allowed_users_add: [123456789] } }));
  });

  it('offers in-wizard pairing when the bot is live', async () => {
    current = configured({ live: true, pairing_available: true, pairing_unavailable_reason: null });
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    await userEvent.click(await screen.findByRole('button', { name: 'Get pairing code' }));
    expect(await screen.findByLabelText('Pairing code')).toHaveTextContent('483920');
    expect(screen.getByRole('link', { name: /Open @example_assistant_bot in Telegram/ }))
      .toHaveAttribute('href', 'https://t.me/example_assistant_bot');
    expect(screen.getByText(/Waiting for your message/)).toBeInTheDocument();
  });

  it('shows a start error from the last boot above the token', async () => {
    current = configured({ start_error: 'InvalidToken: The token <token> was rejected by the server.' });
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    expect(screen.getByText(/could not start with the saved token/)).toHaveTextContent('Replace the token and restart.');
  });

  it('lands a 400 with field bot_token under the token field', async () => {
    m(api.setupStep).mockRejectedValue(new ApiError(400, '{"detail": "Telegram rejected this token: unauthorized", "field": "bot_token"}'));
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    const token = telegramCard().getByLabelText('Bot token');
    await userEvent.type(token, `123456:${'A'.repeat(35)}`);
    await userEvent.click(continueButton());
    await waitFor(() => expect(token).toHaveAttribute('aria-invalid', 'true'));
    expect(token).toHaveAccessibleDescription(/Telegram rejected this token/);
    expect(screen.getByRole('heading', { level: 1, name: 'Connect Telegram or Slack' })).toBeInTheDocument();
  });

  it('refuses a malformed token before asking the server', async () => {
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    await userEvent.type(telegramCard().getByLabelText('Bot token'), 'nope');
    await userEvent.click(continueButton());
    expect(telegramCard().getByLabelText('Bot token')).toHaveAccessibleDescription(/does not look like a bot token/);
    expect(api.setupStep).not.toHaveBeenCalled();
  });

  it('tests a token and names the bot', async () => {
    m(api.setupTelegramTest).mockResolvedValue({ ok: true, bot_username: 'example_assistant_bot', detail: null });
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    await userEvent.type(telegramCard().getByLabelText('Bot token'), `123456:${'A'.repeat(35)}`);
    await userEvent.click(screen.getByRole('button', { name: 'Test token' }));
    expect(await screen.findByText(/Token works: @example_assistant_bot/)).toBeInTheDocument();
  });

  it('Continue with nothing entered is the "no channels" decision: it skips and moves on', async () => {
    const skipped = withStep(makeState(), step('channels', { status: 'skipped' }));
    m(api.setupSkip).mockImplementation(async () => { current = skipped; return skipped; });
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    expect(screen.queryByRole('button', { name: 'Skip for now' })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: /Continue without channels/ }));
    expect(api.setupSkip).toHaveBeenCalledWith('channels', true);
    expect(api.setupStep).not.toHaveBeenCalled();
    expect(await heading('Choose what Nerve reads')).toBeInTheDocument();
  });

  it('typing a token turns the primary back into Continue and brings Skip back', async () => {
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    expect(screen.getByRole('button', { name: 'Continue without channels' })).toBeInTheDocument();
    await userEvent.type(telegramCard().getByLabelText('Bot token'), '123');
    expect(screen.getByRole('button', { name: 'Continue' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Skip for now' })).toBeInTheDocument();
  });

  it('keeps Slack behind a disclosure and lands a Slack rejection under the Slack token, not Telegram', async () => {
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    expect(screen.queryByRole('region', { name: 'Slack' })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: /Also connect Slack \(advanced\)/ }));
    const slackCard = within(screen.getByRole('region', { name: 'Slack' }));
    await userEvent.type(slackCard.getByLabelText('Bot token'), 'xoxb-REPLACE');
    await userEvent.type(slackCard.getByLabelText('App-level token'), 'xapp-REPLACE');
    // The server names Slack's field `bot_token` too.
    m(api.setupStep).mockRejectedValue(new ApiError(400, '{"detail": "Slack rejected the bot token (invalid_auth).", "field": "bot_token"}'));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('channels', {
      slack: { bot_token: 'xoxb-REPLACE', app_token: 'xapp-REPLACE', enabled: true },
    }));
    const slackToken = slackCard.getByLabelText('Bot token');
    await waitFor(() => expect(slackToken).toHaveAttribute('aria-invalid', 'true'));
    expect(slackToken).toHaveAccessibleDescription(/Slack rejected the bot token/);
    expect(telegramCard().getByLabelText('Bot token')).not.toHaveAttribute('aria-invalid');
  });

  it('opens Slack by itself when a Slack token is already configured', async () => {
    current = withStep(makeState(), step('channels', { status: 'done' }, {
      telegram: CHANNELS.telegram,
      slack: { ...CHANNELS.slack, enabled: true, bot_token: on('abcd'), app_token: on('efgh') },
    }));
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    expect(screen.getByRole('region', { name: 'Slack' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Also connect Slack/ })).not.toBeInTheDocument();
  });

  it('shows Slack as managed by the gateway in hosted channel mode, with its status and only the switch', async () => {
    const hosted = (gateway: { streams: number; connected: boolean; last_event_at: string | null } | null) => withStep(makeState(), step('channels', { status: 'done' }, {
      telegram: CHANNELS.telegram,
      slack: {
        enabled: true, mode: 'hosted', bot_token: on('abcd', 'gateway'), app_token: on('efgh', 'gateway'),
        allow_users: [], allow_direct_messages: true, allow_channels: [], gateway,
      },
    }));
    current = hosted({ streams: 2, connected: true, last_event_at: '2026-10-10T09:12:03Z' });
    const view = renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    let slackCard = within(screen.getByRole('region', { name: 'Slack' }));
    // The gateway's stream count is its internal detail; the line names the state and what can be changed.
    const gatewayLine = slackCard.getByText(/Managed by your organisation's channel gateway · connected/);
    expect(gatewayLine).toHaveTextContent('You can only turn Slack on or off here.');
    expect(gatewayLine).not.toHaveTextContent('stream');
    expect(slackCard.queryByLabelText('Bot token')).not.toBeInTheDocument();
    expect(slackCard.queryByLabelText('App-level token')).not.toBeInTheDocument();
    expect(slackCard.queryByRole('button', { name: /Test Slack/ })).not.toBeInTheDocument();
    expect(slackCard.getByRole('checkbox', { name: 'Slack enabled' })).toBeChecked();
    view.unmount();

    useSetupStore.getState().reset();
    current = hosted({ streams: 0, connected: false, last_event_at: null });
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    slackCard = within(screen.getByRole('region', { name: 'Slack' }));
    expect(slackCard.getByText(/channel gateway · waiting for the gateway/)).toBeInTheDocument();
  });
});

describe('pre-configured connections', () => {
  it('a provider credential from a configuration repository is managed: no Replace, Remove or Test; the picker still is', async () => {
    current = withStep(makeState(), step('provider', { status: 'done' }, {
      credential: 'api_key', credential_source: 'config-repo', anthropic_api_key: on('ab12', 'config-repo'),
      model: 'claude-opus-5-5', effort: 'high',
    }));
    renderAt('/setup/provider');
    await heading('Connect a model');
    expect(screen.getByText(/Managed from the configuration repository\./)).toHaveTextContent(/Change it in the repository/);
    expect(screen.queryByRole('radiogroup', { name: 'Model provider' })).not.toBeInTheDocument();
    expect(screen.queryByLabelText(/API key|subscription token/)).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^(Replace|Remove|Test connection)$/ })).not.toBeInTheDocument();
    expect(document.body.textContent).not.toContain('leave blank to keep');
    expect(await screen.findByLabelText('Model')).toBeEnabled();
    await userEvent.click(screen.getByRole('radio', { name: 'low' }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { effort: 'low' }));
  });

  it('a Telegram bot token from the environment is managed; the Ready screen says where it came from', async () => {
    const channels = withStep(makeState({ finished: true, steps_left: 0 }), step('channels', { status: 'done' }, {
      telegram: {
        ...CHANNELS.telegram, enabled: true, bot_token: on('Xw9z', 'environment'), bot_username: 'example_assistant_bot',
        live: true, allowed_users_count: 1,
      },
      slack: CHANNELS.slack,
    }));
    current = channels;
    const view = renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    const card = within(screen.getByRole('region', { name: 'Telegram' }));
    expect(card.getByText(/Configured by your operator \(environment\)/)).toHaveTextContent('…Xw9z');
    expect(card.getByText(/Change it where the server process gets its environment/)).toBeInTheDocument();
    expect(card.queryByRole('button', { name: /^(Replace|Remove|Test token)$/ })).not.toBeInTheDocument();
    expect(card.queryByText(/BotFather/)).not.toBeInTheDocument();
    expect(card.queryByLabelText('Bot token', { selector: 'input' })).not.toBeInTheDocument();
    view.unmount();

    render(<MemoryRouter><ReadyScreen state={channels} /></MemoryRouter>);
    expect(screen.getByRole('list', { name: 'Summary' })).toHaveTextContent('Telegram: @example_assistant_bot · from the environment');
  });

  it('an OpenAI key from the environment fixes the memory choice and Continue sends nothing', async () => {
    current = withStep(makeState(), step('memory', { status: 'done' }, { openai_api_key: on('ab12', 'environment'), embeddings_chosen: true }));
    renderAt('/setup/memory');
    await heading('Memory');
    expect(screen.getByRole('radio', { name: /Use embeddings/ })).toBeChecked();
    expect(screen.getByRole('radio', { name: /No embeddings/ })).toBeDisabled();
    expect(screen.getByText(/Configured by your operator \(environment\)/)).toHaveTextContent('…ab12');
    expect(screen.queryByRole('button', { name: /^(Replace|Remove|Test key)$/ })).not.toBeInTheDocument();
    await userEvent.click(continueButton());
    expect(await heading('Connect Telegram or Slack')).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
  });

  it('a key in memory.embed_api_key fixes the memory choice and Continue sends nothing', async () => {
    current = withStep(makeState(), step('memory', { status: 'done' }, {
      embeddings_chosen: true, embed_key_set: true, embed_base_url: 'https://gw.example.com/v1',
    }));
    renderAt('/setup/memory');
    await heading('Memory');
    expect(screen.getByRole('radio', { name: /Use embeddings/ })).toBeChecked();
    expect(screen.getByRole('radio', { name: /No embeddings/ })).toBeDisabled();
    expect(screen.getByText(/Embeddings use the key in memory\.embed_api_key/)).toHaveTextContent('through https://gw.example.com/v1');
    expect(screen.queryByLabelText('OpenAI API key')).not.toBeInTheDocument();
    await userEvent.click(continueButton());
    expect(await heading('Connect Telegram or Slack')).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
  });

  it('memory kept in Loom has nothing to choose, and Continue sends nothing', async () => {
    current = withStep(makeState(), step('memory', { status: 'done', summary: 'Kept in Loom' }, { backend: 'loom' }));
    renderAt('/setup/memory');
    await heading('Memory');
    expect(screen.getByText(/Memory on this server is kept in Loom/)).toBeInTheDocument();
    expect(screen.queryByRole('radio', { name: /Use embeddings/ })).not.toBeInTheDocument();
    expect(screen.queryByLabelText('OpenAI API key')).not.toBeInTheDocument();
    await userEvent.click(continueButton());
    expect(await heading('Connect Telegram or Slack')).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
  });

  it('sources the operator provided render as managed lines, not fields', async () => {
    current = withStep(makeState(), step('sources', { status: 'done' }, {
      github: { enabled: true, source: 'environment' },
      gmail: { enabled: true, accounts: ['alice@example.com'], source: 'config-repo' },
      telegram: {
        enabled: true, api_id: on('4567', 'environment'), api_hash: on('ab12', 'environment'),
        session: { present: true, authorized: true, user: ALICE },
      },
    }));
    m(api.setupTelegramSession).mockResolvedValue(SESSION_IN);
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(screen.getByText('Token: configured by your operator (environment)')).toBeInTheDocument();
    expect(screen.getByText('Accounts: managed from the configuration repository')).toBeInTheDocument();
    expect(screen.getByText('alice@example.com')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Remove alice@example.com/ })).not.toBeInTheDocument();
    expect(screen.queryByLabelText('Gmail addresses')).not.toBeInTheDocument();
    const tg = within(screen.getByRole('region', { name: 'Telegram sync' }));
    expect(tg.getAllByText(/Configured by your operator \(environment\)/)).toHaveLength(2);
    expect(tg.queryByRole('textbox')).not.toBeInTheDocument();
    expect(tg.getByText('Signed in as @alice_example')).toBeInTheDocument();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('sources', { github: true, gmail: true, telegram: true }));
  });

  it('steps with a connection the operator provided stay in the list while the server lets the person change them', async () => {
    current = makeState({
      steps: makeState().steps.map((s) => (
        s.id === 'memory' ? step('memory', { status: 'done' }, { openai_api_key: on('ab12', 'environment') })
          : s.id === 'channels' ? step('channels', { status: 'done' }, { telegram: CHANNELS.telegram, slack: { ...CHANNELS.slack, mode: 'hosted', enabled: true } })
            : s.id === 'sources' ? githubHeld()
              : s
      )),
    });
    renderAt('/setup');
    await heading(/^Welcome, /);
    const rows = within(screen.getByRole('list', { name: 'Steps' }));
    for (const [title, path] of [['Memory', '/setup/memory'], ['Channels', '/setup/channels'], ['Sources', '/setup/sources']]) {
      const row = rows.getByRole('link', { name: title }).closest('li')!;
      expect(within(row).getByRole('link', { name: 'Change' })).toHaveAttribute('href', path);
    }
    expect(screen.queryByRole('region', { name: 'Your operator has configured' })).not.toBeInTheDocument();
  });

  it('a GitHub switch the operator holds shows the source with no switch, and the save leaves it out', async () => {
    m(api.setupSourcesPreflight).mockResolvedValue(HOSTED_PREFLIGHT);
    current = withStep(makeState(), githubHeld());
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(screen.getByText(GITHUB_HELD)).toBeInTheDocument();
    const card = within(screen.getByRole('region', { name: 'GitHub' }));
    expect(card.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(card.getByText('On · managed by the channel gateway')).toBeInTheDocument();
    expect(await card.findByText(/once a GitHub credential is connected to it/)).toBeInTheDocument();
    // Gmail and Telegram are still on offer, and the save carries them alone.
    expect(screen.getByRole('checkbox', { name: /Gmail/ })).toBeEnabled();
    // GitHub stays on, so the button names the sources it does switch off.
    expect(screen.queryByRole('button', { name: 'Turn all off' })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Turn Gmail and Telegram off' }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('sources', { gmail: false, telegram: false }));
  });

  it('a GitHub the operator switched off has no card, is said once, and the step stays the person\'s', async () => {
    m(api.setupSourcesPreflight).mockResolvedValue(HOSTED_PREFLIGHT);
    // "None of these" answered earlier: done, with Gmail and Telegram still on offer.
    current = withStep(makeState(), githubHeld({ summary: 'None' }, {
      github: { enabled: false, source: null, managed: true }, unavailable_reason: GITHUB_HELD_OFF,
    }));
    const view = renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(screen.getAllByText(GITHUB_HELD_OFF)).toHaveLength(1);
    expect(screen.queryByRole('region', { name: 'GitHub' })).not.toBeInTheDocument();
    expect(screen.queryByText('On · managed by the channel gateway')).not.toBeInTheDocument();
    expect(screen.getByRole('checkbox', { name: /Gmail/ })).toBeEnabled();
    expect(screen.getByRole('checkbox', { name: /Telegram — your own messages/ })).toBeEnabled();
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('sources', { gmail: false, telegram: false }));
    view.unmount();

    // The person can still change the step, so the Overview lists it as theirs.
    useSetupStore.getState().reset();
    renderAt('/setup');
    await heading(/^Welcome, /);
    expect(within(screen.getByRole('list', { name: 'Steps' })).getByRole('link', { name: 'Sources' })).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Your operator has configured' })).not.toBeInTheDocument();
  });

  it('a save refused for a GitHub switch the operator took over meanwhile says so and keeps the other choices', async () => {
    const gmail = { enabled: true, accounts: ['alice@example.com'], source: 'file' as const };
    // Opened before the operator held the switch, so GitHub is still on offer here.
    current = withStep(makeState(), step('sources', { status: 'done' }, { github: { enabled: true, source: null }, gmail }));
    m(api.setupStep).mockImplementationOnce(async () => {
      // The re-read after the refusal finds the switch held, and the step changed.
      current = withStep(makeState(), githubHeld({ etag: 'sources-etag-2' }, { gmail }));
      throw new ApiError(409, JSON.stringify({ detail: GITHUB_HELD, field: 'github' }));
    });
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    await userEvent.click(screen.getByRole('checkbox', { name: /Gmail/ }));
    await userEvent.click(screen.getByRole('checkbox', { name: /Telegram — your own messages/ }));
    await userEvent.type(screen.getByLabelText('API id'), '1234567');
    await userEvent.type(screen.getByLabelText('API hash'), 'abcdef0123456789abcdef0123456789');
    await userEvent.click(continueButton());
    const credentials = { telegram_api_id: 1234567, telegram_api_hash: 'abcdef0123456789abcdef0123456789' };
    expect(api.setupStep).toHaveBeenCalledWith('sources', { github: true, gmail: false, telegram: true, ...credentials });
    // The form now shows the switch as the operator's, and the refusal is said
    // once: in place of the step's reason, which is the same sentence.
    const card = within(await screen.findByRole('region', { name: 'GitHub' }));
    await waitFor(() => expect(card.queryByRole('checkbox')).not.toBeInTheDocument());
    expect(screen.getByRole('alert')).toHaveTextContent(GITHUB_HELD);
    expect(screen.getAllByText(GITHUB_HELD)).toHaveLength(1);
    // What the person chose for the other sources is still there, and the
    // next Continue saves it without the switch.
    expect(screen.getByRole('checkbox', { name: /Gmail/ })).not.toBeChecked();
    expect(screen.getByRole('checkbox', { name: /Telegram — your own messages/ })).toBeChecked();
    expect(screen.getByLabelText('API id')).toHaveValue('1234567');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenLastCalledWith('sources', { gmail: false, telegram: true, ...credentials }));
  });
});

describe('telegram message sync sign-in', () => {
  const NOBODY: TelegramSyncSessionSummary = { present: false, authorized: false, user: null };
  const withCredentials = (session: TelegramSyncSessionSummary = NOBODY) =>
    withStep(makeState(), step('sources', { status: 'done' }, {
      telegram: { enabled: true, api_id: on('4567'), api_hash: on('ab12'), session },
    }));
  const telegramCard = () => within(screen.getByRole('region', { name: 'Telegram sync' }));

  it('asks for the credentials to be saved first, and names the terminal fallback', async () => {
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    await userEvent.click(screen.getByRole('checkbox', { name: /Telegram — your own messages/ }));
    expect(screen.getByText(/Reads the chats of your own Telegram account/)).toBeInTheDocument();
    expect(screen.getByText('Save the API credentials first (Continue), then sign in.')).toBeInTheDocument();
    expect(screen.getByText('nerve setup-telegram')).toBeInTheDocument();
    expect(screen.queryByLabelText('Phone number')).not.toBeInTheDocument();
    expect(api.setupTelegramSession).not.toHaveBeenCalled();
  });

  it('signs in: phone, code, the two-step password, then "Signed in as @name" with Sign out', async () => {
    current = withCredentials();
    m(api.setupTelegramSessionStart).mockResolvedValue({ pending: 'code', phone_masked: '+1••••••89', expires_in: 600 });
    m(api.setupTelegramSessionCode).mockResolvedValue({ ...SESSION_OUT, pending: 'password' });
    m(api.setupTelegramSessionPassword).mockResolvedValue(SESSION_IN);
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    const reads = m(api.setupState).mock.calls.length;
    const phone = await screen.findByLabelText('Phone number');
    await userEvent.type(phone, '+15550100');
    await userEvent.click(screen.getByRole('button', { name: 'Send code' }));
    expect(api.setupTelegramSessionStart).toHaveBeenCalledWith({ phone: '+15550100' });
    expect(await screen.findByText(/Telegram sent a code to \+1••••••89/)).toHaveTextContent('valid for 10 minutes');

    // Enter in the code field acts on the panel, not on the step's form.
    await userEvent.type(screen.getByLabelText('Code'), '12345{Enter}');
    expect(api.setupTelegramSessionCode).toHaveBeenCalledWith({ code: '12345' });
    expect(api.setupStep).not.toHaveBeenCalled();

    const password = await screen.findByLabelText('Two-step verification password');
    expect(password).toHaveAttribute('type', 'password');
    expect(screen.getByText(/This account has two-step verification/)).toBeInTheDocument();
    await userEvent.type(password, 'correct horse');
    await userEvent.click(screen.getByRole('button', { name: 'Sign in' }));
    expect(api.setupTelegramSessionPassword).toHaveBeenCalledWith({ password: 'correct horse' });
    expect(await screen.findByText('Signed in as @alice_example')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Sign out' })).toBeInTheDocument();
    expect(screen.queryByLabelText('Phone number')).not.toBeInTheDocument();
    // The checklist is re-read so its summary and the Ready screen agree.
    await waitFor(() => expect(m(api.setupState).mock.calls.length).toBeGreaterThan(reads));
    expect(document.body.textContent).not.toContain('correct horse');
  });

  it('lands a refused phone or code under its field, and says how long Telegram asks to wait', async () => {
    current = withCredentials();
    m(api.setupTelegramSessionStart)
      .mockRejectedValueOnce(new ApiError(400, '{"detail": "That is not a phone number Telegram knows.", "field": "phone"}'))
      .mockRejectedValueOnce(new ApiError(429, '{"detail": "Too many attempts.", "retry_after": 42}'))
      .mockResolvedValue({ pending: 'code', phone_masked: '+1••••••89', expires_in: 600 });
    m(api.setupTelegramSessionCode).mockRejectedValue(new ApiError(400, '{"detail": "The code is wrong or has expired.", "field": "code"}'));
    m(api.setupTelegramSessionCancel).mockResolvedValue(SESSION_OUT);
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    const phone = await screen.findByLabelText('Phone number');
    // Empty: named under the field, no request.
    await userEvent.click(screen.getByRole('button', { name: 'Send code' }));
    expect(phone).toHaveAccessibleDescription(/Enter the phone number of your Telegram account/);
    expect(api.setupTelegramSessionStart).not.toHaveBeenCalled();

    await userEvent.type(phone, '12');
    await userEvent.click(screen.getByRole('button', { name: 'Send code' }));
    await waitFor(() => expect(phone).toHaveAttribute('aria-invalid', 'true'));
    expect(phone).toHaveAccessibleDescription(/not a phone number Telegram knows/);

    await userEvent.click(screen.getByRole('button', { name: 'Send code' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Telegram asks you to wait 42 seconds.');

    await userEvent.click(screen.getByRole('button', { name: 'Send code' }));
    const code = await screen.findByLabelText('Code');
    await userEvent.type(code, '00000');
    await userEvent.click(screen.getByRole('button', { name: 'Sign in' }));
    await waitFor(() => expect(code).toHaveAttribute('aria-invalid', 'true'));
    expect(code).toHaveAccessibleDescription(/wrong or has expired/);

    // Start over drops the pending login on the server and returns to the phone.
    await userEvent.click(screen.getByRole('button', { name: 'Start over' }));
    expect(api.setupTelegramSessionCancel).toHaveBeenCalled();
    expect(await screen.findByLabelText('Phone number')).toBeInTheDocument();
  });

  it('shows who is signed in from the checklist before the check answers; Sign out returns to the phone', async () => {
    current = withCredentials({ present: true, authorized: true, user: ALICE });
    m(api.setupTelegramSession).mockResolvedValue(SESSION_IN);
    m(api.setupTelegramSessionLogout).mockResolvedValue(SESSION_OUT);
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(telegramCard().getByText('Signed in as @alice_example')).toBeInTheDocument();
    await waitFor(() => expect(api.setupTelegramSession).toHaveBeenCalled());
    await userEvent.click(screen.getByRole('button', { name: 'Sign out' }));
    expect(api.setupTelegramSessionLogout).toHaveBeenCalled();
    expect(await screen.findByLabelText('Phone number')).toBeInTheDocument();
    expect(screen.queryByText(/Signed in as/)).not.toBeInTheDocument();
  });

  it('says when the running sync holds the session, and Check again re-reads it', async () => {
    current = withCredentials();
    m(api.setupTelegramSession)
      .mockResolvedValueOnce({ ...SESSION_OUT, session_present: true, authorized: null, reason: 'busy' })
      .mockResolvedValue(SESSION_IN);
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(await screen.findByText(/The sync is using the session right now/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Check again' }));
    expect(await screen.findByText('Signed in as @alice_example')).toBeInTheDocument();
  });

  it('says when Telegram could not be reached, by the probe and by a sign-in step, without losing the way forward', async () => {
    current = withCredentials();
    m(api.setupTelegramSession)
      .mockResolvedValueOnce({ ...SESSION_OUT, authorized: null, reason: 'unreachable' })
      .mockResolvedValue(SESSION_OUT);
    m(api.setupTelegramSessionStart)
      .mockRejectedValueOnce(new ApiError(502, '{"detail": "The server could not reach Telegram; nothing was changed. Try again."}'))
      .mockResolvedValue({ pending: 'code', phone_masked: '+1••••••89', expires_in: 600 });
    m(api.setupTelegramSessionCode).mockRejectedValue(new ApiError(409, '{"detail": "The code has expired. Start over to get a new one."}'));
    m(api.setupTelegramSessionCancel).mockResolvedValue(SESSION_OUT);
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(await screen.findByText(/The server could not reach Telegram, so the session could not be checked/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Check again' }));
    await waitFor(() => expect(screen.queryByText(/could not be checked/)).not.toBeInTheDocument());

    // A 502 from a sign-in step is a plain sentence, not a field error; the phone stays as typed.
    const phone = await screen.findByLabelText('Phone number');
    await userEvent.type(phone, '+15550100');
    await userEvent.click(screen.getByRole('button', { name: 'Send code' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The server could not reach Telegram; nothing was changed. Try again.');
    expect(phone).not.toHaveAttribute('aria-invalid');
    expect(phone).toHaveValue('+15550100');

    // A 409 (expired code) is a plain sentence too, and Start over is right there.
    await userEvent.click(screen.getByRole('button', { name: 'Send code' }));
    await userEvent.type(await screen.findByLabelText('Code'), '12345');
    await userEvent.click(screen.getByRole('button', { name: 'Sign in' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The code has expired. Start over to get a new one.');
    await userEvent.click(screen.getByRole('button', { name: 'Start over' }));
    expect(await screen.findByLabelText('Phone number')).toBeInTheDocument();
  });

  it('saving new credentials stays on the step, announces the sign-in panel and focuses it; the next Continue moves on', async () => {
    const saved = withStep(makeState(), step('sources', { status: 'done', etag: 'sources-etag-2' }, {
      telegram: { enabled: true, api_id: on('4567'), api_hash: on('ab12'), session: { present: false, authorized: false, user: null } },
    }));
    m(api.setupStep).mockImplementation(async () => { current = saved; return saved; });
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    await userEvent.click(screen.getByRole('checkbox', { name: /Telegram — your own messages/ }));
    await userEvent.type(screen.getByLabelText('API id'), '1234567');
    await userEvent.type(screen.getByLabelText('API hash'), 'abcdef0123456789abcdef0123456789');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('sources', {
      github: false, gmail: false, telegram: true, telegram_api_id: 1234567, telegram_api_hash: 'abcdef0123456789abcdef0123456789',
    }));
    expect(screen.getByRole('heading', { level: 1, name: 'Choose what Nerve reads' })).toBeInTheDocument();
    expect(await screen.findByText('Saved. Sign in to your Telegram account below, then Continue.')).toBeInTheDocument();
    const panelHeading = await screen.findByRole('heading', { level: 3, name: 'Sign in to your Telegram account' });
    await waitFor(() => expect(panelHeading).toHaveFocus());
    expect(await screen.findByLabelText('Phone number')).toBeInTheDocument();

    m(api.setupStep).mockClear();
    await userEvent.click(continueButton());
    expect(await heading('Scheduled jobs')).toBeInTheDocument();
  });

  it('the ready screen lists an unsigned Telegram sync with a way back to the step', () => {
    const sync = (session: TelegramSyncSessionSummary, overrides: Partial<SetupStep> = {}) =>
      withStep(makeState({ finished: true, steps_left: 0 }), step('sources', { status: 'done', ...overrides }, {
        telegram: { enabled: true, api_id: on('4567'), api_hash: on('ab12'), session },
      }));
    const view = render(<MemoryRouter><ReadyScreen state={sync({ present: false, authorized: false, user: null })} /></MemoryRouter>);
    const summary = screen.getByRole('list', { name: 'Summary' });
    expect(summary).toHaveTextContent('Telegram message sync: not signed in');
    expect(within(summary).getByRole('link', { name: 'Sign in' })).toHaveAttribute('href', '/setup/sources');
    // The line above the summary does not claim that everything is in effect.
    expect(screen.getByText('Setup is complete.')).toBeInTheDocument();
    expect(screen.queryByText(/in effect/)).not.toBeInTheDocument();
    view.unmount();

    const signedIn = render(<MemoryRouter><ReadyScreen state={sync({ present: true, authorized: true, user: ALICE })} /></MemoryRouter>);
    expect(screen.queryByText(/not signed in/)).not.toBeInTheDocument();
    signedIn.unmount();

    // A Sources step that the operator configured is not on the setup page:
    // the line stays, with no link to the step.
    const operators = sync(
      { present: false, authorized: false, user: null },
      { read_only: true, read_only_reason: 'Configuration is managed from the config repository on this instance.' },
    );
    render(<MemoryRouter><ReadyScreen state={operators} /></MemoryRouter>);
    const lockedSummary = screen.getByRole('list', { name: 'Summary' });
    expect(lockedSummary).toHaveTextContent('Telegram message sync: not signed in');
    expect(within(lockedSummary).queryByRole('link', { name: 'Sign in' })).not.toBeInTheDocument();
  });
});

describe('remount only when persisted values change', () => {
  it('a reload on visibilitychange after a Test keeps typed input', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    const input = screen.getByLabelText('Anthropic API key');
    await userEvent.type(input, 'sk-ant-REPLACE-TYPED');
    const calls = m(api.setupState).mock.calls.length;

    // Same etag, new volatile detail: the form stays mounted.
    current = withStep(makeState(), step('provider', {}, { last_test: { ok: true, checked_at: '2026-10-10T09:12:03Z' } }));
    act(() => { document.dispatchEvent(new Event('visibilitychange')); });
    await waitFor(() => expect(m(api.setupState).mock.calls.length).toBeGreaterThan(calls));
    await waitFor(() => expect(useSetupStore.getState().state?.steps.find((s) => s.id === 'provider')?.detail).toMatchObject({ last_test: { ok: true } }));
    expect(screen.getByLabelText('Anthropic API key')).toHaveValue('sk-ant-REPLACE-TYPED');

    // A changed etag (somebody else saved) remounts with fresh hydration.
    current = withStep(makeState(), step('provider', { etag: 'provider-etag-2' }, { model: 'claude-fable-5-1' }));
    act(() => { document.dispatchEvent(new Event('visibilitychange')); });
    await waitFor(() => expect(screen.getByLabelText('Anthropic API key')).toHaveValue(''));
  });
});

describe('lockdown', () => {
  const LOCK = 'Configuration is managed from the config repository on this instance; changes arrive by PR and sync.';

  function lockedState() {
    const blocked = (id: Parameters<typeof step>[0]) => step(id, {
      status: 'blocked', read_only: true, blocked_reason: `${LOCK} Configure this step from the config repository.`,
    });
    return makeState({
      lockdown: true, writable: false, read_only_reason: LOCK, steps_left: 1,
      steps: [
        step('claim', { status: 'done' }),
        step('mode', { status: 'done', read_only: true, read_only_reason: MODE_LOCK_REASON }),
        blocked('provider'),
        step('profile', {}, { writable_fields: ['name'] }),
        blocked('memory'), blocked('channels'), blocked('sources'), blocked('automation'), blocked('agents'),
      ],
    });
  }

  it('leaves the locked steps out, keeps the notice on the overview, and counts what is left', async () => {
    current = lockedState();
    const view = renderAt('/setup');
    await heading(/^Welcome, /);
    expect(screen.getAllByRole('status').some((el) => el.textContent?.includes(LOCK))).toBe(true);
    // Nothing on the page can complete a locked step, so the page does not show it.
    const nav = within(screen.getByRole('navigation', { name: 'Setup steps' }));
    expect(nav.getAllByRole('link').map((link) => link.textContent)).toEqual([
      expect.stringMatching(/^Account/), expect.stringMatching(/^Mode/), expect.stringMatching(/^About you/), 'Review',
    ]);
    expect(nav.queryByText('Blocked')).not.toBeInTheDocument();
    const rows = within(screen.getByRole('list', { name: 'Steps' }));
    expect(rows.getAllByRole('listitem')).toHaveLength(3);
    expect(screen.queryByText(/Configure this step from the config repository/)).not.toBeInTheDocument();
    expect(screen.getByText('2 of 3 steps done')).toBeInTheDocument();
    view.unmount();

    // A link to a locked step lands on the Overview.
    useSetupStore.getState().reset();
    renderAt('/setup/provider');
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
    expect(screen.queryByRole('heading', { level: 1, name: 'Connect a model' })).not.toBeInTheDocument();
  });

  it('lists a step that arrived from the config repository under "Your operator has configured"', async () => {
    current = withStep(lockedState(), step('provider', {
      status: 'done', read_only: true, read_only_reason: LOCK, summary: 'Anthropic API key · claude-opus-5-5 · effort high',
    }));
    renderAt('/setup');
    await heading(/^Welcome, /);
    const section = within(screen.getByRole('region', { name: 'Your operator has configured' }));
    expect(section.getByText('Model')).toBeInTheDocument();
    expect(section.getByText('Anthropic API key · claude-opus-5-5 · effort high')).toBeInTheDocument();
    expect(section.queryByRole('link')).not.toBeInTheDocument();
    expect(within(screen.getByRole('list', { name: 'Steps' })).queryByText('Model')).not.toBeInTheDocument();
    expect(within(screen.getByRole('navigation', { name: 'Setup steps' })).queryByText('Model')).not.toBeInTheDocument();
    expect(screen.getByText('2 of 3 steps done')).toBeInTheDocument();
  });

  it('does not count a locked step that waits for Mode', async () => {
    // The server keeps the Mode reason but marks the step `lockdown`.
    current = withStep(lockedState(), step('profile', {
      status: 'blocked', blocked_kind: 'lockdown', read_only: true, blocked_reason: WAITS_FOR_MODE,
    }));
    renderAt('/setup');
    await heading(/^Welcome, /);
    expect(screen.getByText('2 of 2 steps done')).toBeInTheDocument();
  });

  it('local lockdown: only the name is editable on the profile and Continue sends just that', async () => {
    current = lockedState();
    renderAt('/setup/profile');
    await heading('About you');
    expect(screen.getByLabelText('Your name')).toBeEnabled();
    expect(screen.getByLabelText('Time zone')).toBeDisabled();
    await userEvent.clear(screen.getByLabelText('Your name'));
    await userEvent.type(screen.getByLabelText('Your name'), 'Alice B');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('profile', { name: 'Alice B' }));
  });
});

describe('instances that keep no credentials on disk', () => {
  const CLOSED = 'This instance does not store credentials entered here. Connections are provided by the operator of this deployment.';
  const closed = (id: Parameters<typeof step>[0]) => step(id, {
    status: 'blocked', blocked_kind: 'policy', blocked_reason: CLOSED, read_only: true, read_only_reason: CLOSED,
  });

  /** Nothing provided yet: Model, About you and Automation still to do; the four storing steps closed. */
  function keylessState(overrides: Partial<SetupState> = {}) {
    return makeState({
      local_secrets: false, steps_left: 3,
      steps: [
        step('claim', { status: 'done' }),
        step('mode', { status: 'done', read_only: true, read_only_reason: MODE_LOCK_REASON }),
        step('provider'),
        step('profile'),
        closed('memory'), closed('channels'), closed('sources'),
        step('automation'),
        closed('agents'),
      ],
      ...overrides,
    });
  }

  it('the overview, the rail and the review leave out the steps this instance closed', async () => {
    current = keylessState();
    const view = renderAt('/setup');
    await heading(/^Welcome, /);
    const rows = within(screen.getByRole('list', { name: 'Steps' }));
    const nav = within(screen.getByRole('navigation', { name: 'Setup steps' }));
    for (const title of ['Memory', 'Channels', 'Sources', 'Agents']) {
      expect(rows.queryByRole('link', { name: title })).not.toBeInTheDocument();
      expect(nav.queryByRole('link', { name: new RegExp(`^${title}`) })).not.toBeInTheDocument();
    }
    expect(rows.getByRole('link', { name: 'Model' }).closest('li')).toHaveTextContent('To do');
    expect(screen.queryByText(CLOSED)).not.toBeInTheDocument();
    expect(screen.queryByText(/Not available/)).not.toBeInTheDocument();
    // Nothing was configured either: the steps are closed, not the operator's.
    expect(screen.queryByRole('region', { name: 'Your operator has configured' })).not.toBeInTheDocument();
    view.unmount();

    useSetupStore.getState().reset();
    renderAt('/setup/review');
    await heading('Review and finish');
    const checklist = within(screen.getByRole('region', { name: 'Checklist' }));
    expect(checklist.getAllByRole('listitem')).toHaveLength(5);
    expect(checklist.queryByText('Memory')).not.toBeInTheDocument();
    expect(within(screen.getByRole('list', { name: 'Still to do' })).getAllByRole('listitem')).toHaveLength(3);
  });

  it('the overview counts only the steps that apply here', async () => {
    current = keylessState();
    const view = renderAt('/setup');
    await heading(/^Welcome, /);
    // Account and Mode, of Account, Mode, Model, About you and Automation.
    expect(screen.getByText('2 of 5 steps done')).toBeInTheDocument();
    view.unmount();

    // Finished: the count is whole, and the closed steps are still not shown.
    useSetupStore.getState().reset();
    current = keylessState({
      finished: true, steps_left: 0,
      steps: keylessState().steps.map((s) => (s.status === 'blocked' ? s : step(s.id, { status: 'done' }))),
    });
    renderAt('/setup');
    await heading('Everything is set up');
    expect(screen.getByText('5 of 5 steps done')).toBeInTheDocument();
    expect(within(screen.getByRole('list', { name: 'Steps' })).getAllByRole('listitem')).toHaveLength(5);
  });

  it('a link to a closed step lands on the overview, and Continue passes over the closed steps', async () => {
    current = keylessState();
    const view = renderAt('/setup/memory');
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
    expect(screen.queryByRole('radiogroup', { name: 'Memory recall' })).not.toBeInTheDocument();
    view.unmount();

    useSetupStore.getState().reset();
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.click(continueButton());
    // About you → Automation: Memory, Channels and Sources are closed.
    expect(await heading('Scheduled jobs')).toBeInTheDocument();
  });

  it('the model step offers Bedrock and says why a key cannot be entered', async () => {
    current = keylessState();
    renderAt('/setup/provider');
    await heading('Connect a model');
    // Scoped to the form: the rail beside it repeats the sentence for every closed step.
    const form = within(screen.getByRole('form', { name: 'Connect a model' }));
    expect(form.getAllByRole('status').some((el) => el.textContent === CLOSED)).toBe(true);
    const cards = within(screen.getByRole('radiogroup', { name: 'Model provider' }));
    expect(cards.getAllByRole('radio')).toHaveLength(1);
    expect(cards.getByRole('radio', { name: /AWS Bedrock/ })).toBeChecked();
    expect(screen.queryByLabelText(/API key|subscription token/)).not.toBeInTheDocument();
    expect(screen.getByLabelText('AWS region')).toHaveValue('us-east-1');
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('provider', { type: 'bedrock', aws_region: 'us-east-1' }));
  });

  it('a credential from the environment reads as managed and the picker stays open', async () => {
    current = keylessState({
      steps: keylessState().steps.map((s) => (
        s.id === 'provider' ? step('provider', { status: 'done' }, { credential: 'environment', credential_source: 'environment', anthropic_api_key: on('', 'environment') }) : s
      )),
    });
    renderAt('/setup/provider');
    await heading('Connect a model');
    const form = within(screen.getByRole('form', { name: 'Connect a model' }));
    expect(form.getByText(/Configured by your operator \(environment\)\./)).toBeInTheDocument();
    // The managed line already says who provides the key; the sentence is not repeated under it.
    expect(form.queryByText(CLOSED)).not.toBeInTheDocument();
    expect(screen.queryByRole('radiogroup', { name: 'Model provider' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^(Replace|Remove)$/ })).not.toBeInTheDocument();
    expect(await screen.findByLabelText('Model')).toBeEnabled();
  });

  it('Slack through a channel gateway keeps its switch and nothing else', async () => {
    const hosted = step('channels', { status: 'done', summary: 'Slack managed by the channel gateway · connected' }, {
      telegram: CHANNELS.telegram,
      slack: { ...CHANNELS.slack, mode: 'hosted', enabled: true, bot_token: on('', 'gateway'), app_token: on('', 'gateway'), gateway: { streams: 1, connected: true, last_event_at: null } },
    });
    current = keylessState({ steps: keylessState().steps.map((s) => (s.id === 'channels' ? hosted : s)) });
    renderAt('/setup/channels');
    await heading('Connect Telegram or Slack');
    expect(screen.getAllByRole('status').some((el) => el.textContent === CLOSED)).toBe(true);
    expect(screen.queryByRole('region', { name: 'Telegram' })).not.toBeInTheDocument();
    expect(screen.queryByLabelText('Bot token')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Also connect Slack/ })).not.toBeInTheDocument();
    const toggle = screen.getByLabelText('Slack enabled');
    expect(toggle).toBeEnabled();
    await userEvent.click(toggle);
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('channels', { slack: { enabled: false } }));
  });

  it('a bot token the operator provided puts Channels under "Your operator has configured"', async () => {
    // Done and read-only: nothing on the step can change it.
    const provided = step('channels', {
      status: 'done', read_only: true, read_only_reason: CLOSED, summary: 'Telegram @example_bot · 1 paired',
    }, {
      telegram: {
        ...CHANNELS.telegram, enabled: true, bot_token: on('', 'environment'), bot_username: 'example_bot', live: true,
        pairing_available: false, pairing_unavailable_reason: CLOSED,
      },
    });
    current = keylessState({ steps: keylessState().steps.map((s) => (s.id === 'channels' ? provided : s)) });
    const view = renderAt('/setup');
    await heading(/^Welcome, /);
    const section = within(screen.getByRole('region', { name: 'Your operator has configured' }));
    expect(section.getAllByRole('listitem')).toHaveLength(1);
    expect(section.getByText('Channels')).toBeInTheDocument();
    expect(section.getByText('Telegram @example_bot · 1 paired')).toBeInTheDocument();
    expect(section.queryByRole('link', { name: 'Change' })).not.toBeInTheDocument();
    expect(within(screen.getByRole('list', { name: 'Steps' })).queryByText('Channels')).not.toBeInTheDocument();
    expect(within(screen.getByRole('navigation', { name: 'Setup steps' })).queryByText('Channels')).not.toBeInTheDocument();
    // The count is of the person's own steps.
    expect(screen.getByText('2 of 5 steps done')).toBeInTheDocument();
    view.unmount();

    useSetupStore.getState().reset();
    renderAt('/setup/channels');
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
  });

  const GITHUB_ONLY = 'GitHub is provided by the operator of this deployment; Gmail and Telegram are not available on this instance.';
  /** The Sources step as the server sends it when the operator's GitHub token comes from the environment. */
  const githubOnly = (overrides: Partial<SetupStep> = {}, detail: Partial<SetupSourcesDetail> = {}) => step('sources', overrides, {
    github: { enabled: false, source: 'environment' }, available: ['github'], unavailable_reason: GITHUB_ONLY, ...detail,
  });

  it('a GitHub token from the environment keeps the GitHub toggle on offer and nothing else', async () => {
    current = keylessState({ steps: keylessState().steps.map((s) => (s.id === 'sources' ? githubOnly() : s)), steps_left: 4 });
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    const form = within(screen.getByRole('form', { name: 'Choose what Nerve reads' }));
    // The form, with the server's reason — not the closed-step page, and not the policy's sentence.
    expect(form.getByText(GITHUB_ONLY)).toBeInTheDocument();
    expect(form.queryByText(CLOSED)).not.toBeInTheDocument();
    expect(screen.queryByText('Not available on this instance.')).not.toBeInTheDocument();
    expect(form.getByText('Token: configured by your operator (environment)')).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Gmail' })).not.toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Telegram sync' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Turn all off' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Skip for now/ })).toBeInTheDocument();
    const toggle = screen.getByRole('checkbox', { name: /GitHub/ });
    expect(toggle).toBeEnabled();
    await userEvent.click(toggle);
    await userEvent.click(continueButton());
    // The one boolean on offer: a Gmail or Telegram field would be refused.
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('sources', { github: true }));
  });

  it('a source the operator switched on where the page may not is shown, not offered', async () => {
    const provided = githubOnly({ status: 'done' }, {
      gmail: { enabled: true, accounts: ['alice@example.com'], source: 'config-repo' },
    });
    current = keylessState({ steps: keylessState().steps.map((s) => (s.id === 'sources' ? provided : s)) });
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    const gmail = within(screen.getByRole('region', { name: 'Gmail' }));
    expect(gmail.getByRole('checkbox')).toBeChecked();
    expect(gmail.getByRole('checkbox')).toBeDisabled();
    expect(gmail.getByText('alice@example.com')).toBeInTheDocument();
    expect(gmail.queryByRole('button', { name: /Remove alice@example.com/ })).not.toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Telegram sync' })).not.toBeInTheDocument();
    expect(screen.getByRole('checkbox', { name: /GitHub/ })).toBeEnabled();
    await userEvent.click(screen.getByRole('checkbox', { name: /GitHub/ }));
    await userEvent.click(continueButton());
    await waitFor(() => expect(api.setupStep).toHaveBeenCalledWith('sources', { github: true }));
  });

  it('the overview counts the open GitHub toggle as a step to do, and leaves out the three closed steps', async () => {
    current = keylessState({ steps: keylessState().steps.map((s) => (s.id === 'sources' ? githubOnly() : s)), steps_left: 4 });
    renderAt('/setup');
    await heading(/^Welcome, /);
    const rows = within(screen.getByRole('list', { name: 'Steps' }));
    expect(rows.getAllByRole('listitem')).toHaveLength(6);
    expect(rows.getByRole('link', { name: 'Sources' }).closest('li')).toHaveTextContent('To do');
    expect(screen.getByText('2 of 6 steps done')).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Your operator has configured' })).not.toBeInTheDocument();
  });

  it('a GitHub switch the operator holds, with nothing else on offer, puts Sources under "Your operator has configured"', async () => {
    const reason = `${GITHUB_HELD} Gmail and Telegram are not available on this instance.`;
    const held = githubHeld({ read_only: true, read_only_reason: reason, summary: 'GitHub' }, { available: [], unavailable_reason: reason });
    current = keylessState({ steps: keylessState().steps.map((s) => (s.id === 'sources' ? held : s)) });
    const view = renderAt('/setup');
    await heading(/^Welcome, /);
    const section = within(screen.getByRole('region', { name: 'Your operator has configured' }));
    expect(section.getByText('Sources')).toBeInTheDocument();
    expect(within(screen.getByRole('list', { name: 'Steps' })).queryByText('Sources')).not.toBeInTheDocument();
    view.unmount();

    useSetupStore.getState().reset();
    renderAt('/setup/sources');
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
    expect(api.setupStep).not.toHaveBeenCalled();
  });
});

describe('the steps a person can take, the operator\'s and the hidden ones', () => {
  const CLOSED = 'This instance does not store credentials entered here. Connections are provided by the operator of this deployment.';
  const LOCK = 'Configuration is managed from the config repository on this instance; changes arrive by PR and sync.';

  /**
   * Memory is the operator's (done, read-only); Channels is closed by the
   * policy and Agents by a lockdown reason (both hidden); the other six
   * steps are the person's own, two of them done.
   */
  function mixedState() {
    return makeState({
      local_secrets: false,
      steps: [
        step('claim', { status: 'done' }),
        step('mode', { status: 'done', read_only: true, read_only_reason: MODE_LOCK_REASON }),
        step('provider'),
        step('profile'),
        step('memory', { status: 'done', read_only: true, read_only_reason: CLOSED, summary: 'Kept in Loom' }, { backend: 'loom' }),
        step('channels', { status: 'blocked', blocked_kind: 'policy', blocked_reason: CLOSED, read_only: true, read_only_reason: CLOSED }),
        step('sources'),
        step('automation'),
        step('agents', { status: 'blocked', blocked_kind: 'lockdown', blocked_reason: LOCK, read_only: true, read_only_reason: LOCK }),
      ],
    });
  }

  beforeEach(() => { current = mixedState(); });

  it('the overview lists the own steps, counts only them, and names the operator\'s steps apart', async () => {
    renderAt('/setup');
    await heading(/^Welcome, /);
    const rows = within(screen.getByRole('list', { name: 'Steps' }));
    expect(rows.getAllByRole('listitem').map((row) => within(row).getAllByRole('link')[0].textContent)).toEqual([
      'Account', 'Mode', 'Model', 'About you', 'Sources', 'Automation',
    ]);
    expect(screen.getByText('2 of 6 steps done')).toBeInTheDocument();
    const section = within(screen.getByRole('region', { name: 'Your operator has configured' }));
    expect(section.getAllByRole('listitem')).toHaveLength(1);
    expect(section.getByRole('listitem')).toHaveTextContent('MemoryKept in Loom');
    expect(section.queryByRole('link')).not.toBeInTheDocument();
    // The hidden steps are nowhere, and neither are their reasons.
    expect(screen.queryByText('Channels')).not.toBeInTheDocument();
    expect(screen.queryByText('Agents')).not.toBeInTheDocument();
    expect(screen.queryByText(CLOSED)).not.toBeInTheDocument();
    // Continue goes to the first pending own step.
    await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
    expect(await heading('Connect a model')).toBeInTheDocument();
  });

  it('the rail lists the own steps and Review, nothing else', async () => {
    renderAt('/setup/provider');
    await heading('Connect a model');
    const nav = within(screen.getByRole('navigation', { name: 'Setup steps' }));
    expect(nav.getAllByRole('link').map((link) => link.getAttribute('href'))).toEqual([
      '/setup/claim', '/setup/mode', '/setup/provider', '/setup/profile', '/setup/sources', '/setup/automation', '/setup/review',
    ]);
  });

  it('the review lists the own steps only', async () => {
    renderAt('/setup/review');
    await heading('Review and finish');
    const checklist = within(screen.getByRole('region', { name: 'Checklist' }));
    expect(checklist.getAllByRole('listitem')).toHaveLength(6);
    for (const title of ['Memory', 'Channels', 'Agents']) expect(checklist.queryByText(title)).not.toBeInTheDocument();
    const todo = within(screen.getByRole('list', { name: 'Still to do' }));
    expect(todo.getAllByRole('listitem').map((row) => row.textContent)).toEqual([
      expect.stringMatching(/^Model/), expect.stringMatching(/^About you/), expect.stringMatching(/^Sources/), expect.stringMatching(/^Automation/),
    ]);
  });

  it('Continue and Back pass over the operator\'s and the hidden steps', async () => {
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.click(continueButton());
    // About you → Sources: Memory is the operator's, Channels is hidden.
    expect(await heading('Choose what Nerve reads')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    expect(await heading('About you')).toBeInTheDocument();
  });

  it('a link to an operator\'s or a hidden step lands on the overview', async () => {
    for (const id of ['memory', 'channels', 'agents']) {
      useSetupStore.getState().reset();
      const view = renderAt(`/setup/${id}`);
      expect(await heading(/^Welcome, /)).toBeInTheDocument();
      view.unmount();
    }
  });

  it('a Model step the operator answered in full is the operator\'s: listed apart, and Continue passes over it', async () => {
    const reason = 'The operator of this deployment provides the credential and the defaults for the model and its effort.';
    current = makeState({
      steps: [
        step('claim', { status: 'done' }),
        step('mode', {}, { mode: null, templates_present: [] }),
        step('provider', {
          status: 'done', read_only: true, read_only_reason: reason,
          summary: 'Credential from the environment · claude-opus-5-5 · effort high',
        }, { credential: 'environment', credential_source: 'environment', model_managed: true, effort_managed: true }),
        step('profile'),
      ],
    });
    renderAt('/setup');
    await heading(/^Welcome, /);
    const rows = within(screen.getByRole('list', { name: 'Steps' }));
    expect(rows.getAllByRole('listitem').map((row) => within(row).getAllByRole('link')[0].textContent)).toEqual([
      'Account', 'Mode', 'About you',
    ]);
    const section = within(screen.getByRole('region', { name: 'Your operator has configured' }));
    expect(section.getByRole('listitem')).toHaveTextContent('ModelCredential from the environment · claude-opus-5-5 · effort high');
    expect(section.queryByRole('link')).not.toBeInTheDocument();
  });

  it('Back from the step after an operator\'s Model step goes to Mode', async () => {
    current = makeState({
      steps: [
        step('claim', { status: 'done' }),
        step('mode', { status: 'done', read_only: true, read_only_reason: MODE_LOCK_REASON }),
        step('provider', { status: 'done', read_only: true, read_only_reason: 'The operator provides it.' },
          { credential: 'environment', model_managed: true, effort_managed: true }),
        step('profile'),
      ],
    });
    renderAt('/setup/profile');
    await heading('About you');
    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    expect(await heading('Choose a mode')).toBeInTheDocument();
    // And a link to the step itself lands on the overview.
    useSetupStore.getState().reset();
    const view = renderAt('/setup/provider');
    expect(await heading(/^Welcome, /)).toBeInTheDocument();
    view.unmount();
  });

  it('the Mode step and the Account stay in the list on a locked instance, never under the operator\'s steps', async () => {
    current = makeState({
      lockdown: true, writable: false, read_only_reason: LOCK, steps_left: 1,
      steps: [
        // A backend that marks the claim read-only too must not move the Account.
        step('claim', { status: 'done', read_only: true, read_only_reason: LOCK, summary: 'alice · password set' }),
        step('mode', { status: 'done', read_only: true, read_only_reason: MODE_LOCK_REASON, summary: 'Personal assistant' }),
        step('provider', { status: 'done', read_only: true, read_only_reason: LOCK, summary: 'Anthropic API key' }),
        step('profile', {}, { writable_fields: ['name'] }),
        step('memory', { status: 'blocked', blocked_kind: 'lockdown', blocked_reason: LOCK, read_only: true, read_only_reason: LOCK }),
      ],
    });
    renderAt('/setup');
    await heading(/^Welcome, /);
    const rows = within(screen.getByRole('list', { name: 'Steps' }));
    expect(rows.getAllByRole('listitem').map((row) => within(row).getAllByRole('link')[0].textContent)).toEqual([
      'Account', 'Mode', 'About you',
    ]);
    // The mode was the person's choice: Done, with the lock, and no Change.
    const mode = rows.getByRole('link', { name: 'Mode' }).closest('li')!;
    expect(mode).toHaveTextContent('Done');
    expect(within(mode).queryByRole('link', { name: 'Change' })).not.toBeInTheDocument();
    expect(rows.getByRole('link', { name: 'Accounts' })).toHaveAttribute('href', '/accounts');
    const section = within(screen.getByRole('region', { name: 'Your operator has configured' }));
    expect(section.getAllByRole('listitem').map((row) => row.querySelector('p')?.textContent)).toEqual(['Model']);
    expect(screen.getByText('2 of 3 steps done')).toBeInTheDocument();
    const nav = within(screen.getByRole('navigation', { name: 'Setup steps' }));
    expect(nav.getByRole('link', { name: /^Mode(?!l)/ })).toBeInTheDocument();
    expect(nav.getByRole('link', { name: /^Account/ })).toBeInTheDocument();
  });

  it('with no step left for the person, the overview and the review say that there is nothing to set up', async () => {
    // External mode under lockdown before a mode is chosen: no claim, the
    // Mode step is closed, and every other step is the operator's or closed.
    // The sentence does not say that every step is configured: the mode is not.
    const NO_OWN = 'There is nothing for you to set up on this page. Your operator sets up this instance.';
    useHostedStore.setState({ mode: 'external' });
    const locked = (id: Parameters<typeof step>[0]) => step(id, {
      status: 'blocked', blocked_kind: 'lockdown', blocked_reason: LOCK, read_only: true, read_only_reason: LOCK,
    });
    current = makeState({
      auth_mode: 'external', mode: null, lockdown: true, writable: false, read_only_reason: LOCK,
      finished: true, steps_left: 0,
      steps: [
        step('mode', {
          status: 'blocked', blocked_kind: 'lockdown', blocked_reason: LOCK, read_only: true, read_only_reason: LOCK,
        }, { mode: null, templates_present: [] }),
        step('provider', { status: 'done', read_only: true, read_only_reason: LOCK, summary: 'Credential from the environment' }),
        locked('profile'),
        step('memory', { status: 'done', read_only: true, read_only_reason: LOCK, summary: 'Kept in Loom' }),
        locked('channels'), locked('sources'), locked('automation'), locked('agents'),
      ],
    });
    const view = renderAt('/setup');
    await heading('Everything is set up');
    expect(screen.getByText(NO_OWN)).toBeInTheDocument();
    expect(screen.queryByRole('list', { name: 'Steps' })).not.toBeInTheDocument();
    expect(screen.queryByText(/steps done/)).not.toBeInTheDocument();
    const section = within(screen.getByRole('region', { name: 'Your operator has configured' }));
    expect(section.getAllByRole('listitem').map((row) => row.querySelector('p')?.textContent)).toEqual(['Model', 'Memory']);
    view.unmount();

    useSetupStore.getState().reset();
    renderAt('/setup/review');
    await heading('Review and finish');
    expect(screen.queryByRole('region', { name: 'Checklist' })).not.toBeInTheDocument();
    expect(screen.getByText(NO_OWN)).toBeInTheDocument();
  });

  it('the phone\'s position line counts the own steps', async () => {
    window.matchMedia = ((query: string) => ({
      matches: query === '(max-width: 767px)',
      media: query, onchange: null,
      addListener: () => {}, removeListener: () => {},
      addEventListener: () => {}, removeEventListener: () => {}, dispatchEvent: () => false,
    })) as typeof window.matchMedia;
    renderAt('/setup/sources');
    await heading('Choose what Nerve reads');
    expect(screen.getByText('Step 5 of 6 · Sources')).toBeInTheDocument();
  });
});

describe('review and the ending', () => {
  it('lists what waits on a restart and what the server check-up found', async () => {
    current = makeState({
      restart_pending: true,
      restart_reasons: ["timezone: 'America/New_York' → 'Europe/Berlin'", 'telegram.bot_token: changed'],
    });
    m(api.setupEnvironment).mockResolvedValue({ ...ENVIRONMENT, served: { ...ENVIRONMENT.served, https_hint: true } });
    renderAt('/setup/review');
    await heading('Review and finish');
    const reasons = screen.getByRole('list', { name: 'Restart reasons' });
    // In words first, the raw line as secondary text.
    expect(reasons).toHaveTextContent('Time zone: America/New_York → Europe/Berlin');
    expect(reasons).toHaveTextContent('Telegram bot settings');
    expect(reasons).toHaveTextContent('telegram.bot_token: changed');
    expect(screen.getByText('Some changes take effect after a restart.')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Restart Nerve' })).toBeInTheDocument();
    expect(await screen.findByText(/Install gh and run gh auth login/)).toBeInTheDocument();
    expect(screen.getByText(/served over plain HTTP/)).toBeInTheDocument();
    // The apply card is the first section: the primary action is above the fold.
    const apply = screen.getByRole('region', { name: 'Apply' });
    const checklist = screen.getByRole('region', { name: 'Checklist' });
    expect(apply.compareDocumentPosition(checklist) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it('a fresh install explains its one restart and merges the mode\'s memory line into a sentence', async () => {
    // Only the Mode write produces memory debt, so a reason list of nothing
    // else is a first run — derived from the reasons, so it holds after a
    // page reload between Mode and Review (this tab never saw Mode pending).
    current = makeState({ restart_pending: true, restart_reasons: ['memory: changed'] });
    renderAt('/setup/review');
    await heading('Review and finish');
    expect(screen.getByText('First-time setup needs one restart to finish.')).toBeInTheDocument();
    const reasons = screen.getByRole('list', { name: 'Restart reasons' });
    expect(within(reasons).getByText('The mode you chose')).toBeInTheDocument();
    expect(reasons).not.toHaveTextContent(/Memory settings/);
    expect(reasons).toHaveTextContent('memory: changed');
    // Before the click the card speaks in the future tense; "Restarting." is
    // the overlay's sentence.
    expect(screen.getByText('Restarting stops Nerve and starts it again. This page reconnects by itself.')).toBeInTheDocument();
    expect(screen.queryByText(/^Restarting\./)).not.toBeInTheDocument();
  });

  it('a page reload mid-way still shows the generic headline when more than the mode changed', async () => {
    current = makeState({ restart_pending: true, restart_reasons: ['memory: changed', 'timezone: changed'] });
    renderAt('/setup/review');
    await heading('Review and finish');
    expect(screen.getByText('Some changes take effect after a restart.')).toBeInTheDocument();
  });

  it('lists what is still to do above the Finish button, with a one-click Skip', async () => {
    current = makeState({
      steps: makeState().steps.map((s) => (
        s.id === 'memory' || s.id === 'channels' ? s : s.status === 'pending' ? step(s.id, { status: 'done' }) : s
      )),
    });
    const afterSkip = withStep(current, step('channels', { status: 'skipped' }));
    m(api.setupSkip).mockImplementation(async () => { current = afterSkip; return afterSkip; });
    renderAt('/setup/review');
    await heading('Review and finish');
    const todo = screen.getByRole('list', { name: 'Still to do' });
    expect(todo).toHaveTextContent('Memory — still to do');
    expect(todo).toHaveTextContent('Channels — still to do');
    const channels = within(todo).getByText('Channels — still to do').closest('li')!;
    expect(within(channels).getByRole('link', { name: 'Open' })).toHaveAttribute('href', '/setup/channels');
    await userEvent.click(within(channels).getByRole('button', { name: 'Skip' }));
    expect(api.setupSkip).toHaveBeenCalledWith('channels', true);
    await waitFor(() => expect(screen.getByRole('list', { name: 'Still to do' })).not.toHaveTextContent('Channels'));
    // The Finish button follows the list in the same card.
    const apply = screen.getByRole('region', { name: 'Apply' });
    expect(within(apply).getByRole('button', { name: 'Finish' })).toBeInTheDocument();
    expect(todo.compareDocumentPosition(within(apply).getByRole('button', { name: 'Finish' })) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it('under a supervisor it shows the exact command before anyone clicks', async () => {
    current = makeState({
      restart_pending: true, restart_reasons: ['timezone: changed'], restart_mode: 'unsupported',
      restart_message: 'This instance is managed by systemd. On the server run: systemctl restart nerve.service — this page reconnects by itself.',
    });
    m(api.setupEnvironment).mockResolvedValue({
      ...ENVIRONMENT, supervision: 'systemd', restart_mode: 'unsupported',
      restart_message: 'This instance is managed by systemd. On the server run: systemctl restart nerve.service — this page reconnects by itself.',
    });
    renderAt('/setup/review');
    await heading('Review and finish');
    expect(await screen.findByText('systemctl restart nerve.service')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Copy' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Finish and wait for the restart' })).toBeInTheDocument();
  });

  it('Say hello introduces the viewer, never the shared USER.md name or a bare username', async () => {
    const readyAt = (state: SetupState) => render(
      <MemoryRouter initialEntries={['/setup/review']}>
        <Routes>
          <Route path="/setup/review" element={<ReadyScreen state={state} />} />
          <Route path="/chat" element={<ChatProbe />} />
        </Routes>
      </MemoryRouter>,
    );

    // External: Bob was saved into USER.md by somebody else; Alice is signed in.
    useHostedStore.setState({ mode: 'external' });
    useAuthStore.setState({
      viewer: { id: '11111111-2222-4333-8444-555555555555', kind: 'human', display_name: 'Alice Example', username: null },
      account: null,
    });
    let view = readyAt(withStep(makeExternalState({ finished: true, steps_left: 0 }), step('profile', { status: 'done' }, {
      name: 'Bob', name_source: 'user_md', actor_name: 'Alice Example',
    })));
    expect(await heading('Nerve is ready')).toHaveFocus();
    await userEvent.click(screen.getByRole('button', { name: /Say hello to Nerve/ }));
    expect(await screen.findByText(/chat page/)).toHaveTextContent("Hi, I'm Alice Example. Tell me");
    view.unmount();

    // Local, no display name anywhere: the clause is dropped rather than "I'm alice".
    useHostedStore.setState({ mode: 'local' });
    useAuthStore.setState({
      viewer: { id: 'actor-1', kind: 'human', display_name: null, username: 'alice' },
      account: { id: 'acc-1', username: 'alice' },
    });
    view = readyAt(withStep(makeState({ finished: true, steps_left: 0 }), step('profile', { status: 'done' }, { name: null, actor_name: null })));
    await userEvent.click(screen.getByRole('button', { name: /Say hello to Nerve/ }));
    const probe = await screen.findByText(/chat page/);
    expect(probe).toHaveTextContent('Hi. Tell me what you can do');
    expect(probe).not.toHaveTextContent(/I'm/);
    view.unmount();

    // Local with a USER.md name but no account display name: the USER.md name is the person's own.
    readyAt(withStep(makeState({ finished: true, steps_left: 0 }), step('profile', { status: 'done' }, { name: 'Alice', actor_name: null })));
    await userEvent.click(screen.getByRole('button', { name: /Say hello to Nerve/ }));
    expect(await screen.findByText(/chat page/)).toHaveTextContent("Hi, I'm Alice. Tell me");
  });

  it('Finish waits until every step is decided, and says so', async () => {
    renderAt('/setup/review');   // seven steps still pending
    await heading('Review and finish');
    const finish = screen.getByRole('button', { name: 'Finish' });
    expect(finish).toBeDisabled();
    expect(finish).toHaveAccessibleDescription('Open or skip the steps above to finish.');
    expect(screen.getByRole('list', { name: 'Still to do' })).toBeInTheDocument();
  });

  it('the Review names a provider whose last live test failed', async () => {
    current = withStep(decided(), step('provider', { status: 'done', summary: 'Anthropic API key (…ab12)' }, {
      credential: 'api_key', anthropic_api_key: on('ab12'), last_test: { ok: false, checked_at: '2026-10-10T09:12:03Z' },
    }));
    renderAt('/setup/review');
    await heading('Review and finish');
    const checklist = screen.getByRole('region', { name: 'Checklist' });
    expect(within(checklist).getByText(/last connection test failed/)).toBeInTheDocument();
  });

  it('the Review says whether quiet hours are on, with their window', async () => {
    const row = (title: string) => within(screen.getByRole('region', { name: 'Checklist' })).getByText(title).closest('li')!;
    current = withStep(decided(), step('profile', { status: 'done', summary: 'Alice · Europe/Berlin' }, {
      quiet_start: '22:00', quiet_end: '07:00', quiet_enabled: true, quiet_is_default: false,
    }));
    const view = renderAt('/setup/review');
    await heading('Review and finish');
    expect(row('About you')).toHaveTextContent('Quiet hours: 22:00–07:00');
    view.unmount();

    useSetupStore.getState().reset();
    current = withStep(makeWorkerState(), step('profile', { status: 'done', title: 'Operator' }, WORKER_PROFILE));
    renderAt('/setup/review');
    await heading('Review and finish');
    expect(row('Operator')).toHaveTextContent('Quiet hours: off');
  });

  it('the ready screen says when optional steps are still open instead of contradicting the banner', () => {
    render(<MemoryRouter><ReadyScreen state={makeState({ finished: false, steps_left: 2 })} /></MemoryRouter>);
    expect(screen.getByText(/2 optional steps are still open/)).toBeInTheDocument();
  });

  it('Finish without a pending restart reloads and ends on "Nerve is ready"; Say hello seeds the chat', async () => {
    current = decided();
    const finished = makeState({ finished: true, steps_left: 0 });
    m(api.setupFinish).mockResolvedValue({ state: finished, action: 'reloaded', onboarding: { status: 'not_applicable', session_id: null } });
    renderAt('/setup/review');
    await heading('Review and finish');
    expect(screen.getByText(/applies without a restart/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Finish' }));
    expect(await heading('Nerve is ready')).toBeInTheDocument();
    expect(api.restartSystem).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole('button', { name: /Say hello to Nerve/ }));
    expect(await screen.findByText(/chat page/)).toHaveTextContent("Hi, I'm Alice. Tell me what you can do");
  });

  it('Finish with a pending restart restarts, waits for the new generation, and ends ready', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    current = decided({ restart_pending: true, restart_reasons: ['timezone: changed'] });
    m(api.setupFinish).mockResolvedValue({ state: current, action: 'restart_required', onboarding: { status: 'not_applicable', session_id: null } });
    m(api.restartSystem).mockResolvedValue({ mode: 'restart', generation: 'G0', message: 'Restarting.', command: null, timeout_hint_seconds: 120 });
    m(api.healthGeneration).mockResolvedValueOnce('G0').mockResolvedValue('G1');
    renderAt('/setup/review');
    await heading('Review and finish');
    fireEvent.click(screen.getByRole('button', { name: 'Restart Nerve' }));
    expect(await screen.findByRole('dialog', { name: /Restarting Nerve/ })).toBeInTheDocument();
    current = makeState({ finished: true, steps_left: 0, generation: 'G1' });
    await act(async () => { await vi.advanceTimersByTimeAsync(2100); });
    expect(await heading('Nerve is ready')).toBeInTheDocument();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(api.healthGeneration).toHaveBeenCalled();
  });

  it('says so when Nerve does not come back in time', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    current = decided({ restart_pending: true, restart_reasons: ['timezone: changed'] });
    m(api.setupFinish).mockResolvedValue({ state: current, action: 'restart_required', onboarding: { status: 'not_applicable', session_id: null } });
    m(api.restartSystem).mockResolvedValue({ mode: 'restart', generation: 'G0', message: 'Restarting.', command: null, timeout_hint_seconds: 120 });
    m(api.healthGeneration).mockResolvedValue(null);
    renderAt('/setup/review');
    await heading('Review and finish');
    fireEvent.click(screen.getByRole('button', { name: 'Restart Nerve' }));
    await screen.findByRole('dialog', { name: /Restarting Nerve/ });
    await act(async () => { await vi.advanceTimersByTimeAsync(121_000); });
    expect(await screen.findByRole('dialog', { name: 'Nerve did not come back' })).toHaveAccessibleDescription(/nerve logs/);
    expect(screen.getByRole('button', { name: 'Keep waiting' })).toBeInTheDocument();
  });

  const withOnboarding = (mode: 'personal' | 'worker', onboarding: 'pending' | 'running' | 'done', id: string | null,
    overrides: Partial<SetupState> = {}) => makeState({
    mode, finished: true, steps_left: 0,
    steps: [step('claim', { status: 'done' }), step('mode', { status: 'done', read_only: true }, {
      mode, task_present: mode === 'worker', onboarding, onboarding_session_id: id,
    }), step('provider', { status: 'done' })],
    ...overrides,
  });
  const renderReady = (state: SetupState) => render(
    <MemoryRouter initialEntries={['/setup/review']}>
      <Routes>
        <Route path="/setup/review" element={<ReadyScreen state={state} />} />
        <Route path="/chat/:sessionId" element={<ChatProbe />} />
      </Routes>
    </MemoryRouter>,
  );

  it('both modes end by leading into the onboarding conversation', async () => {
    for (const mode of ['personal', 'worker'] as const) {
      const view = renderReady(withOnboarding(mode, 'running', `onboarding-${mode}`));
      expect(screen.getByText(/waits for you in its first conversation/)).toBeInTheDocument();
      expect(screen.queryByRole('button', { name: /Say hello/ })).not.toBeInTheDocument();
      await userEvent.click(screen.getByRole('button', { name: 'Start the conversation' }));
      expect(await screen.findByText(`chat page onboarding-${mode}`)).toBeInTheDocument();
      view.unmount();
    }
  });

  it('links a worker that sets itself up to that session', async () => {
    const state = withOnboarding('worker', 'running', 'onboarding-7');
    const mode = state.steps.find((x) => x.id === 'mode')!;
    renderReady(withStep(state, { ...mode, detail: { ...mode.detail, onboarding_kind: 'autonomous' } }));
    expect(screen.getByText('Your worker is setting itself up from its task description.')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Start the conversation' })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Open the session' }));
    expect(await screen.findByText('chat page onboarding-7')).toBeInTheDocument();
  });

  it('says the conversation opens after the restart, and offers chat once onboarding is over', () => {
    const view = renderReady(withOnboarding('worker', 'pending', null, { finished: false, restart_pending: true }));
    expect(screen.getByRole('status')).toHaveTextContent('The first conversation with your agent opens after the restart.');
    expect(screen.queryByRole('button', { name: 'Start the conversation' })).not.toBeInTheDocument();
    view.unmount();

    renderReady(withOnboarding('worker', 'done', 'onboarding-3'));
    expect(screen.getByRole('button', { name: 'Open chat' })).toBeInTheDocument();
  });

  it('the ready screen pairing widget degrades to the /pair instruction when the bot has no link', async () => {
    const telegram = withStep(makeState({ finished: true, steps_left: 0 }), step('channels', { status: 'done' }, {
      telegram: {
        enabled: true, bot_token: on('Xw9z'), bot_username: null, live: true, start_error: null,
        dm_policy: 'pairing', allowed_users_count: 0, pairing_available: true, pairing_unavailable_reason: null,
      },
      slack: CHANNELS.slack,
    }));
    m(api.setupPairing).mockResolvedValue({
      available: true, reason: null, live: true, bot_username: null, link: null,
      allowed_users_count: 0, code_active: false, expires_at: null,
    });
    m(api.setupPairingStart).mockResolvedValue({
      code: '483920', expires_at: new Date(Date.now() + 3_600_000).toISOString(),
      bot_username: null, link: null, allowed_users_count: 0,
    });
    render(<MemoryRouter><ReadyScreen state={telegram} /></MemoryRouter>);
    expect(screen.getByRole('list', { name: 'Summary' })).toHaveTextContent('Telegram bot ready to pair');
    await userEvent.click(await screen.findByRole('button', { name: 'Get pairing code' }));
    expect(await screen.findByText(/Open your bot in Telegram and send/)).toHaveTextContent('/pair 483920');
    expect(screen.queryByRole('link', { name: /in Telegram/ })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Copy' })).toBeInTheDocument();
  });
});

describe('phone layout', () => {
  it('puts the rail in a drawer behind a toggle and shows the step position', async () => {
    window.matchMedia = ((query: string) => ({
      matches: query === '(max-width: 767px)',
      media: query, onchange: null,
      addListener: () => {}, removeListener: () => {},
      addEventListener: () => {}, removeEventListener: () => {}, dispatchEvent: () => false,
    })) as typeof window.matchMedia;
    renderAt('/setup/provider');
    await heading('Connect a model');
    // Nine steps, the same nine the Overview counts; Review is named, not numbered.
    expect(screen.getByText('Step 3 of 9 · Model')).toBeInTheDocument();
    const toggle = screen.getByRole('button', { name: 'Show setup steps' });
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    await userEvent.click(toggle);
    const drawer = screen.getByRole('dialog', { name: 'Setup steps' });
    expect(within(drawer).getByRole('navigation', { name: 'Setup steps' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Continue/ })).toBeInTheDocument();
  });
});

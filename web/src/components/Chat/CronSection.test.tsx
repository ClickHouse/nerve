import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { CronChat, CronJob } from '../../stores/cronStore';

const mocks = vi.hoisted(() => ({ calls: {} as Record<string, ReturnType<typeof vi.fn>> }));

vi.mock('../../api/client', () => ({
  api: new Proxy(mocks.calls, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));

const { useCronBoardStore } = await import('../../stores/cronBoardStore');
const { useCronStore } = await import('../../stores/cronStore');
const { CronSection } = await import('./CronSection');

// Half a minute more: the list reads the clock in steps, so a span must not sit on the edge of a minute.
const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000 - 30_000).toISOString();
/** The id of a job's chat: `cron:<job>:<run id>`. */
const sid = (id: string, run: 'now' | 'last' | 'failed' | 'many' = 'last') =>
  `cron:${id}:20300101-0${['now', 'last', 'failed', 'many'].indexOf(run) + 1}0000-0a1b2c3d`;
const ahead = (minutes: number) => new Date(Date.now() + minutes * 60_000 + 30_000).toISOString();

function job(id: string, extra: Partial<CronJob> = {}): CronJob {
  return {
    id, type: 'cron', kind: 'agent', schedule: '1h', description: '', enabled: true,
    next_run: null, last_run: null, last_finished: null, failures: 0,
    stats_7d: { runs: 0, success: 0, error: 0, missed: 0 },
    ...extra,
  };
}

const running = (id: string, minutes: number): Partial<CronJob> => ({
  running: { runs: 1, started_at: ago(minutes), session_id: sid(id, 'now') },
});
const succeeded = (id: string, minutes: number, summary: string | null): Partial<CronJob> => ({
  last_finished: {
    status: 'success', started_at: ago(minutes + 1), finished_at: ago(minutes), summary, error: null,
    session_id: sid(id),
  },
});
const failed = (id: string, minutes: number, error: string, failures: number): Partial<CronJob> => ({
  failures,
  last_finished: {
    status: 'error', started_at: ago(minutes + 1), finished_at: ago(minutes), summary: null, error,
    session_id: sid(id),
  },
});

/** Seven jobs and a source poll: few enough for a list without filters. */
const FEW: CronJob[] = [
  job('acme-build-1', running('acme-build-1', 5)),
  job('acme-build-2', succeeded('acme-build-2', 30, 'Built the release')),
  job('acme-build-3'),
  job('acme-digest', succeeded('acme-digest', 12, 'Two items sent')),
  job('acme-audit', failed('acme-audit', 3, 'turn failed: no access', 2)),
  job('acme-weekly', { next_run: ahead(120), description: 'Once a week' }),
  job('acme-old', { enabled: false }),
  job('source:mail', { type: 'source', kind: 'source', ...running('source:mail', 1) }),
];

function chat(session: string, extra: Partial<CronChat> = {}): CronChat {
  return {
    id: 1, job_id: 'acme-digest', session_id: session, status: 'success', started_at: ago(13),
    finished_at: ago(12), summary: 'Two items sent', error: null, runs: 1, first_started_at: ago(13),
    cost_usd: 0.4,
    ...extra,
  };
}

function Where() {
  return <output data-testid="where">{useLocation().pathname}</output>;
}

async function renderSection(jobs: CronJob[] = FEW, activeSession = '') {
  mocks.calls.listCronJobs.mockResolvedValue({ jobs });
  render(
    <MemoryRouter initialEntries={['/chat']}>
      <CronSection activeSession={activeSession} />
      <Where />
    </MemoryRouter>,
  );
  await waitFor(() => expect(useCronBoardStore.getState().loaded).toBe(true));
}

const section = () => within(screen.getByTestId('cron-section'));
const where = () => screen.getByTestId('where').textContent;
/** The row of a job: its link, by the job's name in the list. */
const row = (name: string) => section().getByRole('link', { name: new RegExp(`^${name}:`) });

beforeEach(() => {
  localStorage.clear();
  Object.keys(mocks.calls).forEach(key => delete mocks.calls[key]);
  mocks.calls.listCronJobs = vi.fn(async () => ({ jobs: [] }));
  mocks.calls.getCronChats = vi.fn(async () => ({ chats: [] }));
  mocks.calls.getCronLogs = vi.fn(async () => ({ logs: [], total: 0, empty: 0 }));
  useCronBoardStore.setState({ jobs: [], loaded: false, chats: {}, busy: null, error: null });
  useCronStore.setState({ selectedJobId: null });
});

describe('the cron section of the session list', () => {
  it('is not there without cron jobs', async () => {
    await renderSection([job('source:mail', { type: 'source', kind: 'source' })]);

    expect(screen.queryByTestId('cron-section')).toBeNull();
  });

  it('has one row for a job, with what its last run did', async () => {
    await renderSection();

    // The word that most jobs start with is left out.
    const digest = row('digest');
    expect(digest).toHaveAccessibleName('digest: The last run succeeded, 12m. Two items sent');
    expect(digest).toHaveAttribute('href', `/chat/${encodeURIComponent(sid('acme-digest'))}`);
    expect(within(digest).getByText('12m')).toBeInTheDocument();
    expect(within(digest).getByText('Two items sent')).toBeInTheDocument();
    expect(within(digest).getByRole('img', { name: 'The last run succeeded' })).toBeInTheDocument();
    // The full id stays one hover away.
    expect(digest.title).toContain('acme-digest');
  });

  it('says how a job failed and how many runs in a row', async () => {
    await renderSection();

    const audit = row('audit');
    expect(within(audit).getByRole('img', { name: 'The last run failed' })).toBeInTheDocument();
    expect(within(audit).getByText('Failed 2 runs in a row · no access')).toBeInTheDocument();
  });

  it('opens the Cron page on a job that has not run, and says when it will', async () => {
    const user = userEvent.setup();
    await renderSection();

    const weekly = row('weekly');
    expect(within(weekly).getByText('in 2h')).toBeInTheDocument();
    expect(within(weekly).getByRole('img', { name: 'No run yet' })).toBeInTheDocument();
    await user.click(weekly);

    expect(where()).toBe('/cron');
    expect(useCronStore.getState().selectedJobId).toBe('acme-weekly');
  });

  it('counts the jobs that run and the jobs that fail in its header', async () => {
    await renderSection();

    expect(section().getByTitle('Running now')).toHaveTextContent('1');
    expect(section().getByTitle('The last run failed')).toHaveTextContent('1');
  });

  it('says when the next run comes while nothing runs or fails', async () => {
    await renderSection([job('digest', { next_run: ahead(45) }), job('weekly', { next_run: ahead(300) })]);

    expect(section().getByText('next in 45m')).toBeInTheDocument();
  });

  it('keeps the paused jobs folded at the end', async () => {
    const user = userEvent.setup();
    await renderSection();

    expect(section().queryByRole('link', { name: /^old:/ })).toBeNull();
    await user.click(section().getByRole('button', { name: '1 paused' }));

    expect(within(row('old')).getByText('off')).toBeInTheDocument();
    expect(within(row('old')).getByRole('img', { name: 'Paused' })).toBeInTheDocument();
  });

  it('folds, keeps its counts, and remembers it', async () => {
    const user = userEvent.setup();
    await renderSection();

    await user.click(section().getByRole('button', { name: 'Cron jobs' }));

    expect(section().queryByRole('link', { name: /^digest:/ })).toBeNull();
    expect(section().getByTitle('Running now')).toHaveTextContent('1');
    expect(localStorage.getItem('nerve_cron_section_open')).toBe('0');
  });
});

describe('a workflow job', () => {
  it('says that its last run was started, not that it succeeded', async () => {
    await renderSection([
      job('nightly', { kind: 'workflow', ...succeeded('nightly', 12, null) }),
      job('digest', succeeded('digest', 12, 'Two items sent')),
    ]);

    expect(row('nightly')).toHaveAccessibleName('nightly: The last run started its workflow run, 12m');
    expect(row('digest')).toHaveAccessibleName('digest: The last run succeeded, 12m. Two items sent');
  });

  it('is the job of its chat on screen, though the id of that chat does not name it', async () => {
    mocks.calls.getCronChats.mockResolvedValue({
      chats: [chat('workflow:wfr-1', { job_id: 'nightly', summary: null })],
    });
    await renderSection([
      job('digest', succeeded('digest', 12, 'Two items sent')),
      job('nightly', {
        kind: 'workflow',
        last_finished: {
          status: 'success', started_at: ago(13), finished_at: ago(12), summary: null, error: null,
          session_id: 'workflow:wfr-1',
        },
      }),
    ], 'workflow:wfr-1');

    // Its chats are unfolded, as for the chat of any other job.
    await waitFor(() => expect(mocks.calls.getCronChats).toHaveBeenCalledWith('nightly', 5));
    expect(row('nightly')).toHaveAttribute('aria-expanded', 'true');
    expect(row('digest')).toHaveAttribute('aria-expanded', 'false');
  });

  it('says the same of its chats, with no time that the start took', async () => {
    const user = userEvent.setup();
    mocks.calls.getCronChats.mockResolvedValue({
      chats: [chat('workflow:wfr-1', { job_id: 'nightly', summary: null })],
    });
    await renderSection([job('nightly', {
      kind: 'workflow', ...succeeded('nightly', 12, null),
      last_finished: {
        status: 'success', started_at: ago(13), finished_at: ago(12), summary: null, error: null,
        session_id: 'workflow:wfr-1',
      },
    })]);

    await user.click(row('nightly'));

    const started = await waitFor(() => section().getByRole('link', { name: /workflow run started/ }));
    expect(started).toHaveAttribute('href', '/chat/workflow%3Awfr-1');
    expect(started.title).toBe('workflow run started · $0.40');
  });
});

describe('jobs that differ in a number', () => {
  it('can stand beside a job with the name that they share', async () => {
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    await renderSection([job('acme-build'), job('acme-build-1'), job('acme-build-2'), job('acme-digest')]);

    expect(row('acme-build')).toBeInTheDocument();
    expect(section().getByRole('button', { name: /^acme-build/ })).toHaveTextContent('0/2');
    // The row of the family and the row of the job are two rows, also for React.
    expect(errors.mock.calls.flat().join(' ')).not.toMatch(/same key/);
    errors.mockRestore();
  });

  it('are one row that tells how many of them run', async () => {
    await renderSection();

    const family = section().getByRole('button', { name: /^build/ });
    expect(family).toHaveAttribute('aria-expanded', 'false');
    expect(family).toHaveTextContent('1/3');
    expect(family.title).toBe('1 of 3 running');
    expect(section().queryByRole('link', { name: /^build-1:/ })).toBeNull();
  });

  it('unfold into their jobs, and stay unfolded', async () => {
    const user = userEvent.setup();
    await renderSection();

    await user.click(section().getByRole('button', { name: /^build/ }));

    expect(within(row('build-1')).getByRole('img', { name: 'Running' })).toBeInTheDocument();
    expect(within(row('build-1')).getByText('5m')).toBeInTheDocument();
    expect(within(row('build-2')).getByText('Built the release')).toBeInTheDocument();
    expect(JSON.parse(localStorage.getItem('nerve_cron_open_families')!)).toEqual(['acme-build']);
  });
});

describe('the chats of a job', () => {
  it('are listed under the job when its latest chat is opened', async () => {
    const user = userEvent.setup();
    mocks.calls.getCronChats.mockResolvedValue({
      chats: [
        chat(sid('acme-digest')),
        chat(sid('acme-digest', 'failed'), { id: 2, status: 'error', error: 'turn failed: disk full', summary: null }),
        chat(sid('acme-digest', 'many'), { id: 3, runs: 8, summary: 'One item sent', cost_usd: 1.35 }),
      ],
    });
    await renderSection();

    await user.click(row('digest'));

    expect(where()).toBe(`/chat/${encodeURIComponent(sid('acme-digest'))}`);
    expect(mocks.calls.getCronChats).toHaveBeenCalledWith('acme-digest', 5);
    // The error of a run shows without the words that every one starts with.
    const failedChat = await waitFor(() => section().getByRole('link', { name: /disk full/ }));
    expect(failedChat).toHaveAttribute('href', `/chat/${encodeURIComponent(sid('acme-digest', 'failed'))}`);
    expect(failedChat).not.toHaveTextContent('turn failed');
    // A chat that holds many runs tells how many, and what they cost together.
    const many = section().getByRole('link', { name: /8 runs · last: One item sent/ });
    expect(many).toHaveTextContent('$1.35');
    expect(section().getByRole('button', { name: 'All runs →' })).toBeInTheDocument();
  });

  it('show a run that goes on, and say of one that Nerve stopped during that it was interrupted', async () => {
    const user = userEvent.setup();
    mocks.calls.getCronChats.mockResolvedValue({
      chats: [
        chat(sid('acme-digest', 'now'), {
          id: 4, status: null, started_at: ago(2), finished_at: null, summary: null, going: true,
        }),
        // No result, from before the server started: Nerve stopped during it.
        chat(sid('acme-digest', 'failed'), {
          id: 2, status: null, started_at: ago(30), finished_at: null, summary: null, going: false,
          interrupted: true,
        }),
        // No result, and no run of this server: another process can have it.
        chat(sid('acme-digest', 'many'), {
          id: 3, status: null, started_at: ago(5), finished_at: null, summary: null, going: false,
          interrupted: false,
        }),
      ],
    });
    await renderSection();

    await user.click(row('digest'));

    const going = await waitFor(() => section().getByRole('link', { name: /running/ }));
    expect(going).toHaveAttribute('href', `/chat/${encodeURIComponent(sid('acme-digest', 'now'))}`);
    expect(section().getAllByRole('link', { name: /running/ })).toHaveLength(1);
    const left = section().getByRole('link', { name: /interrupted/ });
    expect(left).toHaveAttribute('href', `/chat/${encodeURIComponent(sid('acme-digest', 'failed'))}`);
    expect(left.title).toBe('Nerve stopped during this run: it has no result · $0.40');
    const open = section().getByRole('link', { name: /no result yet/ });
    expect(open).toHaveAttribute('href', `/chat/${encodeURIComponent(sid('acme-digest', 'many'))}`);
    expect(open.title).toMatch(/^This run has no result yet, and this Nerve does not run it/);
  });

  it('say of a run that somebody stopped that it was stopped, and do not show it as failed', async () => {
    const user = userEvent.setup();
    mocks.calls.getCronChats.mockResolvedValue({
      chats: [
        chat(sid('acme-digest', 'failed'), {
          id: 2, status: 'stopped', error: 'turn interrupted: stopped by user', summary: null,
        }),
      ],
    });
    await renderSection();

    await user.click(row('digest'));

    const stopped = await waitFor(() => section().getByRole('link', { name: /stopped/ }));
    expect(stopped).toHaveAttribute('href', `/chat/${encodeURIComponent(sid('acme-digest', 'failed'))}`);
    expect(stopped.title).toBe('stopped · stopped by user · took 1m · $0.40');
    expect(within(stopped).getByText('stopped')).not.toHaveClass('text-hue-red');
  });

  it('are unfolded for the job of the chat on screen, with its family', async () => {
    mocks.calls.getCronChats.mockResolvedValue({ chats: [chat(sid('acme-build-2'), { job_id: 'acme-build-2' })] });

    await renderSection(FEW, sid('acme-build-2'));

    expect(section().getByRole('button', { name: /^build/ })).toHaveAttribute('aria-expanded', 'true');
    await waitFor(() => expect(mocks.calls.getCronChats).toHaveBeenCalledWith('acme-build-2', 5));
    expect(row('build-2')).toHaveAttribute('aria-expanded', 'true');
  });

  it('fold when the job is clicked while its latest chat is on screen', async () => {
    const user = userEvent.setup();
    mocks.calls.getCronChats.mockResolvedValue({ chats: [chat(sid('acme-digest'))] });
    await renderSection(FEW, sid('acme-digest'));
    await waitFor(() => expect(section().getByRole('button', { name: 'All runs →' })).toBeInTheDocument());

    await user.click(row('digest'));

    expect(section().queryByRole('button', { name: 'All runs →' })).toBeNull();
    // It did not leave the chat.
    expect(where()).toBe('/chat');
  });
});

describe('the actions of a job', () => {
  it('runs the job now', async () => {
    const user = userEvent.setup();
    mocks.calls.triggerCronJob = vi.fn(() => new Promise(() => {}));
    await renderSection();

    await user.click(section().getByRole('button', { name: 'Run acme-digest now' }));

    expect(mocks.calls.triggerCronJob).toHaveBeenCalledWith('acme-digest');
  });

  it('pauses the job from its menu, and says when that is refused', async () => {
    const user = userEvent.setup();
    mocks.calls.setCronJobEnabled = vi.fn(async () => {
      throw new Error('409: {"detail":"The job file is synced from the config repository."}');
    });
    await renderSection();

    await user.click(section().getByRole('button', { name: 'Actions for acme-digest' }));
    await user.click(section().getByRole('button', { name: 'Pause the job' }));

    expect(mocks.calls.setCronJobEnabled).toHaveBeenCalledWith('acme-digest', false);
    expect(await section().findByRole('alert')).toHaveTextContent('The job file is synced from the config repository.');
    // The menu closed.
    expect(section().queryByRole('button', { name: 'Pause the job' })).toBeNull();
  });

  it('closes the menu with its own button and with Escape', async () => {
    const user = userEvent.setup();
    await renderSection();
    const button = section().getByRole('button', { name: 'Actions for acme-digest' });
    const item = () => section().queryByRole('button', { name: 'Pause the job' });

    await user.click(button);
    expect(item()).toBeInTheDocument();
    // The press on the button is not a press outside the menu, which would
    // close it before the click opens it again.
    await user.click(button);
    expect(item()).toBeNull();

    // Escape closes the menu and goes no further: the app's own Escape
    // stops the turn of the chat on screen.
    const appEscape = vi.fn();
    document.addEventListener('keydown', appEscape);
    await user.click(button);
    await user.keyboard('{Escape}');
    document.removeEventListener('keydown', appEscape);
    expect(item()).toBeNull();
    expect(button).toHaveFocus();
    expect(appEscape).not.toHaveBeenCalled();

    await user.click(button);
    await user.click(screen.getByTestId('where'));
    expect(item()).toBeNull();
  });

  it('lets the reason of a refusal be dismissed', async () => {
    const user = userEvent.setup();
    mocks.calls.triggerCronJob = vi.fn(async () => {
      throw new Error('409: {"detail":"Nerve is shutting down."}');
    });
    await renderSection();

    await user.click(section().getByRole('button', { name: 'Run acme-digest now' }));
    expect(await section().findByRole('alert')).toHaveTextContent('Nerve is shutting down.');

    await user.click(section().getByRole('button', { name: 'Dismiss the error' }));
    expect(section().queryByRole('alert')).toBeNull();
  });

  it('offers a fresh chat only for a job that keeps one chat, and no run for a paused job', async () => {
    const user = userEvent.setup();
    await renderSection([
      job('digest', { session_mode: 'persistent' }), job('audit'), job('old', { enabled: false }),
    ]);

    await user.click(section().getByRole('button', { name: 'Actions for digest' }));
    expect(section().getByRole('button', { name: 'Start a fresh chat' })).toBeInTheDocument();
    await user.keyboard('{Escape}');
    await user.click(section().getByRole('button', { name: 'Actions for audit' }));
    expect(section().queryByRole('button', { name: 'Start a fresh chat' })).toBeNull();

    await user.click(section().getByRole('button', { name: '1 paused' }));
    expect(section().queryByRole('button', { name: 'Run old now' })).toBeNull();
    await user.click(section().getByRole('button', { name: 'Actions for old' }));
    expect(section().getByRole('button', { name: 'Resume the job' })).toBeInTheDocument();
  });

  it('opens the job on the Cron page from its menu', async () => {
    const user = userEvent.setup();
    await renderSection();

    await user.click(section().getByRole('button', { name: 'Actions for acme-digest' }));
    await user.click(section().getByRole('button', { name: 'Open on the Cron page' }));

    expect(where()).toBe('/cron');
    expect(useCronStore.getState().selectedJobId).toBe('acme-digest');
  });
});

describe('a list of many jobs', () => {
  const MANY: CronJob[] = [
    ...FEW,
    job('acme-report', running('acme-report', 40)),
    job('acme-sweep', succeeded('acme-sweep', 1, 'Nothing changed')),
    job('acme-watch', succeeded('acme-watch', 2, null)),
    job('acme-mirror', succeeded('acme-mirror', 7, 'Mirrored 3 files')),
  ];

  it('has no filters while the jobs are few', async () => {
    await renderSection();

    expect(section().queryByRole('button', { name: /^All\b/ })).toBeNull();
    expect(section().queryByText('Failing')).toBeNull();
  });

  it('pins the failing jobs on top, once', async () => {
    await renderSection(MANY);

    expect(section().getByText('Failing')).toBeInTheDocument();
    expect(section().getByText('All jobs')).toBeInTheDocument();
    expect(section().getAllByRole('link', { name: /^audit:/ })).toHaveLength(1);
  });

  it('filters to the jobs that run, the longest first', async () => {
    const user = userEvent.setup();
    await renderSection(MANY);

    expect(section().getByRole('button', { name: /^All/ })).toHaveTextContent('All10');
    await user.click(section().getByRole('button', { name: /^Running/ }));

    const names = section().getAllByRole('link').filter(a => a.getAttribute('href')!.startsWith('/chat/'))
      .map(a => a.getAttribute('aria-label'));
    expect(names).toEqual(['report: Running, 40m', 'build-1: Running, 5m']);
    expect(section().getByRole('button', { name: /^Running/ })).toHaveAttribute('aria-pressed', 'true');
  });

  it('shows all jobs again when the last job leaves the filter', async () => {
    const user = userEvent.setup();
    await renderSection(MANY);
    await user.click(section().getByRole('button', { name: /^Running/ }));
    expect(section().queryByRole('link', { name: /^digest:/ })).toBeNull();

    // Both runs have ended.
    mocks.calls.listCronJobs.mockResolvedValue({ jobs: MANY.map(j => ({ ...j, running: null })) });
    await act(() => useCronBoardStore.getState().load());

    expect(section().queryByRole('button', { name: /^Running/ })).toBeNull();
    expect(section().getByRole('button', { name: /^All/ })).toHaveAttribute('aria-pressed', 'true');
    expect(row('digest')).toBeInTheDocument();

    // A job starts a run later: the list does not go back to the filter by itself.
    mocks.calls.listCronJobs.mockResolvedValue({ jobs: MANY });
    await act(() => useCronBoardStore.getState().load());

    expect(section().getByRole('button', { name: /^Running/ })).toHaveAttribute('aria-pressed', 'false');
    expect(row('digest')).toBeInTheDocument();
  });

  it('filters to the failing and to the paused jobs', async () => {
    const user = userEvent.setup();
    await renderSection(MANY);

    await user.click(section().getByRole('button', { name: /^Failed/ }));
    expect(section().getAllByRole('link', { name: /^audit:/ })).toHaveLength(1);
    expect(section().queryByRole('link', { name: /^digest:/ })).toBeNull();

    await user.click(section().getByRole('button', { name: /^Paused/ }));
    expect(row('old')).toBeInTheDocument();
    expect(section().queryByRole('link', { name: /^audit:/ })).toBeNull();
  });
});

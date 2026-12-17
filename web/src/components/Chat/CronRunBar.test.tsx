import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { CronJob, CronLog } from '../../stores/cronStore';

const mocks = vi.hoisted(() => ({ calls: {} as Record<string, ReturnType<typeof vi.fn>> }));

vi.mock('../../api/client', () => ({
  api: new Proxy(mocks.calls, {
    get: (target, key: string) => (target[key] ??= vi.fn(async () => ({}))),
  }),
}));

const { useCronBoardStore } = await import('../../stores/cronBoardStore');
const { useCronStore } = await import('../../stores/cronStore');
const { CronRunBar } = await import('./CronRunBar');

// Half a minute more: the bar reads the clock in steps, so a span must not sit on the edge of a minute.
const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000 - 30_000).toISOString();
const ahead = (minutes: number) => new Date(Date.now() + minutes * 60_000 + 30_000).toISOString();
/** The chat of run `n` of the job: `cron:digest:<run id>`. */
const sid = (n: number) => `cron:digest:20300101-${String(n).padStart(6, '0')}-0a1b2c3d`;

function job(extra: Partial<CronJob> = {}): CronJob {
  return {
    id: 'digest', type: 'cron', kind: 'agent', schedule: '2h', description: 'Sends the digest', enabled: true,
    next_run: ahead(45), last_run: null, last_finished: null, failures: 0,
    stats_7d: { runs: 0, success: 0, error: 0, missed: 0 },
    ...extra,
  };
}

/** Run `n`: run 1 is the newest. Each took two minutes and ended `n` hours ago. */
function run(n: number, extra: Partial<CronLog> = {}): CronLog {
  return {
    id: 100 - n, job_id: 'digest', started_at: ago(n * 60 + 2), finished_at: ago(n * 60), status: 'success',
    output: null, error: null, session_id: sid(n), summary: `Sent ${n} items`, session_cost_usd: 0.4,
    ...extra,
  };
}

function Where() {
  return <output data-testid="where">{useLocation().pathname}</output>;
}

async function renderBar(session: string, logs: CronLog[], jobs: CronJob[] = [job()]) {
  mocks.calls.getCronLogs.mockResolvedValue({ logs, total: logs.length, empty: 0 });
  useCronBoardStore.setState({ jobs, loaded: true });
  render(
    <MemoryRouter initialEntries={['/chat/x']}>
      <CronRunBar jobId="digest" sessionId={session} />
      <Where />
    </MemoryRouter>,
  );
  await waitFor(() => expect(mocks.calls.getCronLogs).toHaveBeenCalled());
  await act(async () => {});
}

const bar = () => within(screen.getByTestId('cron-run-bar'));
const where = () => decodeURIComponent(screen.getByTestId('where').textContent!);
const bars = () => bar().queryAllByRole('link');

beforeEach(() => {
  Object.keys(mocks.calls).forEach(key => delete mocks.calls[key]);
  mocks.calls.getCronLogs = vi.fn(async () => ({ logs: [], total: 0, empty: 0 }));
  mocks.calls.listCronJobs = vi.fn(async () => ({ jobs: [job()] }));
  useCronBoardStore.setState({ jobs: [], loaded: false, chats: {}, busy: null, error: null });
  useCronStore.setState({ selectedJobId: null });
});

describe('the bar above the chat of a cron run', () => {
  it('tells when the job runs and when it runs next', async () => {
    await renderBar(sid(1), [run(1)]);

    expect(bar().getByText('Every 2h · next in 45m')).toBeInTheDocument();
    expect(bar().getByText('Every 2h · next in 45m').title).toBe('Sends the digest');
  });

  it('tells when the run on screen started, how long it took, what it cost and how it ended', async () => {
    await renderBar(sid(2), [run(1), run(2), run(3)]);

    const facts = bar().getByText(/Succeeded/).parentElement!;
    expect(facts).toHaveTextContent(/^(Today|Yesterday) \d\d:\d\d · 2m 0s · \$0\.40 · Succeeded$/);
    expect(mocks.calls.getCronLogs).toHaveBeenCalledWith('digest', 60);
  });

  it('tells why a run failed, and leaves out a cost of nothing', async () => {
    await renderBar(sid(1), [
      run(1, { status: 'error', error: 'turn failed: no access', summary: null, session_cost_usd: 0 }),
    ]);

    const facts = bar().getByText(/Failed/).parentElement!;
    expect(facts).toHaveTextContent(/· 2m 0s · Failed · no access$/);
    expect(facts).not.toHaveTextContent('$');
  });

  it('says of a run that somebody stopped that it was stopped and why, not that it failed', async () => {
    await renderBar(sid(1), [
      run(1, { status: 'stopped', error: 'turn interrupted: stopped by user', summary: null }),
    ]);

    const facts = bar().getByText(/Stopped/).parentElement!;
    expect(facts).toHaveTextContent(/· 2m 0s · \$0\.40 · Stopped · stopped by user$/);
    expect(bar().queryByText(/Failed|No result yet|Interrupted/)).toBeNull();
  });

  it('says of a run that Nerve stopped during that it was interrupted, not that it runs', async () => {
    // No result, from before the server started.
    await renderBar(sid(2), [
      run(2, { status: null, finished_at: null, summary: null, going: false, interrupted: true }),
    ]);

    expect(bar().getByText('Interrupted')).toBeInTheDocument();
    expect(bar().queryByText(/Running|so far/)).toBeNull();
  });

  it('says of a run that the server does not run only that it has no result yet', async () => {
    // Another process can be running it: the server knows no more.
    await renderBar(sid(2), [run(2, { status: null, finished_at: null, summary: null, going: false })]);

    expect(bar().getByText('No result yet')).toBeInTheDocument();
    expect(bar().queryByText(/Running|so far|Interrupted/)).toBeNull();
  });

  it('tells how long a run has been going', async () => {
    await renderBar(sid(1), [
      run(1, { started_at: ago(7), finished_at: null, status: null, summary: null, going: true }), run(2),
    ]);

    expect(bar().getByText('Running').parentElement)
      .toHaveTextContent(/^Running · started (Today|Yesterday) \d\d:\d\d · 7m so far$/);
  });
});

describe('the runs as bars', () => {
  it('shows a bar for each run, the oldest first, and marks the run on screen', async () => {
    await renderBar(sid(2), [run(1), run(2), run(3, { status: 'error', error: 'turn failed: boom', summary: null })]);

    expect(bars().map(a => decodeURIComponent(a.getAttribute('href')!))).toEqual(
      [3, 2, 1].map(n => `/chat/${sid(n)}`),
    );
    expect(bars().map(a => a.getAttribute('aria-current'))).toEqual([null, 'true', null]);
    expect(bars()[2].title).toMatch(/· 2m 0s · Sent 1 items$/);
    expect(bars()[0].title).toMatch(/· 2m 0s · boom$/);
  });

  it('shows the fourteen runs around the run on screen', async () => {
    const logs = Array.from({ length: 40 }, (_, i) => run(i + 1));

    await renderBar(sid(20), logs);

    expect(bars()).toHaveLength(14);
    expect(bars().some(a => a.getAttribute('aria-current') === 'true')).toBe(true);
    // Seven newer runs and six older ones stand around it.
    expect(decodeURIComponent(bars()[0].getAttribute('href')!)).toBe(`/chat/${sid(26)}`);
    expect(decodeURIComponent(bars()[13].getAttribute('href')!)).toBe(`/chat/${sid(13)}`);
  });

  it('leaves a run that never started without a bar', async () => {
    await renderBar(sid(1), [run(1), run(2, { status: 'missed', session_id: null }), run(3)]);

    expect(bars()).toHaveLength(2);
  });

  it('has no link to a run whose chat was deleted, and steps past it', async () => {
    const user = userEvent.setup();
    // The chat of run 2 is gone: the run has no cost, which only a chat has.
    await renderBar(sid(1), [run(1), run(2, { session_cost_usd: null }), run(3)]);

    expect(bars().map(a => a.getAttribute('href'))).toEqual(
      [sid(3), sid(1)].map(id => `/chat/${encodeURIComponent(id)}`),
    );
    await user.click(bar().getByRole('button', { name: 'Older run' }));
    expect(where()).toBe(`/chat/${sid(3)}`);
  });

  it('gives a run that was interrupted no length, so that the other bars keep theirs', async () => {
    // No result and no run in progress: Nerve stopped during it, fifty hours ago.
    await renderBar(sid(1), [
      run(1), run(50, { status: null, finished_at: null, summary: null, interrupted: true }),
    ]);

    const [never, latest] = bars();
    expect(never.title).toMatch(/interrupted$/);
    expect(latest.title).toMatch(/2m 0s · Sent 1 items$/);
    expect(parseInt(latest.style.height, 10)).toBeGreaterThan(parseInt(never.style.height, 10));
  });

  it('links a run that just started, before its chat has a cost', async () => {
    const user = userEvent.setup();
    // The run is in the run log a moment before its session is made.
    await renderBar(sid(2), [
      run(1, { status: null, finished_at: null, summary: null, going: true, session_cost_usd: null }), run(2),
    ]);

    expect(bars()).toHaveLength(2);
    await user.click(bar().getByRole('button', { name: 'Newer run' }));
    expect(where()).toBe(`/chat/${sid(1)}`);
  });

  it('steps to the older and to the newer run', async () => {
    const user = userEvent.setup();
    await renderBar(sid(2), [run(1), run(2), run(3)]);

    await user.click(bar().getByRole('button', { name: 'Older run' }));
    expect(where()).toBe(`/chat/${sid(3)}`);
    await user.click(bar().getByRole('button', { name: 'Newer run' }));
    expect(where()).toBe(`/chat/${sid(1)}`);
  });

  it('has nowhere to step from the ends', async () => {
    await renderBar(sid(1), [run(1)]);

    expect(bar().getByRole('button', { name: 'Older run' })).toBeDisabled();
    expect(bar().getByRole('button', { name: 'Newer run' })).toBeDisabled();
  });

  it('asks for a run from before the runs that were read by its chat', async () => {
    const old = run(900, { summary: 'Sent long ago' });
    mocks.calls.getCronLogs.mockImplementation(async (_job: string, limit: number) => (
      limit === 1 ? { logs: [old], total: 1, empty: 0 } : { logs: [run(1), run(2)], total: 2, empty: 0 }
    ));
    useCronBoardStore.setState({ jobs: [job()], loaded: true });
    render(<MemoryRouter><CronRunBar jobId="digest" sessionId={sid(900)} /></MemoryRouter>);

    await waitFor(() => expect(mocks.calls.getCronLogs).toHaveBeenCalledWith('digest', 1, 0, false, sid(900)));
    expect(await bar().findByText(/Succeeded/)).toBeInTheDocument();
    // The latest runs stay as bars, none of them marked.
    expect(bars()).toHaveLength(2);
    expect(bars().every(a => a.getAttribute('aria-current') === null)).toBe(true);
  });

  it('reads the runs again when a run of the job starts', async () => {
    await renderBar(sid(1), [run(1)]);
    mocks.calls.getCronLogs.mockClear();

    act(() => useCronBoardStore.setState({
      jobs: [job({ running: { runs: 1, started_at: ago(0), session_id: sid(0) } })],
    }));

    await waitFor(() => expect(mocks.calls.getCronLogs).toHaveBeenCalledTimes(1));
  });
});

describe('a job that keeps its runs in one chat', () => {
  it('shows the runs of the chat on screen, which are no links', async () => {
    const chat = sid(5);
    const logs = [1, 2, 3].map(n => run(n, { session_id: chat, session_cost_usd: 1.35 }));

    await renderBar(chat, logs, [job({ session_mode: 'persistent' })]);

    expect(mocks.calls.getCronLogs).toHaveBeenCalledWith('digest', 40, 0, false, chat);
    expect(bar().getByText(/^3 runs in this chat since (Today|Yesterday) \d\d:\d\d · \$1\.35$/)).toBeInTheDocument();
    expect(bars()).toHaveLength(0);
    expect(bar().queryByRole('button', { name: 'Older run' })).toBeNull();
  });
});

describe('another chat of a job that keeps its runs in one chat', () => {
  it('does not show the runs of the chat before it while its own are read', async () => {
    const jobs = [job({ session_mode: 'persistent' })];
    const first = sid(5);
    const second = sid(6);
    mocks.calls.getCronLogs.mockResolvedValue({
      logs: [1, 2, 3].map(n => run(n, { session_id: first, session_cost_usd: 1.35 })), total: 3, empty: 0,
    });
    useCronBoardStore.setState({ jobs, loaded: true });
    const page = (session: string) => (
      <MemoryRouter><CronRunBar jobId="digest" sessionId={session} /></MemoryRouter>
    );
    const view = render(page(first));
    expect(await bar().findByText(/^3 runs in this chat since/)).toBeInTheDocument();

    // The other chat of the job: its runs are on their way.
    let answer!: (value: unknown) => void;
    mocks.calls.getCronLogs.mockReturnValue(new Promise(resolve => { answer = resolve; }));
    view.rerender(page(second));

    expect(bar().queryByText(/runs? in this chat since/)).toBeNull();
    await act(async () => {
      answer({ logs: [run(1, { session_id: second, session_cost_usd: 0.2 })], total: 1, empty: 0 });
    });
    expect(bar().getByText(/^1 run in this chat since/)).toBeInTheDocument();
  });

  it('keeps the runs of a job with a chat for each run while the chat changes', async () => {
    mocks.calls.getCronLogs.mockResolvedValue({ logs: [run(1), run(2), run(3)], total: 3, empty: 0 });
    useCronBoardStore.setState({ jobs: [job()], loaded: true });
    const page = (session: string) => (
      <MemoryRouter><CronRunBar jobId="digest" sessionId={session} /></MemoryRouter>
    );
    const view = render(page(sid(2)));
    await waitFor(() => expect(bars()).toHaveLength(3));
    mocks.calls.getCronLogs.mockReturnValue(new Promise(() => {}));

    // The runs of the job are the runs of every one of its chats: the strip
    // stays, and marks the run of the chat that is on screen now.
    view.rerender(page(sid(3)));

    expect(bars()).toHaveLength(3);
    expect(bars().filter(a => a.getAttribute('aria-current') === 'true').map(a => a.getAttribute('href')))
      .toEqual([`/chat/${encodeURIComponent(sid(3))}`]);
  });
});

describe('the job in the bar', () => {
  it('runs now and pauses', async () => {
    const user = userEvent.setup();
    mocks.calls.triggerCronJob = vi.fn(() => new Promise(() => {}));
    mocks.calls.setCronJobEnabled = vi.fn(async () => ({ job_id: 'digest', enabled: false }));
    await renderBar(sid(1), [run(1)]);

    await user.click(bar().getByRole('button', { name: /Run now/ }));
    expect(mocks.calls.triggerCronJob).toHaveBeenCalledWith('digest');
    // The buttons are free again once the run has had time to start, not when it ends.
    await waitFor(() => expect(bar().getByRole('button', { name: 'Pause the job' })).toBeEnabled(), { timeout: 3000 });
    await user.click(bar().getByRole('button', { name: 'Pause the job' }));
    expect(mocks.calls.setCronJobEnabled).toHaveBeenCalledWith('digest', false);
  });

  it('offers to resume a paused job, and no run of it', async () => {
    await renderBar(sid(1), [run(1)], [job({ enabled: false })]);

    expect(bar().getByText('Every 2h · paused')).toBeInTheDocument();
    expect(bar().getByRole('button', { name: 'Resume the job' })).toBeInTheDocument();
    expect(bar().queryByRole('button', { name: /Run now/ })).toBeNull();
  });

  it('says why an action was refused', async () => {
    const user = userEvent.setup();
    mocks.calls.setCronJobEnabled = vi.fn(async () => {
      throw new Error('409: {"detail":"The job file is synced from the config repository."}');
    });
    await renderBar(sid(1), [run(1)]);

    await user.click(bar().getByRole('button', { name: 'Pause the job' }));

    expect(await bar().findByRole('alert')).toHaveTextContent('The job file is synced from the config repository.');

    await user.click(bar().getByRole('button', { name: 'Dismiss the error' }));
    expect(bar().queryByRole('alert')).toBeNull();
  });

  it('opens the job on the Cron page', async () => {
    const user = userEvent.setup();
    await renderBar(sid(1), [run(1)]);

    await user.click(bar().getByRole('button', { name: 'Open the job on the Cron page' }));

    expect(where()).toBe('/cron');
    expect(useCronStore.getState().selectedJobId).toBe('digest');
  });

  it('says that a job is gone from the job file, and still shows its runs', async () => {
    await renderBar(sid(1), [run(1), run(2)], []);

    expect(bar().getByText('This job is no longer in the job file')).toBeInTheDocument();
    expect(bar().queryByRole('button', { name: /Run now/ })).toBeNull();
    expect(bar().queryByRole('button', { name: 'Pause the job' })).toBeNull();
    expect(bars()).toHaveLength(2);
  });

  it('opens the Cron page without a job to select when the job is gone', async () => {
    const user = userEvent.setup();
    await renderBar(sid(1), [run(1)], []);

    await user.click(bar().getByRole('button', { name: 'Open the job on the Cron page' }));

    expect(where()).toBe('/cron');
    expect(useCronStore.getState().selectedJobId).toBeNull();
  });

  it('asks for the jobs itself on a page that has no session list', async () => {
    mocks.calls.getCronLogs.mockResolvedValue({ logs: [run(1)], total: 1, empty: 0 });
    render(<MemoryRouter><CronRunBar jobId="digest" sessionId={sid(1)} /></MemoryRouter>);

    await waitFor(() => expect(mocks.calls.listCronJobs).toHaveBeenCalled());
    expect(await bar().findByText('Every 2h · next in 45m')).toBeInTheDocument();
  });
});

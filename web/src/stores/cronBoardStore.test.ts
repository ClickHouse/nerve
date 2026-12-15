import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { CronJob } from './cronStore';

const api = {
  listCronJobs: vi.fn(),
  getCronChats: vi.fn(),
  triggerCronJob: vi.fn(),
  setCronJobEnabled: vi.fn(),
  rotateCronJob: vi.fn(),
};
vi.mock('../api/client', () => ({ api }));

type Board = typeof import('./cronBoardStore');
let board: Board;
const store = () => board.useCronBoardStore.getState();

function job(id: string, extra: Partial<CronJob> = {}): CronJob {
  return {
    id, type: 'cron', kind: 'agent', schedule: '1h', description: '', enabled: true,
    next_run: null, last_run: null, last_finished: null, failures: 0,
    stats_7d: { runs: 0, success: 0, error: 0, missed: 0 },
    ...extra,
  };
}

const going = (session: string, runs = 1) => ({ runs, started_at: '2030-01-01 10:00:00', session_id: session });

/** Let the promises of the store's calls settle. */
const settle = () => vi.advanceTimersByTimeAsync(0);

function setHidden(hidden: boolean) {
  Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden });
  document.dispatchEvent(new Event('visibilitychange'));
}

beforeEach(async () => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date('2030-01-01T12:00:00Z'));
  Object.values(api).forEach(mock => mock.mockReset());
  api.listCronJobs.mockResolvedValue({ jobs: [job('digest')] });
  api.getCronChats.mockResolvedValue({ chats: [] });
  // The store keeps its pace and its timer in the module: a fresh one for each test.
  vi.resetModules();
  board = await import('./cronBoardStore');
});

afterEach(() => {
  setHidden(false);
  vi.useRealTimers();
});

describe('loading the jobs', () => {
  it('keeps the jobs and says that they are loaded', async () => {
    expect(store().loaded).toBe(false);

    await store().load();

    expect(store().jobs.map(j => j.id)).toEqual(['digest']);
    expect(store().loaded).toBe(true);
  });

  it('takes an answer without a list as no jobs', async () => {
    api.listCronJobs.mockResolvedValue({});

    await store().load();

    expect(store().jobs).toEqual([]);
    expect(store().loaded).toBe(true);
  });

  it('keeps what it has when the request fails', async () => {
    const quiet = vi.spyOn(console, 'error').mockImplementation(() => {});
    await store().load();
    api.listCronJobs.mockRejectedValue(new Error('500: down'));

    await store().load();

    expect(store().jobs.map(j => j.id)).toEqual(['digest']);
    quiet.mockRestore();
  });

  it('asks once when two parts of a page ask in the same moment', async () => {
    store().ensure();
    store().ensure();
    await settle();
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);

    // The answer is in: a part that shows up now gets a fresh list.
    store().ensure();
    await settle();
    expect(api.listCronJobs).toHaveBeenCalledTimes(2);
  });

  it('asks again after a request that failed', async () => {
    const quiet = vi.spyOn(console, 'error').mockImplementation(() => {});
    api.listCronJobs.mockRejectedValueOnce(new Error('500: down'));
    store().ensure();
    await settle();

    store().ensure();
    await settle();

    expect(api.listCronJobs).toHaveBeenCalledTimes(2);
    expect(store().loaded).toBe(true);
    quiet.mockRestore();
  });

  it('lets the answer to a later request win over a slower earlier one', async () => {
    let first!: (value: unknown) => void;
    api.listCronJobs
      .mockReturnValueOnce(new Promise(resolve => { first = resolve; }))
      .mockResolvedValueOnce({ jobs: [job('new')] });

    const slow = store().load();
    await store().load();
    first({ jobs: [job('old')] });
    await slow;

    expect(store().jobs.map(j => j.id)).toEqual(['new']);
  });
});

describe('following the runs', () => {
  it('loads once for many changes, and not before its pace allows', async () => {
    await store().load();
    api.listCronJobs.mockClear();

    for (let i = 0; i < 20; i++) store().touch();
    await vi.advanceTimersByTimeAsync(board.BOARD_REFRESH_MS - 1);
    expect(api.listCronJobs).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);

    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });

  it('loads at once when the last load is long ago', async () => {
    await store().load();
    api.listCronJobs.mockClear();
    await vi.advanceTimersByTimeAsync(board.BOARD_REFRESH_MS * 3);

    store().touch();
    await settle();

    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });

  it('waits longer while the section is folded, and catches up when it is unfolded', async () => {
    await store().load();
    api.listCronJobs.mockClear();
    store().setQuiet(true);

    store().touch();
    await vi.advanceTimersByTimeAsync(board.BOARD_REFRESH_MS);
    expect(api.listCronJobs).not.toHaveBeenCalled();

    store().setQuiet(false);
    await settle();
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });

  it('does not load in a hidden tab, and loads when the tab shows again', async () => {
    await store().load();
    api.listCronJobs.mockClear();
    setHidden(true);

    store().touch();
    await vi.advanceTimersByTimeAsync(board.BOARD_QUIET_REFRESH_MS * 2);
    expect(api.listCronJobs).not.toHaveBeenCalled();

    setHidden(false);
    await settle();
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });

  it('shows a job as running as soon as the server says that its run started', async () => {
    api.listCronJobs.mockResolvedValue({ jobs: [job('digest'), job('audit')] });
    await store().load();
    api.listCronJobs.mockClear();

    store().noteRun('digest', true, 'cron:digest:20300101-120000-0a1b2c3d');

    const [digest, audit] = store().jobs;
    expect(digest.running).toEqual({
      runs: 1, started_at: '2030-01-01T12:00:00.000Z', session_id: 'cron:digest:20300101-120000-0a1b2c3d',
    });
    expect(audit.running).toBeFalsy();
    // The event tells nothing more: the list is asked again.
    await vi.advanceTimersByTimeAsync(board.BOARD_REFRESH_MS);
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });

  it('keeps a run that was announced while a list was on its way', async () => {
    await store().load();
    let answer!: (value: unknown) => void;
    api.listCronJobs.mockReturnValueOnce(new Promise(resolve => { answer = resolve; }));
    const onItsWay = store().load();

    // The list was asked for before the run started: it does not have it.
    await vi.advanceTimersByTimeAsync(50);
    store().noteRun('digest', true, 'cron:digest:x');
    answer({ jobs: [job('digest')] });
    await onItsWay;
    expect(store().jobs[0].running?.session_id).toBe('cron:digest:x');

    // A list that was asked for after the announcement knows better.
    await vi.advanceTimersByTimeAsync(board.BOARD_REFRESH_MS);
    expect(store().jobs[0].running).toBeFalsy();
  });

  it('does not bring back a run that has ended meanwhile', async () => {
    await store().load();
    let answer!: (value: unknown) => void;
    api.listCronJobs.mockReturnValueOnce(new Promise(resolve => { answer = resolve; }));
    const onItsWay = store().load();

    await vi.advanceTimersByTimeAsync(50);
    store().noteRun('digest', true, 'cron:digest:x');
    store().noteRun('digest', false);
    answer({ jobs: [job('digest')] });
    await onItsWay;

    expect(store().jobs[0].running).toBeFalsy();
  });

  it('leaves a job that is running already as it is', async () => {
    api.listCronJobs.mockResolvedValue({ jobs: [job('digest', { running: going('cron:digest:first') })] });
    await store().load();

    store().noteRun('digest', true, 'cron:digest:second');

    expect(store().jobs[0].running?.session_id).toBe('cron:digest:first');
  });

  it('asks again when a run has ended, and keeps the run on screen until the answer', async () => {
    api.listCronJobs.mockResolvedValue({ jobs: [job('digest', { running: going('cron:digest:x') })] });
    await store().load();
    api.listCronJobs.mockClear();
    api.listCronJobs.mockResolvedValue({ jobs: [job('digest')] });

    // The event tells that the run log has the end, not how the run ended.
    store().noteRun('digest', false);
    expect(store().jobs[0].running).toBeTruthy();
    await vi.advanceTimersByTimeAsync(board.BOARD_REFRESH_MS);

    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
    expect(store().jobs[0].running).toBeFalsy();
  });

  it('asks again for a job that the list does not have yet', async () => {
    await store().load();
    api.listCronJobs.mockClear();

    store().noteRun('new-job', true, 'cron:new-job:x');
    await vi.advanceTimersByTimeAsync(board.BOARD_REFRESH_MS);

    expect(store().jobs.map(j => j.id)).toEqual(['digest']);
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });

  it('asks an instance without a job far less often', async () => {
    api.listCronJobs.mockResolvedValue({ jobs: [] });
    await store().load();
    api.listCronJobs.mockClear();

    for (let passed = 30_000; passed < board.BOARD_IDLE_REFRESH_MS; passed += 30_000) {
      await vi.advanceTimersByTimeAsync(30_000);
      store().poll();
    }
    await settle();
    expect(api.listCronJobs).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(30_000);
    store().poll();
    await settle();
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });

  it('counts an instance with only source polls as one without a job', async () => {
    api.listCronJobs.mockResolvedValue({ jobs: [job('source:mail', { type: 'source', kind: 'source' })] });
    await store().load();
    api.listCronJobs.mockClear();

    await vi.advanceTimersByTimeAsync(30_000);
    store().poll();
    await settle();

    expect(api.listCronJobs).not.toHaveBeenCalled();
  });

  it('asks at its usual pace while there are jobs', async () => {
    await store().load();
    api.listCronJobs.mockClear();

    await vi.advanceTimersByTimeAsync(30_000);
    store().poll();
    await settle();

    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
  });
});

describe('the chats of an open job', () => {
  it('are loaded for the job and dropped when it is closed', async () => {
    api.getCronChats.mockResolvedValue({ chats: [{ session_id: 'cron:digest:a', runs: 1 }] });

    await store().loadChats('digest');
    expect(api.getCronChats).toHaveBeenCalledWith('digest', board.BOARD_CHATS);
    expect(store().chats.digest).toHaveLength(1);

    store().dropChats('digest');
    expect(store().chats).toEqual({});
  });

  it('are loaded again when the job starts or ends a run', async () => {
    await store().load();
    await store().loadChats('digest');
    api.getCronChats.mockClear();

    // The same state: nothing to ask.
    await store().load();
    expect(api.getCronChats).not.toHaveBeenCalled();

    api.listCronJobs.mockResolvedValue({ jobs: [job('digest', { running: going('cron:digest:b') }), job('audit', { running: going('cron:audit:a') })] });
    await store().load();

    // Only of the job that is open.
    expect(api.getCronChats.mock.calls).toEqual([['digest', board.BOARD_CHATS]]);
  });

  it('are loaded again when one of two runs that overlap ends', async () => {
    api.listCronJobs.mockResolvedValue({ jobs: [job('digest', { running: going('cron:digest:b', 2) })] });
    await store().load();
    await store().loadChats('digest');
    api.getCronChats.mockClear();

    // The run that started first has ended: the latest run is the same one.
    api.listCronJobs.mockResolvedValue({ jobs: [job('digest', { running: going('cron:digest:b', 1) })] });
    await store().load();

    expect(api.getCronChats).toHaveBeenCalledTimes(1);
  });

  it('follow the jobs that are open, with one request for each', async () => {
    store().showChats(['digest', 'audit']);
    // The same jobs again while the answers are on their way: nothing more to ask.
    store().showChats(['digest', 'audit']);
    await settle();
    expect(api.getCronChats.mock.calls.map(call => call[0])).toEqual(['digest', 'audit']);

    api.getCronChats.mockClear();
    store().showChats(['audit', 'report']);
    await settle();

    expect(api.getCronChats.mock.calls.map(call => call[0])).toEqual(['report']);
    expect(Object.keys(store().chats).sort()).toEqual(['audit', 'report']);
  });

  it('are asked for again after a request that failed', async () => {
    const quiet = vi.spyOn(console, 'error').mockImplementation(() => {});
    await store().load();
    api.getCronChats.mockRejectedValueOnce(new Error('500: down'));
    await store().loadChats('digest');
    expect(store().chats.digest).toBeUndefined();
    api.getCronChats.mockClear();

    // The job is the same as before: only the missing chats make the request.
    await store().load();
    await settle();

    expect(api.getCronChats).toHaveBeenCalledTimes(1);
    expect(store().chats.digest).toEqual([]);
    quiet.mockRestore();
  });

  it('are asked for once while the first answer is on its way', async () => {
    await store().load();
    api.getCronChats.mockReturnValue(new Promise(() => {}));
    store().showChats(['digest']);

    // The list is read meanwhile: the job has no chats yet, and a request for them.
    await store().load();
    await store().load();

    expect(api.getCronChats).toHaveBeenCalledTimes(1);
  });

  it('are not kept from an answer that comes after the job was closed', async () => {
    let answer!: (value: unknown) => void;
    api.getCronChats.mockReturnValue(new Promise(resolve => { answer = resolve; }));

    const request = store().loadChats('digest');
    store().dropChats('digest');
    answer({ chats: [{ session_id: 'cron:digest:a', runs: 1 }] });
    await request;

    expect(store().chats).toEqual({});
  });

  it('are those of the latest request, whichever answer comes last', async () => {
    let first!: (value: unknown) => void;
    api.getCronChats
      .mockReturnValueOnce(new Promise(resolve => { first = resolve; }))
      .mockResolvedValueOnce({ chats: [{ session_id: 'cron:digest:new', runs: 1 }] });

    const slow = store().loadChats('digest');
    await store().loadChats('digest');
    first({ chats: [{ session_id: 'cron:digest:old', runs: 1 }] });
    await slow;

    expect(store().chats.digest.map(chat => chat.session_id)).toEqual(['cron:digest:new']);
  });

  it('take an answer without a list as no chats', async () => {
    api.getCronChats.mockResolvedValue({});

    await store().loadChats('digest');

    expect(store().chats.digest).toEqual([]);
  });
});

describe('the actions on a job', () => {
  it('reads the list as soon as a run has had time to start, without waiting for its end', async () => {
    await store().load();
    api.listCronJobs.mockClear();
    api.triggerCronJob.mockReturnValue(new Promise(() => {}));

    void store().runNow('digest');
    expect(store().busy).toBe('digest');
    await vi.advanceTimersByTimeAsync(board.RUN_START_MS);

    // At once, not at the pace of the list: somebody waits to see the run.
    expect(store().busy).toBeNull();
    expect(api.triggerCronJob).toHaveBeenCalledWith('digest');
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);
    expect(store().error).toBeNull();
  });

  it('says why a run was refused', async () => {
    api.triggerCronJob.mockRejectedValue(new Error('409: {"detail":"Nerve is shutting down."}'));

    await store().runNow('digest');

    expect(store().error).toEqual({ jobId: 'digest', message: 'Nerve is shutting down.' });
    expect(store().busy).toBeNull();
  });

  it('does not call the end of a long request a failed start', async () => {
    let fail!: (reason: Error) => void;
    api.triggerCronJob.mockReturnValue(new Promise((_, reject) => { fail = reject; }));

    const run = store().runNow('digest');
    await vi.advanceTimersByTimeAsync(board.RUN_START_MS + 60_000);
    fail(new Error('504: Gateway Time-out'));
    await run;

    expect(store().error).toBeNull();
  });

  it('switches a job and loads the list, or says why not', async () => {
    api.setCronJobEnabled.mockResolvedValue({ job_id: 'digest', enabled: false });
    await store().setEnabled('digest', false);
    expect(api.setCronJobEnabled).toHaveBeenCalledWith('digest', false);
    expect(api.listCronJobs).toHaveBeenCalledTimes(1);

    api.setCronJobEnabled.mockRejectedValue(new Error('409: {"detail":"The file is synced."}'));
    await store().setEnabled('digest', true);
    expect(store().error).toEqual({ jobId: 'digest', message: 'The file is synced.' });

    store().clearError();
    expect(store().error).toBeNull();
  });

  it('starts a fresh chat of a persistent job, or says why not', async () => {
    api.rotateCronJob.mockResolvedValue({});
    await store().rotate('digest');
    expect(api.rotateCronJob).toHaveBeenCalledWith('digest');

    api.rotateCronJob.mockRejectedValue(new Error('boom'));
    await store().rotate('digest');
    expect(store().error).toEqual({ jobId: 'digest', message: 'A fresh chat could not be started.' });
  });
});

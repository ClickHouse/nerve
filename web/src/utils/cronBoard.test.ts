import { describe, expect, it } from 'vitest';
import type { CronJob } from '../stores/cronStore';
import {
  buildCronBoard, cronJobActivity, cronJobChat, cronJobOfChat, cronJobOfSession, cronJobState, cronLabels,
  cronRunState, shortCost, shortDuration, shortSpan, shortStart, shortUntil, spanMs,
} from './cronBoard';

function job(id: string, extra: Partial<CronJob> = {}): CronJob {
  return {
    id, type: 'cron', kind: 'agent', schedule: '1h', description: '', enabled: true,
    next_run: null, last_run: null, last_finished: null, failures: 0,
    stats_7d: { runs: 0, success: 0, error: 0, missed: 0 },
    ...extra,
  };
}

const going = { runs: 1, started_at: '2030-01-01 10:00:00', session_id: 'cron:x:now' };
const done = (status: 'success' | 'error', session = 'cron:x:before') => ({
  status, started_at: '2030-01-01 08:00:00', finished_at: '2030-01-01T08:01:00+00:00',
  summary: status === 'success' ? 'Two sent' : null,
  error: status === 'error' ? 'turn failed: boom' : null,
  session_id: session,
});

describe('the state of a job', () => {
  it('is the result of its latest finished run', () => {
    expect(cronJobState(job('a', { last_finished: done('success') }))).toBe('ok');
    expect(cronJobState(job('a', { last_finished: done('error') }))).toBe('failed');
    expect(cronJobState(job('a'))).toBe('never');
  });

  it('is running while a run goes on, whatever the run before it did', () => {
    expect(cronJobState(job('a', { running: going, last_finished: done('error') }))).toBe('running');
    // A missed row is the latest row, but it is no run that goes on.
    const missed = { status: 'missed' as const, started_at: '2030-01-01 10:00:00', finished_at: '2030-01-01 10:00:00' };
    expect(cronJobState(job('a', { last_run: missed, last_finished: done('success') }))).toBe('ok');
  });

  it('is running while an earlier run goes on, though the latest run has ended', () => {
    const latest = { status: 'success' as const, started_at: '2030-01-01 10:05:00', finished_at: '2030-01-01 10:06:00' };

    expect(cronJobState(job('a', { last_run: latest, running: going, last_finished: done('success') })))
      .toBe('running');
  });

  it('says of a workflow job that its run was started, not that the work is done', () => {
    expect(cronJobState(job('a', { kind: 'workflow', last_finished: done('success') }))).toBe('started');
    expect(cronJobState(job('a', { kind: 'workflow', last_finished: done('error') }))).toBe('failed');
  });

  it('is paused for a job that is switched off', () => {
    expect(cronJobState(job('a', { enabled: false, running: going }))).toBe('paused');
  });
});

describe('what tells that a job started or ended a run', () => {
  it('changes with each start and each end, also of a run that is not the latest', () => {
    const idle = job('a', { last_finished: done('success') });
    const one = { ...idle, running: going };
    const two = { ...idle, running: { ...going, runs: 2 } };
    const ended = { ...idle, last_finished: { ...done('success'), finished_at: '2030-01-01T10:30:00+00:00' } };

    const keys = [idle, one, two, ended].map(cronJobActivity);

    expect(new Set(keys).size).toBe(4);
    expect(cronJobActivity(idle)).toBe(cronJobActivity({ ...idle }));
    expect(cronJobActivity(undefined)).toBe('');
  });
});

describe('how a run of the run log stands', () => {
  it('is its result when it has one', () => {
    expect(cronRunState({ status: 'success' })).toBe('success');
    expect(cronRunState({ status: 'error', going: false })).toBe('error');
    expect(cronRunState({ status: 'missed' })).toBe('missed');
  });

  it('was stopped, not failed, when somebody stopped it', () => {
    expect(cronRunState({ status: 'stopped', going: false, interrupted: false })).toBe('stopped');
  });

  it('goes on only when the server says so', () => {
    expect(cronRunState({ status: null, going: true })).toBe('going');
    expect(cronRunState({ status: null, going: true, interrupted: false })).toBe('going');
  });

  it('was interrupted when the server says that Nerve stopped during it', () => {
    expect(cronRunState({ status: null, going: false, interrupted: true })).toBe('interrupted');
  });

  it('only has no result yet when the server knows no more: another process can run it', () => {
    expect(cronRunState({ status: null, going: false, interrupted: false })).toBe('open');
    expect(cronRunState({ status: null })).toBe('open');
  });
});

describe('the job of a session', () => {
  it('reads the job from the id of a cron session', () => {
    expect(cronJobOfSession('cron:digest')).toBe('digest');
    expect(cronJobOfSession('cron:digest:20300101-080000-0a1b2c3d')).toBe('digest');
    expect(cronJobOfSession('cron:digest:20300101-080000')).toBe('digest');
  });

  it('keeps a colon that belongs to the job id', () => {
    expect(cronJobOfSession('cron:ops:digest')).toBe('ops:digest');
    expect(cronJobOfSession('cron:ops:digest:20300101-080000-0a1b2c3d')).toBe('ops:digest');
  });

  it('is null for another session', () => {
    expect(cronJobOfSession('a1b2c3d4')).toBeNull();
    expect(cronJobOfSession('hook:deploy')).toBeNull();
    expect(cronJobOfSession('cron:')).toBeNull();
  });
});

describe('the job of a chat', () => {
  const nightly = job('nightly', {
    kind: 'workflow', last_finished: { ...done('success'), session_id: 'workflow:wfr-2' },
  });

  it('is named by the id of a cron session, whatever the jobs are', () => {
    expect(cronJobOfChat('cron:digest:20300101-080000-0a1b2c3d', [])).toBe('digest');
  });

  it('is found among the chats of the jobs for the chat of a workflow job', () => {
    expect(cronJobOfChat('workflow:wfr-2', [job('digest'), nightly])).toBe('nightly');
    // An earlier chat of the job, once the list has read the job's chats.
    expect(cronJobOfChat('workflow:wfr-1', [nightly])).toBeNull();
    expect(cronJobOfChat('workflow:wfr-1', [nightly], { nightly: [{ session_id: 'workflow:wfr-1' }] }))
      .toBe('nightly');
  });

  it('is null for a chat of no job, and for no chat', () => {
    expect(cronJobOfChat('a1b2c3d4', [nightly])).toBeNull();
    expect(cronJobOfChat('', [job('digest', { last_session_id: '' })])).toBeNull();
  });
});

describe('the chat that a job opens', () => {
  it('is the chat of the run that goes on, else of the latest result', () => {
    expect(cronJobChat(job('x', { running: going, last_finished: done('success') }))).toBe('cron:x:now');
    expect(cronJobChat(job('x', { last_finished: done('success') }))).toBe('cron:x:before');
    expect(cronJobChat(job('x', { last_session_id: 'cron:x' }))).toBe('cron:x');
    expect(cronJobChat(job('x'))).toBeNull();
  });

  it('is the latest chat that exists when the chat of the result was deleted', () => {
    const gone = { ...done('success'), session_id: null };

    expect(cronJobChat(job('x', { last_finished: gone, last_session_id: 'cron:x:kept' }))).toBe('cron:x:kept');
    // A run that goes on has no chat before its session is made.
    expect(cronJobChat(job('x', { running: { ...going, session_id: null }, last_finished: done('success') })))
      .toBe('cron:x:before');
  });
});

describe('the names in the list', () => {
  it('drop the first word that most jobs share', () => {
    const labels = cronLabels(['acme-build', 'acme-test', 'acme-deploy', 'nightly']);

    expect([...labels.values()]).toEqual(['build', 'test', 'deploy', 'nightly']);
  });

  it('stay whole with few jobs or without a shared word', () => {
    expect([...cronLabels(['acme-build', 'acme-test', 'acme-deploy']).values()])
      .toEqual(['acme-build', 'acme-test', 'acme-deploy']);
    expect([...cronLabels(['a-one', 'a-two', 'b-one', 'b-two']).values()])
      .toEqual(['a-one', 'a-two', 'b-one', 'b-two']);
  });

  it('keep the first word of a name that would become another job\'s name', () => {
    const labels = cronLabels(['acme-build', 'acme-test', 'acme-digest', 'digest', 'acme-']);

    expect(labels.get('acme-digest')).toBe('acme-digest');
    expect(labels.get('digest')).toBe('digest');
    expect(labels.get('acme-build')).toBe('build');
    // Nothing would be left of it.
    expect(labels.get('acme-')).toBe('acme-');
  });
});

describe('the rows of the cron section', () => {
  it('fold jobs whose ids differ in the number at the end into one row', () => {
    const board = buildCronBoard([
      job('lint'), job('build-slot-10'), job('report'), job('build-slot-2'), job('build-slot-3'),
    ]);

    expect(board.entries.map(e => (e.type === 'job' ? e.job.id : `${e.family.key}*`)))
      .toEqual(['lint', 'build-slot*', 'report']);
    const family = board.entries[1];
    // By number, not by text: 2, 3, 10.
    expect(family.type === 'family' && family.family.jobs.map(j => j.id))
      .toEqual(['build-slot-2', 'build-slot-3', 'build-slot-10']);
  });

  it('leave a single numbered job and a job that ends in a bare number as jobs', () => {
    const board = buildCronBoard([job('build-slot-1'), job('report-2030'), job('audit7'), job('audit8')]);

    expect(board.entries.every(e => e.type === 'job')).toBe(true);
  });

  it('keep source polls out and paused jobs apart', () => {
    const board = buildCronBoard([
      job('digest', { running: going }),
      job('audit', { last_finished: done('error') }),
      job('old-1', { enabled: false }), job('old-2', { enabled: false }),
      job('source:mail', { type: 'source', kind: 'source', running: going }),
    ]);

    expect(board.jobs.map(j => j.id)).toEqual(['digest', 'audit', 'old-1', 'old-2']);
    expect(board.entries.map(e => e.type === 'job' && e.job.id)).toEqual(['digest', 'audit']);
    expect(board.paused.map(j => j.id)).toEqual(['old-1', 'old-2']);
    expect(board.running.map(j => j.id)).toEqual(['digest']);
    expect(board.failed.map(j => j.id)).toEqual(['audit']);
  });

  it('name a family without the shared first word as well', () => {
    const board = buildCronBoard([
      job('acme-build-1'), job('acme-build-2'), job('acme-test'), job('acme-deploy'),
    ]);

    expect(board.labels.get('acme-build')).toBe('build');
    expect(board.labels.get('acme-build-2')).toBe('build-2');
  });

  it('tell the earliest next run of the jobs that are switched on', () => {
    const board = buildCronBoard([
      job('a', { next_run: '2030-01-01T12:00:00+00:00' }),
      job('b', { next_run: '2030-01-01T09:30:00+00:00' }),
      job('c', { enabled: false, next_run: '2030-01-01T08:00:00+00:00' }),
      job('d'),
    ]);

    expect(board.nextRun).toBe('2030-01-01T09:30:00+00:00');
    expect(buildCronBoard([job('d')]).nextRun).toBeNull();
  });
});

describe('the short forms', () => {
  it('give a span in one unit', () => {
    expect(shortSpan(-5)).toBe('now');
    expect(shortSpan(59_000)).toBe('now');
    expect(shortSpan(12 * 60_000)).toBe('12m');
    expect(shortSpan(3.9 * 3_600_000)).toBe('3h');
    expect(shortSpan(50 * 3_600_000)).toBe('2d');
  });

  it('give the time until a moment, and never "in now"', () => {
    expect(shortUntil(-5_000)).toBe('in <1m');
    expect(shortUntil(59_000)).toBe('in <1m');
    expect(shortUntil(12 * 60_000)).toBe('in 12m');
    expect(shortUntil(3 * 3_600_000)).toBe('in 3h');
  });

  it('give the length of a run', () => {
    expect(shortDuration(200)).toBe('1s');
    expect(shortDuration(45_000)).toBe('45s');
    expect(shortDuration(12 * 60_000 + 10_000)).toBe('12m');
    expect(shortDuration(65 * 60_000)).toBe('1h 5m');
  });

  it('give the time of day for a run of today and the day for an earlier one', () => {
    const now = new Date(2030, 0, 2, 15, 0, 0);

    expect(shortStart(new Date(2030, 0, 2, 8, 5, 0).toISOString(), now)).toBe('08:05');
    expect(shortStart(new Date(2030, 0, 1, 23, 0, 0).toISOString(), now)).toMatch(/Jan\s*1|1\s*Jan/);
  });

  it('give a cost', () => {
    expect(shortCost(0.4)).toBe('$0.40');
    expect(shortCost(13.919)).toBe('$13.92');
    expect(shortCost(128.4)).toBe('$128');
  });

  it('measure between two server times, of either form, or to now', () => {
    expect(spanMs('2030-01-01 08:00:00', '2030-01-01T08:01:30+00:00')).toBe(90_000);
    expect(spanMs('2030-01-01 08:00:00', null, Date.UTC(2030, 0, 1, 8, 0, 10))).toBe(10_000);
  });
});

import type { CronJob } from '../stores/cronStore';
import { parseTimestamp } from './dateGroups';

/**
 * What the session list shows of the cron jobs: one row for a job, not one
 * for each of its runs. This module derives the rows from the jobs of
 * `GET /api/cron/jobs`; `CronSection` draws them.
 */

/** What the row of a job says first. */
export type CronJobState = 'running' | 'ok' | 'started' | 'failed' | 'never' | 'paused';

/**
 * The state of a job: switched off, a run going on, or the result of its
 * latest finished run. A job with no finished run has never run.
 *
 * A workflow job's run only starts a workflow run, which goes on by itself
 * and reports by itself: its success says `started`, not that the work is
 * done well.
 */
export function cronJobState(job: CronJob): CronJobState {
  if (!job.enabled) return 'paused';
  if (job.running) return 'running';
  const done = job.last_finished;
  if (!done) return 'never';
  if (done.status === 'error') return 'failed';
  return job.kind === 'workflow' ? 'started' : 'ok';
}

/**
 * What changes when a job starts or ends a run. Whoever keeps runs of the
 * job (its chats in the list, the bars above its chat) reads them again
 * when this changes.
 */
export function cronJobActivity(job: CronJob | undefined): string {
  if (!job) return '';
  return [
    job.running?.runs ?? 0, job.running?.started_at ?? '',
    job.last_run?.started_at ?? '', job.last_finished?.finished_at ?? '',
  ].join('|');
}

/** How a run of the run log stands. */
export type CronRunState = 'going' | 'success' | 'error' | 'stopped' | 'missed' | 'interrupted' | 'open';

/**
 * The state of a run of the run log. A run that somebody stopped (`stopped`)
 * did not fail: nothing shows it as a failure. A run without a result goes on when
 * the server says so (`going`), or was left without one for good when Nerve
 * stopped during it (`interrupted`). Else it is `open`: it has no result
 * yet, and the server does not run it (another process can).
 */
export function cronRunState(
  run: { status: string | null; going?: boolean; interrupted?: boolean },
): CronRunState {
  if (
    run.status === 'success' || run.status === 'error'
    || run.status === 'stopped' || run.status === 'missed'
  ) return run.status;
  if (run.going) return 'going';
  return run.interrupted ? 'interrupted' : 'open';
}

/** What a run without a result says, where a result would stand. */
export const NO_RESULT_TEXT: Record<'interrupted' | 'open', { text: string; why: string }> = {
  interrupted: { text: 'interrupted', why: 'Nerve stopped during this run: it has no result' },
  open: { text: 'no result yet', why: 'This run has no result yet, and this Nerve does not run it: another process can' },
};

/** A run id as `new_cron_run_id` makes it, and the older one without the tail. */
const RUN_ID = /^\d{8}-\d{6}(-[0-9a-f]{8})?$/;

/**
 * The cron job that a session belongs to, from its id: `cron:<job>` or
 * `cron:<job>:<run id>`. A job id can hold colons itself, so only a run id
 * after the last colon is cut off. Null for another session.
 */
export function cronJobOfSession(sessionId: string): string | null {
  if (!sessionId.startsWith('cron:')) return null;
  const rest = sessionId.slice(5);
  const cut = rest.lastIndexOf(':');
  if (cut > 0 && RUN_ID.test(rest.slice(cut + 1))) return rest.slice(0, cut);
  return rest || null;
}

/**
 * The cron job that a chat belongs to. The id of a cron session names its
 * job. The chat of a workflow job (`workflow:<run id>`) does not: it is
 * looked for among the chats that the jobs are known to have, `chats` being
 * the chats that the list has read, by job id.
 */
export function cronJobOfChat(
  sessionId: string, jobs: CronJob[], chats: Record<string, { session_id: string }[]> = {},
): string | null {
  const named = cronJobOfSession(sessionId);
  if (named || !sessionId) return named;
  const owner = jobs.find(job => job.running?.session_id === sessionId
    || job.last_finished?.session_id === sessionId || job.last_run?.session_id === sessionId
    || job.last_session_id === sessionId
    || chats[job.id]?.some(chat => chat.session_id === sessionId));
  return owner?.id ?? null;
}

/**
 * The chat that a click on the job opens: of the run that goes on, else of
 * the latest result, else the latest chat of the job that exists.
 */
export function cronJobChat(job: CronJob): string | null {
  return job.running?.session_id ?? job.last_finished?.session_id ?? job.last_run?.session_id
    ?? job.last_session_id ?? null;
}

/** Jobs whose ids differ only in the number at their end, as one row. */
export interface CronFamily {
  /** The id without the number: `build-slot` of `build-slot-3`. */
  key: string;
  jobs: CronJob[];
}

export type CronBoardEntry =
  | { type: 'job'; job: CronJob }
  | { type: 'family'; family: CronFamily };

export interface CronBoard {
  /** The jobs that have chats: agent and workflow jobs, not the source polls. */
  jobs: CronJob[];
  /** The jobs that are switched on, families folded, in the order of the job list. */
  entries: CronBoardEntry[];
  running: CronJob[];
  failed: CronJob[];
  paused: CronJob[];
  /** The start of the earliest next run, or null. */
  nextRun: string | null;
  /** What a job or a family is called in the list, by job id and by family key. */
  labels: Map<string, string>;
}

const FAMILY = /^(.*\D)-(\d+)$/;

/** The key of the family a job id could belong to, and its number. */
function familyOf(id: string): { key: string; index: number } | null {
  const match = FAMILY.exec(id);
  return match ? { key: match[1], index: Number(match[2]) } : null;
}

/** With fewer jobs than this, no prefix is worth cutting. */
const MIN_JOBS_FOR_PREFIX = 4;

/**
 * The names of the jobs without the word they start with, when most of them
 * start with the same word (`acme-build`, `acme-test` ... → `build`, `test`).
 * The list is narrow, and a shared first word pushes the part that tells the
 * jobs apart out of it. A name is not cut when that would make it equal to
 * another name or leave it empty.
 */
export function cronLabels(names: string[]): Map<string, string> {
  const labels = new Map(names.map(name => [name, name]));
  if (names.length < MIN_JOBS_FOR_PREFIX) return labels;
  const counts = new Map<string, number>();
  for (const name of names) {
    const dash = name.indexOf('-');
    if (dash > 0) counts.set(name.slice(0, dash + 1), (counts.get(name.slice(0, dash + 1)) ?? 0) + 1);
  }
  let prefix = '';
  for (const [candidate, count] of counts) {
    if (count * 2 > names.length && count > (counts.get(prefix) ?? 0)) prefix = candidate;
  }
  if (!prefix) return labels;
  const cut = names.map(name => (name.startsWith(prefix) ? name.slice(prefix.length) : name));
  const taken = new Map<string, number>();
  for (const name of cut) taken.set(name, (taken.get(name) ?? 0) + 1);
  // A name keeps its first word when the rest is the name of another job.
  names.forEach((name, i) => {
    if (cut[i] && taken.get(cut[i]) === 1) labels.set(name, cut[i]);
  });
  return labels;
}

/** The rows of the cron section for the jobs of `GET /api/cron/jobs`. */
export function buildCronBoard(all: CronJob[]): CronBoard {
  const jobs = all.filter(job => job.kind !== 'source');
  const active = jobs.filter(job => job.enabled);
  const paused = jobs.filter(job => !job.enabled);

  const members = new Map<string, CronJob[]>();
  for (const job of active) {
    const family = familyOf(job.id);
    if (!family) continue;
    const list = members.get(family.key);
    if (list) list.push(job); else members.set(family.key, [job]);
  }
  const entries: CronBoardEntry[] = [];
  const placed = new Set<string>();
  for (const job of active) {
    const key = familyOf(job.id)?.key;
    const family = key ? members.get(key) : undefined;
    if (!key || !family || family.length < 2) {
      entries.push({ type: 'job', job });
    } else if (!placed.has(key)) {
      placed.add(key);
      const sorted = [...family].sort((a, b) => familyOf(a.id)!.index - familyOf(b.id)!.index);
      entries.push({ type: 'family', family: { key, jobs: sorted } });
    }
  }

  const names = [...jobs.map(job => job.id), ...placed];
  const starts = active.map(job => job.next_run).filter((t): t is string => !!t);
  return {
    jobs,
    entries,
    running: active.filter(job => cronJobState(job) === 'running'),
    failed: active.filter(job => cronJobState(job) === 'failed'),
    paused,
    nextRun: starts.length
      ? starts.reduce((a, b) => (parseTimestamp(a).getTime() <= parseTimestamp(b).getTime() ? a : b))
      : null,
    labels: cronLabels(names),
  };
}

/** A span of time in the fewest characters: `now`, `12m`, `3h`, `2d`. */
export function shortSpan(ms: number): string {
  const minutes = Math.floor(Math.max(0, ms) / 60000);
  if (minutes < 1) return 'now';
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h`;
  return `${Math.floor(hours / 24)}d`;
}

/** How long until a moment: `in <1m`, `in 12m`, `in 3h`. A moment that has passed is as near as can be. */
export function shortUntil(ms: number): string {
  return ms < 60000 ? 'in <1m' : `in ${shortSpan(ms)}`;
}

/** How long a run took: `45s`, `12m`, `1h 5m`. */
export function shortDuration(ms: number): string {
  const seconds = Math.max(0, Math.round(ms / 1000));
  if (seconds < 60) return `${Math.max(1, seconds)}s`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes}m`;
  return `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
}

/** The start of a run: the time of day for a run of today, else the day. */
export function shortStart(iso: string, now = new Date()): string {
  const date = parseTimestamp(iso);
  const today = date.getFullYear() === now.getFullYear()
    && date.getMonth() === now.getMonth() && date.getDate() === now.getDate();
  return today
    ? date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
    : date.toLocaleDateString([], { month: 'short', day: 'numeric' });
}

/** A cost in dollars: `$0.41`, `$13.92`, `$128`. */
export function shortCost(usd: number): string {
  return usd >= 100 ? `$${Math.round(usd)}` : `$${usd.toFixed(2)}`;
}

/** The time between two server timestamps in milliseconds; to now without an end. */
export function spanMs(start: string, end: string | null | undefined, now = Date.now()): number {
  return (end ? parseTimestamp(end).getTime() : now) - parseTimestamp(start).getTime();
}

import { useEffect, useMemo, useState, type ReactNode } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { api } from '../../api/client';
import { useCronBoardStore } from '../../stores/cronBoardStore';
import { useCronStore, type CronLog } from '../../stores/cronStore';
import { useNow } from '../../hooks/useNow';
import { parseTimestamp } from '../../utils/dateGroups';
import {
  cronJobActivity, cronRunState, NO_RESULT_TEXT, shortCost, shortSpan, shortUntil, spanMs,
} from '../../utils/cronBoard';
import { Button, IconButton } from '../ui';
import { ChevronLeft, ChevronRight, Clock, ExternalLink, Loader2, Pause, Play, X } from '../ui/icons';
import { describeSchedule, formatDuration } from '../Cron/utils';

/**
 * The bar above the chat of a cron run: which job it is, when it runs, and
 * its latest runs as bars, to step from one run's chat to the next without
 * the session list. A bar is as tall as its run was long; a failed run is red.
 *
 * A persistent job keeps many runs in one chat. Its bar shows the runs of the
 * chat on screen, and they are no links: they are all this chat.
 */

/** How many of a job's latest runs the bar reads, to find the run on screen among them. */
const RUNS_READ = 60;
/** How many bars the strip shows. */
const BARS = 14;
/** How many runs of one chat a persistent job's strip shows. */
const CHAT_BARS = 40;

/**
 * The chat of a run, when it can be opened. A session can be deleted, which
 * leaves the run without a cost. A run that goes on has its chat, also in
 * the moment before the session is made.
 */
const chatOf = (run: CronLog): string | null =>
  (run.session_id && (run.session_cost_usd != null || run.going) ? run.session_id : null);

/** What a run without a result says: null for a run that goes on or has one. */
function unended(run: CronLog): { text: string; why: string } | null {
  const state = cronRunState(run);
  return state === 'interrupted' || state === 'open' ? NO_RESULT_TEXT[state] : null;
}

/** How long a run took, or has taken so far. A run that has no result and does not go on took no time that is known. */
function runMs(run: CronLog, now: number): number {
  if (run.finished_at) return spanMs(run.started_at, run.finished_at);
  return cronRunState(run) === 'going' ? spanMs(run.started_at, null, now) : 0;
}

/** The runs of an answer of the run log; none when it has no list. */
const runsOf = (answer: { logs?: unknown } | null | undefined): CronLog[] =>
  (Array.isArray(answer?.logs) ? answer.logs as CronLog[] : []);

/** The error of a run without the words that every one starts with. */
const plainError = (error: string) => error.replace(/^turn (failed|interrupted):\s*/i, '');

const capitalized = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

/** The day and time of a run: "Today 08:30", "Yesterday 22:13", "Jan 1 05:00". */
function startText(iso: string, now: number): string {
  const date = parseTimestamp(iso);
  const day = (d: Date) => new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
  const days = Math.round((day(new Date(now)) - day(date)) / 86400000);
  const time = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
  const label = days === 0 ? 'Today' : days === 1 ? 'Yesterday'
    : date.toLocaleDateString([], { month: 'short', day: 'numeric' });
  return `${label} ${time}`;
}

/** The height of a bar in px for a run of `ms`, against the longest of the strip. */
function barHeight(ms: number, longest: number): number {
  return 5 + Math.round(19 * Math.sqrt(Math.max(0, ms) / Math.max(1, longest)));
}

function barTone(run: CronLog): string {
  if (cronRunState(run) === 'going') return 'bg-hue-emerald motion-safe:animate-pulse';
  if (run.status === 'error') return 'bg-hue-red';
  if (run.status === 'success') return 'bg-hue-emerald/40';
  return 'bg-text-faint/40';
}

export function CronRunBar({ jobId, sessionId }: { jobId: string; sessionId: string }) {
  const navigate = useNavigate();
  const job = useCronBoardStore(s => s.jobs.find(j => j.id === jobId));
  const loaded = useCronBoardStore(s => s.loaded);
  const busy = useCronBoardStore(s => s.busy === jobId);
  const error = useCronBoardStore(s => (s.error?.jobId === jobId ? s.error.message : null));
  const [read, setRead] = useState<{ of: string; runs: CronLog[] } | null>(null);
  const persistent = job?.session_mode === 'persistent';
  // What the runs that were read are the runs of: one chat for a persistent
  // job, the job for any other. The runs of another chat of a persistent
  // job are not this chat's: they are not shown while its own are read.
  const scope = persistent ? sessionId : '';
  const runs = read && read.of === scope ? read.runs : null;
  const now = useNow(15000);

  // The jobs come with the session list; a page without it asks for them itself.
  useEffect(() => {
    if (!useCronBoardStore.getState().loaded) useCronBoardStore.getState().ensure();
  }, []);

  // The runs are read again whenever a run of the job starts or ends.
  const activity = cronJobActivity(job);
  useEffect(() => {
    if (!loaded) return;
    let stale = false;
    const request = persistent
      ? api.getCronLogs(jobId, CHAT_BARS, 0, false, sessionId)
      : api.getCronLogs(jobId, RUNS_READ);
    request
      .then((answer) => {
        if (!stale) setRead({ of: persistent ? sessionId : '', runs: runsOf(answer) });
      })
      .catch((e) => console.error(`Failed to load the runs of cron job ${jobId}:`, e));
    return () => {
      stale = true;
    };
  }, [jobId, sessionId, persistent, loaded, activity]);

  // Newest first, as the server sends them. `at` is the run on screen.
  const list = useMemo(() => (runs ?? []).filter(run => run.status !== 'missed'), [runs]);
  const at = persistent ? 0 : list.findIndex(run => run.session_id === sessionId);

  // A run from before the runs that were read: it is asked for by its chat,
  // so the bar still says when it ran and how it ended.
  const [earlier, setEarlier] = useState<CronLog | null>(null);
  const beyond = !persistent && runs !== null && at < 0;
  useEffect(() => {
    if (!beyond) return;
    let stale = false;
    api.getCronLogs(jobId, 1, 0, false, sessionId)
      .then((answer) => {
        if (!stale) setEarlier(runsOf(answer)[0] ?? null);
      })
      .catch((e) => console.error(`Failed to load the run of chat ${sessionId}:`, e));
    return () => {
      stale = true;
    };
  }, [beyond, jobId, sessionId]);
  const current = at >= 0 ? list[at] : beyond && earlier?.session_id === sessionId ? earlier : undefined;

  // The bars: the runs of this chat, or the 14 runs around the one on screen.
  const from = persistent ? 0 : Math.max(0, Math.min(Math.max(at, 0) - Math.floor(BARS / 2), list.length - BARS));
  const shown = persistent ? list : list.slice(from, from + BARS);
  const longest = Math.max(1, ...shown.map(run => runMs(run, now)));
  const older = !persistent && at >= 0 ? list.slice(at + 1).find(chatOf) : undefined;
  const newer = !persistent && at > 0 ? [...list.slice(0, at)].reverse().find(chatOf) : undefined;
  const chat = (run: CronLog) => `/chat/${encodeURIComponent(run.session_id!)}`;

  const openCronPage = () => {
    // A job that is gone from the job file has nothing to select there.
    if (job) useCronStore.getState().selectJob(jobId);
    navigate('/cron');
  };

  let when: string;
  if (!job) when = loaded ? 'This job is no longer in the job file' : '';
  else if (!job.enabled) when = `${describeSchedule(job.schedule)} · paused`;
  else {
    const next = job.next_run ? ` · next ${shortUntil(parseTimestamp(job.next_run).getTime() - now)}` : '';
    when = `${describeSchedule(job.schedule)}${next}`;
  }

  let facts: ReactNode = null;
  if (persistent && list.length > 0) {
    const first = list[list.length - 1];
    const cost = list[0].session_cost_usd;
    facts = (
      <>
        {list.length === CHAT_BARS ? `The last ${CHAT_BARS} runs` : `${list.length} run${list.length === 1 ? '' : 's'}`}
        {' in this chat since '}{startText(first.started_at, now)}
        {!!cost && ` · ${shortCost(cost)}`}
        {cronRunState(list[0]) === 'going' && <span className="text-hue-emerald"> · running</span>}
      </>
    );
  } else if (current) {
    const cost = current.session_cost_usd;
    facts = cronRunState(current) === 'going' ? (
      <>
        <span className="text-hue-emerald">Running</span>
        {` · started ${startText(current.started_at, now)} · ${shortSpan(spanMs(current.started_at, null, now))} so far`}
      </>
    ) : (
      <>
        {startText(current.started_at, now)}
        {current.finished_at && ` · ${formatDuration(current.started_at, current.finished_at)}`}
        {!!cost && ` · ${shortCost(cost)}`}
        {' · '}
        {current.status === 'error'
          ? <span className="text-hue-red">Failed{current.error ? ` · ${plainError(current.error)}` : ''}</span>
          : current.status === 'success' ? <span className="text-hue-emerald">Succeeded</span>
            : current.status === 'stopped'
              ? <span>Stopped{current.error ? ` · ${plainError(current.error)}` : ''}</span>
              : <span title={unended(current)?.why}>{capitalized(unended(current)?.text ?? '')}</span>}
      </>
    );
  }

  const strip = shown.length > 0 && (
    <div className="flex items-end gap-1.5 min-w-0">
      {!persistent && (
        <IconButton label="Older run" size="xs" disabled={!older} onClick={() => older && navigate(chat(older))}>
          <ChevronLeft size={14} />
        </IconButton>
      )}
      <div className={`flex items-end h-7 px-0.5 pb-0.5 ${persistent ? 'gap-0.5' : 'gap-[3px]'}`}>
        {[...shown].reverse().map(run => {
          const said = run.status === 'error' && run.error ? plainError(run.error)
            : run.status === 'stopped' ? 'stopped' : run.summary;
          const took = cronRunState(run) === 'going' ? 'running'
            : run.finished_at ? formatDuration(run.started_at, run.finished_at) : unended(run)?.text ?? '';
          const title = `${startText(run.started_at, now)} · ${took}${said ? ` · ${said}` : ''}`;
          const style = { height: barHeight(runMs(run, now), longest) };
          // No link for the runs of one chat, and for a run whose chat is gone.
          if (persistent || !chatOf(run)) {
            return (
              <span
                key={run.id}
                title={title}
                style={style}
                className={`rounded-t-sm ${persistent ? 'w-1' : 'w-[7px]'} ${barTone(run)}`}
              />
            );
          }
          const selected = run.session_id === sessionId;
          return (
            <Link
              key={run.id}
              to={chat(run)}
              title={title}
              aria-label={title}
              aria-current={selected ? 'true' : undefined}
              style={style}
              className={`w-[7px] rounded-t-sm transition-colors ${barTone(run)} ${
                selected
                  ? 'outline outline-[1.5px] outline-offset-[1.5px] outline-accent'
                  : 'hover:bg-hue-emerald'
              }`}
            />
          );
        })}
      </div>
      {!persistent && (
        <IconButton label="Newer run" size="xs" disabled={!newer} onClick={() => newer && navigate(chat(newer))}>
          <ChevronRight size={14} />
        </IconButton>
      )}
      {facts && (
        <div className="ml-1.5 pb-1 min-w-0 truncate text-xs text-text-muted tabular-nums">{facts}</div>
      )}
    </div>
  );

  // One row where there is room: the runs on the left, the job on the right.
  // The chat's header already names the job, so the bar does not repeat it.
  return (
    <div className="shrink-0 border-b border-border-subtle bg-surface px-5 py-2" data-testid="cron-run-bar">
      <div className="flex flex-wrap items-end justify-between gap-x-5 gap-y-1.5">
        {strip}
        <div className="ml-auto flex items-center gap-1.5 min-w-0">
          <Clock size={12} className="shrink-0 text-text-faint" aria-hidden="true" />
          {when && (
            <span className="min-w-0 truncate text-xs text-text-faint" title={job?.description || undefined}>{when}</span>
          )}
          {job && job.enabled && (
            <Button
              variant="secondary"
              size="xs"
              disabled={busy}
              onClick={() => void useCronBoardStore.getState().runNow(jobId)}
              className="ml-1.5"
            >
              {busy ? <Loader2 size={11} className="animate-spin" /> : <Play size={11} />}
              <span>Run now</span>
            </Button>
          )}
          {job && (
            <IconButton
              label={job.enabled ? 'Pause the job' : 'Resume the job'}
              size="xs"
              disabled={busy}
              onClick={() => void useCronBoardStore.getState().setEnabled(jobId, !job.enabled)}
            >
              {job.enabled ? <Pause size={13} /> : <Play size={13} />}
            </IconButton>
          )}
          <IconButton label="Open the job on the Cron page" size="xs" onClick={openCronPage}>
            <ExternalLink size={13} />
          </IconButton>
        </div>
      </div>
      {error && (
        <p role="alert" className="mt-1 flex items-start gap-1.5 text-xs text-hue-red">
          <span className="min-w-0">{error}</span>
          <button
            type="button"
            onClick={() => useCronBoardStore.getState().clearError()}
            title="Dismiss"
            aria-label="Dismiss the error"
            className="shrink-0 mt-0.5 text-text-faint hover:text-text-secondary cursor-pointer"
          >
            <X size={12} />
          </button>
        </p>
      )}
    </div>
  );
}

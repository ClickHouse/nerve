import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode, type RefObject } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { useShallow } from 'zustand/react/shallow';
import {
  Check, ChevronDown, ChevronRight, CircleDashed, ExternalLink, Loader2, MessageSquare,
  MoreHorizontal, Pause, Play, RotateCw, Square, X,
} from '../ui/icons';
import { useCronBoardStore } from '../../stores/cronBoardStore';
import { useCronStore, type CronChat, type CronJob } from '../../stores/cronStore';
import { useNow } from '../../hooks/useNow';
import { parseTimestamp } from '../../utils/dateGroups';
import {
  buildCronBoard, cronJobChat, cronJobOfChat, cronJobState, cronRunState, NO_RESULT_TEXT, shortCost,
  shortDuration, shortSpan, shortStart, shortUntil, spanMs, type CronFamily, type CronJobState,
} from '../../utils/cronBoard';
import { describeSchedule } from '../Cron/utils';

/**
 * The cron jobs in the session list: one row for a job, with what its latest
 * run did, and its chats under it. Jobs whose names differ only in a number
 * fold into one row with a bar for each of them.
 *
 * It replaces the flat list of every run's session, where each run of a job
 * had the job's name as its title and nothing told two of them apart.
 */

const OPEN_KEY = 'nerve_cron_section_open';
const FAMILIES_KEY = 'nerve_cron_open_families';

/** With more jobs than this the list has filters, and failing jobs are pinned on top. */
const MANY_JOBS = 8;

type Filter = 'all' | 'running' | 'failed' | 'paused';

function readOpen(): boolean {
  try {
    return localStorage.getItem(OPEN_KEY) !== '0';
  } catch {
    return true;
  }
}

function readFamilies(): Set<string> {
  try {
    const parsed: unknown = JSON.parse(localStorage.getItem(FAMILIES_KEY) || '[]');
    return new Set(Array.isArray(parsed) ? parsed.filter((x): x is string => typeof x === 'string') : []);
  } catch {
    return new Set();
  }
}

function store(key: string, value: string): void {
  try {
    localStorage.setItem(key, value);
  } catch {
    // Storage is full or off: the state lasts as long as the page.
  }
}

/** The error of a run without the words that every one starts with. */
function plainError(error: string | null | undefined): string {
  return (error || 'Failed').replace(/^turn (failed|interrupted):\s*/i, '');
}

/** The dot of a run that goes on: the same one as a running session's. */
function RunningDot({ small = false }: { small?: boolean }) {
  return (
    <span role="img" aria-label="Running" className={`relative flex shrink-0 ${small ? 'h-1.5 w-1.5' : 'h-2 w-2'}`}>
      <span className="motion-safe:animate-ping absolute inline-flex h-full w-full rounded-full bg-hue-emerald opacity-75" />
      <span className="relative inline-flex h-full w-full rounded-full bg-hue-emerald" />
    </span>
  );
}

const STATE_LABELS: Record<CronJobState, string> = {
  running: 'Running',
  ok: 'The last run succeeded',
  // A workflow job: the run it started goes on, and reports, by itself.
  started: 'The last run started its workflow run',
  failed: 'The last run failed',
  never: 'No run yet',
  paused: 'Paused',
};

/** The mark in front of a job: its state. */
function StateMark({ state }: { state: CronJobState }) {
  if (state === 'running') return <RunningDot />;
  const icon = state === 'ok' ? <Check size={12} strokeWidth={2.4} className="text-hue-emerald/70" />
    : state === 'started' ? <Play size={10} className="text-text-faint" />
    : state === 'failed' ? <X size={12} strokeWidth={2.6} className="text-hue-red" />
      : state === 'paused' ? <Pause size={11} className="text-text-faint" />
        : <CircleDashed size={11} className="text-text-faint" />;
  return <span role="img" aria-label={STATE_LABELS[state]} className="flex shrink-0">{icon}</span>;
}

const ROW = 'flex gap-2 px-3 py-1.5 in-data-[layout=page]:py-3 mx-1 rounded-md text-xs in-data-[layout=page]:text-sm leading-tight transition-colors no-underline cursor-pointer';
/** A button beside a job's row: small in the column, a finger wide on the phone's page. */
const ROW_ACTION = 'h-[18px] w-[18px] in-data-[layout=page]:h-7 in-data-[layout=page]:w-7 grid place-items-center rounded text-text-faint hover:text-text-secondary hover:bg-surface-hover cursor-pointer';
const ROW_IDLE = 'text-text-muted hover:bg-surface-raised hover:text-text-secondary';
const ROW_ACTIVE = 'bg-accent/10 text-text';

/** One bar for each job of a family: lit while the job runs, red when its last run failed. */
function FamilyStrip({ jobs }: { jobs: CronJob[] }) {
  if (jobs.length > 32) return null;
  const thin = jobs.length > 16;
  return (
    <span aria-hidden="true" className={`shrink-0 flex items-center ${thin ? 'gap-px' : 'gap-0.5'}`}>
      {jobs.map((job, i) => {
        const state = cronJobState(job);
        const tone = state === 'running' ? 'bg-hue-emerald motion-safe:animate-pulse'
          : state === 'failed' ? 'bg-hue-red'
            : state === 'never' ? 'ring-1 ring-inset ring-text-faint/50'
              : 'bg-text-faint/40';
        return (
          <span
            key={job.id}
            className={`h-[11px] rounded-[1px] ${thin ? 'w-0.5' : 'w-[3px]'} ${tone}`}
            style={state === 'running' ? { animationDelay: `${(i * 170) % 2000}ms` } : undefined}
          />
        );
      })}
    </span>
  );
}

function MenuItem({ icon, onClick, children }: { icon: ReactNode; onClick: () => void; children: ReactNode }) {
  return (
    <button
      type="button"
      onClick={onClick}
      className="w-full flex items-center gap-2.5 px-3 py-1.5 text-left text-sm text-text-muted hover:bg-surface-hover hover:text-text-secondary cursor-pointer"
    >
      {icon}
      {children}
    </button>
  );
}

/** What a job's row can do, behind its "..." button. */
function JobMenu({ job, anchor, onClose, onOpenCronPage }: {
  job: CronJob;
  /** The button that opens the menu: a press on it is its own, not one outside. */
  anchor: RefObject<HTMLElement | null>;
  onClose: () => void;
  onOpenCronPage: (jobId: string) => void;
}) {
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const close = (e: MouseEvent) => {
      const target = e.target as Node;
      if (ref.current?.contains(target) || anchor.current?.contains(target)) return;
      onClose();
    };
    const escape = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      // The key closes the menu and nothing else: it must not reach the
      // global Escape, which stops the turn of the chat on screen.
      e.preventDefault();
      e.stopPropagation();
      onClose();
      anchor.current?.focus();
    };
    document.addEventListener('mousedown', close);
    document.addEventListener('keydown', escape, true);
    return () => {
      document.removeEventListener('mousedown', close);
      document.removeEventListener('keydown', escape, true);
    };
  }, [onClose, anchor]);
  const { runNow, setEnabled, rotate } = useCronBoardStore.getState();
  const act = (action: () => unknown) => () => {
    onClose();
    void action();
  };
  return (
    <div
      ref={ref}
      className="absolute right-2 top-7 z-50 min-w-[176px] bg-surface-raised border border-border-subtle rounded-lg shadow-xl py-1"
    >
      {job.enabled && (
        <MenuItem icon={<Play size={14} />} onClick={act(() => runNow(job.id))}>Run now</MenuItem>
      )}
      {job.enabled && job.session_mode === 'persistent' && (
        <MenuItem icon={<RotateCw size={14} />} onClick={act(() => rotate(job.id))}>Start a fresh chat</MenuItem>
      )}
      <MenuItem
        icon={job.enabled ? <Pause size={14} /> : <Play size={14} />}
        onClick={act(() => setEnabled(job.id, !job.enabled))}
      >
        {job.enabled ? 'Pause the job' : 'Resume the job'}
      </MenuItem>
      <MenuItem icon={<ExternalLink size={14} />} onClick={act(() => onOpenCronPage(job.id))}>
        Open on the Cron page
      </MenuItem>
    </div>
  );
}

/** One chat of a job: a run, or all the runs that a persistent job kept in one chat. */
function ChatRow({ chat, active, deep, now, workflow, onSelect }: {
  chat: CronChat;
  active: boolean;
  /** Under a job that is itself under a family. */
  deep: boolean;
  now: number;
  /** A chat of a workflow job: its run only started the workflow run. */
  workflow: boolean;
  onSelect?: () => void;
}) {
  const state = cronRunState(chat);
  const going = state === 'going';
  const failed = state === 'error';
  // Somebody stopped the run: it did not fail.
  const stopped = state === 'stopped';
  // A run without a result that does not go on here: Nerve stopped during
  // it, or another process has it.
  const unended = state === 'interrupted' || state === 'open' ? NO_RESULT_TEXT[state] : null;
  const many = chat.runs > 1;
  const text = going ? 'running'
    : failed ? plainError(chat.error)
      : stopped ? 'stopped'
        : unended ? unended.text
        : many ? `${chat.runs} runs${chat.summary ? ` · last: ${chat.summary}` : ''}`
          : workflow ? 'workflow run started'
            : chat.summary || '';
  const took = going ? shortSpan(spanMs(chat.started_at, null, now))
    : chat.finished_at && !workflow ? shortDuration(spanMs(chat.started_at, chat.finished_at)) : '';
  const right = many && chat.cost_usd != null ? shortCost(chat.cost_usd) : took;
  const mark = going ? <RunningDot small />
    : failed ? <X size={11} strokeWidth={2.6} className="text-hue-red" />
      : stopped ? <Square size={8} className="text-text-faint" />
        : unended ? <CircleDashed size={10} className="text-text-faint" />
        : many ? <MessageSquare size={11} className="text-text-faint" />
          : workflow ? <Play size={9} className="text-text-faint" />
            : <Check size={11} strokeWidth={2.4} className="text-hue-emerald/70" />;
  const said = unended ? unended.why
    : stopped && chat.error ? `stopped · ${plainError(chat.error)}` : text;
  return (
    <Link
      to={`/chat/${encodeURIComponent(chat.session_id)}`}
      onClick={onSelect}
      title={[said, took && `took ${took}`, chat.cost_usd != null && shortCost(chat.cost_usd)].filter(Boolean).join(' · ')}
      className={`flex items-center gap-1.5 py-1 in-data-[layout=page]:py-2.5 pr-3 mx-1 rounded-md text-2xs in-data-[layout=page]:text-xs leading-tight transition-colors no-underline cursor-pointer ${
        active ? ROW_ACTIVE : ROW_IDLE
      }`}
      style={{ paddingLeft: deep ? 47 : 33 }}
    >
      <span className="shrink-0 w-3 flex justify-center">{mark}</span>
      <span className={`shrink-0 tabular-nums ${active ? '' : 'text-text-muted'}`}>
        {shortStart(many ? chat.first_started_at : chat.started_at, new Date(now))}
      </span>
      <span className={`flex-1 min-w-0 truncate ${failed ? 'text-hue-red' : 'text-text-faint'}`}>{text}</span>
      <span className="shrink-0 tabular-nums text-text-faint">{right}</span>
    </Link>
  );
}

function JobRow({ job, label, now, activeSession, mine, open, deep = false, onToggle, onOpen, onSelect, onOpenCronPage }: {
  job: CronJob;
  label: string;
  now: number;
  activeSession: string;
  /** The chat on screen is one of this job's. */
  mine: boolean;
  /** Its chats are listed under it. */
  open: boolean;
  /** Under a family: indented one step. */
  deep?: boolean;
  onToggle: (jobId: string) => void;
  onOpen: (jobId: string) => void;
  onSelect?: () => void;
  onOpenCronPage: (jobId: string) => void;
}) {
  const [menuOpen, setMenuOpen] = useState(false);
  const menuButton = useRef<HTMLButtonElement>(null);
  const chats = useCronBoardStore(s => s.chats[job.id]);
  const busy = useCronBoardStore(s => s.busy === job.id);
  const error = useCronBoardStore(s => (s.error?.jobId === job.id ? s.error.message : null));
  const closeMenu = useCallback(() => setMenuOpen(false), []);

  const state = cronJobState(job);
  const chat = cronJobChat(job);
  const done = job.last_finished;

  let when = '';
  let whenTitle = '';
  if (state === 'running' && job.running) {
    when = shortSpan(spanMs(job.running.started_at, null, now));
    whenTitle = `Running since ${parseTimestamp(job.running.started_at).toLocaleTimeString()}${
      job.running.runs > 1 ? ` · ${job.running.runs} runs go on` : ''
    }`;
  } else if (state === 'paused') {
    when = 'off';
  } else if (state === 'never') {
    when = job.next_run ? shortUntil(parseTimestamp(job.next_run).getTime() - now) : '';
    whenTitle = job.next_run ? `First run ${parseTimestamp(job.next_run).toLocaleString()}` : '';
  } else if (done) {
    const end = done.finished_at ?? done.started_at;
    when = shortSpan(spanMs(end, null, now));
    whenTitle = `The last run ended ${parseTimestamp(end).toLocaleString()}`;
  }

  const failures = job.failures ?? 0;
  const line = state === 'failed'
    ? `${failures > 1 ? `Failed ${failures} runs in a row · ` : ''}${plainError(done?.error)}`
    : state === 'ok' ? done?.summary || '' : '';

  return (
    <>
      <div className="group/job relative">
        <Link
          to={chat ? `/chat/${encodeURIComponent(chat)}` : '/cron'}
          onClick={(e) => {
            if (!chat) {
              // No run yet: the job's own page says when the first one comes.
              e.preventDefault();
              onOpenCronPage(job.id);
              return;
            }
            if (chat === activeSession) {
              // Its latest chat is on screen already: fold or unfold its chats.
              e.preventDefault();
              onToggle(job.id);
              return;
            }
            onOpen(job.id);
            onSelect?.();
          }}
          aria-expanded={chat ? open : undefined}
          // The name first, then the state: the mark stands in front of the name only for the eye.
          aria-label={`${label}: ${STATE_LABELS[state]}${when ? `, ${when}` : ''}${line ? `. ${line}` : ''}`}
          title={`${job.id} · ${describeSchedule(job.schedule)}${job.description ? `\n${job.description}` : ''}`}
          className={`${ROW} items-start ${mine && !open ? ROW_ACTIVE : mine ? 'text-text hover:bg-surface-raised' : ROW_IDLE}`}
          style={deep ? { paddingLeft: 26 } : undefined}
        >
          <span className="shrink-0 w-[13px] h-4 flex items-center justify-center">
            <StateMark state={state} />
          </span>
          <span className="flex-1 min-w-0">
            <span className="flex items-center gap-1.5 h-4">
              <span className="flex-1 min-w-0 truncate">{label}</span>
              <span
                title={whenTitle || undefined}
                className={`shrink-0 text-2xs in-data-[layout=page]:text-xs tabular-nums ${
                  menuOpen ? 'invisible' : 'group-hover/job:invisible group-focus-within/job:invisible in-data-[layout=page]:visible in-data-[layout=page]:mr-14'
                } ${state === 'running' ? 'text-hue-emerald' : 'text-text-faint'}`}
              >
                {when}
              </span>
            </span>
            {line && (
              <span className={`block truncate text-2xs in-data-[layout=page]:text-xs leading-tight mt-0.5 ${
                state === 'failed' ? 'text-hue-red' : 'text-text-faint'
              }`}>
                {line}
              </span>
            )}
          </span>
        </Link>
        {/* Beside the link, not inside it: a button in a link is no valid control. */}
        <span className={`absolute right-2 top-1 items-center gap-0.5 ${
          menuOpen ? 'flex' : 'hidden group-hover/job:flex group-focus-within/job:flex in-data-[layout=page]:flex'
        }`}>
          {job.enabled && (
            <button
              type="button"
              onClick={() => void useCronBoardStore.getState().runNow(job.id)}
              disabled={busy}
              title="Run now"
              aria-label={`Run ${job.id} now`}
              className={`${ROW_ACTION} disabled:opacity-50`}
            >
              {busy ? <Loader2 size={11} className="animate-spin" /> : <Play size={11} />}
            </button>
          )}
          <button
            ref={menuButton}
            type="button"
            onClick={() => setMenuOpen(o => !o)}
            title="Job actions"
            aria-label={`Actions for ${job.id}`}
            aria-expanded={menuOpen}
            className={ROW_ACTION}
          >
            <MoreHorizontal size={14} />
          </button>
        </span>
        {menuOpen && <JobMenu job={job} anchor={menuButton} onClose={closeMenu} onOpenCronPage={onOpenCronPage} />}
      </div>
      {error && (
        <div
          role="alert"
          className="mx-1 pr-2 pb-1 flex items-start gap-1 text-2xs text-hue-red"
          style={{ paddingLeft: deep ? 47 : 33 }}
        >
          <span className="flex-1 min-w-0">{error}</span>
          <button
            type="button"
            onClick={() => useCronBoardStore.getState().clearError()}
            title="Dismiss"
            aria-label="Dismiss the error"
            className="shrink-0 text-text-faint hover:text-text-secondary cursor-pointer"
          >
            <X size={11} />
          </button>
        </div>
      )}
      {open && chats && chats.length > 0 && (
        <div className="relative">
          <span
            aria-hidden="true"
            className="absolute top-0.5 bottom-2 w-px bg-border-subtle"
            style={{ left: deep ? 36 : 22 }}
          />
          {chats.map(c => (
            <ChatRow
              key={c.session_id}
              chat={c}
              active={c.session_id === activeSession}
              deep={deep}
              now={now}
              workflow={job.kind === 'workflow'}
              onSelect={onSelect}
            />
          ))}
          <button
            type="button"
            onClick={() => onOpenCronPage(job.id)}
            className="block py-1 pr-3 text-2xs text-text-faint hover:text-text-secondary cursor-pointer"
            style={{ paddingLeft: deep ? 51 : 37 }}
          >
            All runs →
          </button>
        </div>
      )}
    </>
  );
}

export function CronSection({ activeSession, onSelect }: {
  activeSession: string;
  /** Fired when a chat is opened from the list: the drawer closes on it. */
  onSelect?: () => void;
}) {
  const { jobs, loaded } = useCronBoardStore(useShallow(s => ({ jobs: s.jobs, loaded: s.loaded })));
  const navigate = useNavigate();
  const [open, setOpen] = useState(readOpen);
  const [filter, setFilter] = useState<Filter>('all');
  const [openFamilies, setOpenFamilies] = useState<Set<string>>(readFamilies);
  const [openJobs, setOpenJobs] = useState<Set<string>>(() => new Set());
  const [pausedOpen, setPausedOpen] = useState(false);
  const now = useNow(15000, open);

  const board = useMemo(() => buildCronBoard(jobs), [jobs]);
  const chatsRead = useCronBoardStore(s => s.chats);
  const activeJob = useMemo(
    () => cronJobOfChat(activeSession, jobs, chatsRead), [activeSession, jobs, chatsRead],
  );

  // The job of the chat on screen shows its chats, and so does its family,
  // until they are folded by hand. A change of the chat's job unfolds again.
  // Not before the jobs are loaded: the family is known only then.
  const reveal = loaded ? activeJob : null;
  const [revealed, setRevealed] = useState<string | null>(null);
  if (reveal !== revealed) {
    setRevealed(reveal);
    if (reveal) {
      setOpenJobs(prev => (prev.has(reveal) ? prev : new Set(prev).add(reveal)));
      const family = board.entries.find(e => e.type === 'family' && e.family.jobs.some(j => j.id === reveal));
      if (family && family.type === 'family' && !openFamilies.has(family.family.key)) {
        setOpenFamilies(prev => new Set(prev).add(family.family.key));
      }
    }
  }

  useEffect(() => {
    const { ensure, poll, showChats } = useCronBoardStore.getState();
    ensure();
    // The list follows the runs through the session events; this is for what
    // no event tells: a next run that comes due, a job that was edited.
    const timer = setInterval(poll, 30000);
    return () => {
      clearInterval(timer);
      showChats([]);
    };
  }, []);

  // Folded, the section shows two counts: they are read less often.
  useEffect(() => {
    useCronBoardStore.getState().setQuiet(!open);
  }, [open]);

  // An open job has its chats loaded; a closed one is no longer kept current.
  useEffect(() => {
    useCronBoardStore.getState().showChats(openJobs);
  }, [openJobs]);

  const toggleSection = () => {
    setOpen(o => {
      store(OPEN_KEY, o ? '0' : '1');
      return !o;
    });
  };
  const toggleFamily = (key: string) => {
    setOpenFamilies(prev => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key); else next.add(key);
      store(FAMILIES_KEY, JSON.stringify([...next]));
      return next;
    });
  };
  const toggleJob = useCallback((id: string) => {
    setOpenJobs(prev => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id); else next.add(id);
      return next;
    });
  }, []);
  const openJob = useCallback((id: string) => {
    setOpenJobs(prev => (prev.has(id) ? prev : new Set(prev).add(id)));
  }, []);
  const openCronPage = useCallback((jobId: string) => {
    useCronStore.getState().selectJob(jobId);
    onSelect?.();
    navigate('/cron');
  }, [navigate, onSelect]);

  if (!loaded || board.jobs.length === 0) return null;

  const active = board.jobs.length - board.paused.length;
  const many = active > MANY_JOBS;
  const counts: Record<Filter, number> = {
    all: active, running: board.running.length, failed: board.failed.length, paused: board.paused.length,
  };
  // A filter whose last job left it (the run ended, the job was fixed) is
  // given up: the list shows all jobs again, and stays so when a job comes
  // under that filter later.
  const shown: Filter = many && counts[filter] > 0 ? filter : 'all';
  if (shown !== filter) setFilter(shown);
  const label = (id: string) => board.labels.get(id) ?? id;
  const pinned = many && shown === 'all' && board.failed.length > 0;
  const pinnedIds = new Set(pinned ? board.failed.map(job => job.id) : []);
  const row = (job: CronJob, deep = false, folded = false) => (
    <JobRow
      key={job.id}
      job={job}
      label={label(job.id)}
      now={now}
      activeSession={activeSession}
      mine={activeJob === job.id}
      open={!folded && openJobs.has(job.id)}
      deep={deep}
      onToggle={toggleJob}
      onOpen={openJob}
      onSelect={onSelect}
      onOpenCronPage={openCronPage}
    />
  );
  const family = (f: CronFamily) => {
    const going = f.jobs.filter(job => cronJobState(job) === 'running').length;
    const isOpen = openFamilies.has(f.key);
    return (
      <div key={`family:${f.key}`}>
        <button
          type="button"
          onClick={() => toggleFamily(f.key)}
          aria-expanded={isOpen}
          title={`${going} of ${f.jobs.length} running`}
          className={`${ROW} ${ROW_IDLE} items-center w-[calc(100%-0.5rem)] text-left`}
        >
          <span className="shrink-0 w-[13px] flex justify-center text-text-faint">
            {isOpen ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
          </span>
          <span className="flex-1 min-w-0 truncate">{label(f.key)}</span>
          <FamilyStrip jobs={f.jobs} />
          <span className="shrink-0 min-w-7 text-right text-2xs in-data-[layout=page]:text-xs text-text-faint tabular-nums">
            {going}/{f.jobs.length}
          </span>
        </button>
        {/* A failing job lists its chats where it is pinned, not here again. */}
        {isOpen && f.jobs.map(job => row(job, true, pinnedIds.has(job.id)))}
      </div>
    );
  };

  const chips: Array<[Filter, string]> = [
    ['all', 'All'], ['running', 'Running'], ['failed', 'Failed'], ['paused', 'Paused'],
  ];
  return (
    <div className="mt-2 border-t border-border-subtle pt-1" data-testid="cron-section">
      <div className="group/sec flex items-center gap-2 px-3 py-1.5">
        <button
          type="button"
          onClick={toggleSection}
          aria-expanded={open}
          className="flex flex-1 min-w-0 items-center gap-1.5 text-left text-text-muted hover:text-text-secondary cursor-pointer"
        >
          {open
            ? <ChevronDown size={11} className="shrink-0 text-text-faint" />
            : <ChevronRight size={11} className="shrink-0 text-text-faint" />}
          <span className="text-xs in-data-[layout=page]:text-sm font-medium">Cron jobs</span>
        </button>
        <Link
          to="/cron"
          onClick={onSelect}
          title="Open the Cron page"
          aria-label="Open the Cron page"
          className="shrink-0 text-text-faint hover:text-text-secondary opacity-0 group-hover/sec:opacity-100 focus-visible:opacity-100 transition-opacity"
        >
          <ExternalLink size={11} />
        </Link>
        {board.running.length > 0 && (
          <span title="Running now" className="shrink-0 flex items-center gap-1 text-2xs font-medium text-hue-emerald tabular-nums">
            <RunningDot small />
            {board.running.length}
          </span>
        )}
        {board.failed.length > 0 && (
          <span title="The last run failed" className="shrink-0 flex items-center gap-0.5 text-2xs font-medium text-hue-red tabular-nums">
            <X size={11} strokeWidth={2.6} />
            {board.failed.length}
          </span>
        )}
        {board.running.length === 0 && board.failed.length === 0 && board.nextRun && (
          <span className="shrink-0 text-2xs text-text-faint tabular-nums">
            next {shortUntil(parseTimestamp(board.nextRun).getTime() - now)}
          </span>
        )}
      </div>

      {open && (
        <>
          {many && (
            <div className="flex flex-wrap gap-0.5 px-2.5 pb-1.5">
              {chips.filter(([key]) => key === 'all' || counts[key] > 0).map(([key, name]) => (
                <button
                  key={key}
                  type="button"
                  onClick={() => setFilter(key)}
                  aria-pressed={shown === key}
                  className={`px-1.5 py-0.5 rounded-full text-2xs whitespace-nowrap cursor-pointer transition-colors ${
                    shown === key ? 'bg-surface-hover text-text' : 'text-text-faint hover:text-text-secondary'
                  }`}
                >
                  {name}
                  <span className="ml-1 opacity-65 tabular-nums">{counts[key]}</span>
                </button>
              ))}
            </div>
          )}

          {shown === 'running' && [...board.running]
            .sort((a, b) => parseTimestamp(a.running!.started_at).getTime() - parseTimestamp(b.running!.started_at).getTime())
            .map(job => row(job))}
          {shown === 'failed' && board.failed.map(job => row(job))}
          {shown === 'paused' && board.paused.map(job => row(job))}

          {shown === 'all' && (
            <>
              {pinned && (
                <>
                  <div className="px-3 pt-1.5 pb-0.5 text-2xs font-medium text-hue-red">Failing</div>
                  {board.failed.map(job => row(job))}
                  <div className="px-3 pt-2 pb-0.5 text-2xs font-medium text-text-faint">All jobs</div>
                </>
              )}
              {board.entries.map(entry => (
                entry.type === 'family' ? family(entry.family)
                  : pinnedIds.has(entry.job.id) ? null : row(entry.job)
              ))}
              {board.paused.length > 0 && (
                <>
                  <button
                    type="button"
                    onClick={() => setPausedOpen(o => !o)}
                    aria-expanded={pausedOpen}
                    className={`${ROW} items-center w-[calc(100%-0.5rem)] text-left text-text-faint hover:bg-surface-raised hover:text-text-muted`}
                  >
                    <span className="shrink-0 w-[13px] flex justify-center">
                      {pausedOpen ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
                    </span>
                    <span className="flex-1 min-w-0 truncate">{board.paused.length} paused</span>
                  </button>
                  {pausedOpen && board.paused.map(job => row(job, true))}
                </>
              )}
            </>
          )}
        </>
      )}
    </div>
  );
}

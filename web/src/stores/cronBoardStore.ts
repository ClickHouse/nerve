import { create } from 'zustand';
import { api } from '../api/client';
import { cronJobActivity } from '../utils/cronBoard';
import type { CronChat, CronJob, CronRunning } from './cronStore';

/**
 * The cron jobs as the session list shows them (`CronSection`): the jobs with
 * their latest runs, and the chats of the jobs that are open in the list.
 *
 * Apart from the Cron page's store on purpose. That one asks every job's
 * gates for a forecast with each load, which the list does not show and
 * should not wait for, and it holds the page's own selection and paging.
 */

/**
 * The list is loaded again at most this often, however many runs start and
 * end. With many jobs, a run starts or ends every few seconds, and each load
 * reads the run log of every job.
 */
export const BOARD_REFRESH_MS = 10_000;

/** The same while the section is folded: only its two counts show. */
export const BOARD_QUIET_REFRESH_MS = 30_000;

/** How many chats of a job the list shows. */
export const BOARD_CHATS = 5;

/** A run that was asked for has started, or was refused, after this long. */
export const RUN_START_MS = 800;

/** An instance without a job is asked this often whether it has one now. */
export const BOARD_IDLE_REFRESH_MS = 300_000;

interface CronBoardState {
  jobs: CronJob[];
  /** True once the first answer is in: an empty list is then a fact. */
  loaded: boolean;
  /** The chats of the jobs that are open in the list, by job id. */
  chats: Record<string, CronChat[]>;
  /** The job that an action (run now, switch, rotate) is being sent for. */
  busy: string | null;
  /** Why the last action on a job was refused. */
  error: { jobId: string; message: string } | null;

  load: () => Promise<void>;
  /**
   * Load, unless a load is on its way. For a part of the page that shows up:
   * two of them that show up together get one request.
   */
  ensure: () => void;
  /** Something changed: load again soon, at most every BOARD_REFRESH_MS. */
  touch: () => void;
  /** The clock of the list, for what no event tells. An instance without a job is asked far less often. */
  poll: () => void;
  /** The section is folded (or unfolded): it is loaded less often (or as usual). */
  setQuiet: (quiet: boolean) => void;
  /**
   * The server says that a run of a job started or ended (`cron_run`). A
   * start shows at once; in both cases the list is loaded again soon: the
   * event does not tell how a run ended. The server sends it once the run
   * log has the fact, so the list that is loaded has it too.
   */
  noteRun: (jobId: string, running: boolean, sessionId?: string | null) => void;
  /** The jobs that are open in the list: their chats are loaded and kept current, the others' dropped. */
  showChats: (jobIds: Iterable<string>) => void;
  loadChats: (jobId: string) => Promise<void>;
  /** The job was closed in the list: its chats are no longer kept current. */
  dropChats: (jobId: string) => void;
  runNow: (jobId: string) => Promise<void>;
  setEnabled: (jobId: string, enabled: boolean) => Promise<void>;
  rotate: (jobId: string) => Promise<void>;
  clearError: () => void;
}

/** Counts loads, so that the answer to an older one never replaces a newer one's. */
let loads = 0;
/** The loads that have no answer yet. */
let loading = 0;
let lastLoad = 0;
let pending: ReturnType<typeof setTimeout> | null = null;
let pace = BOARD_REFRESH_MS;
/** A load was asked for while the tab was hidden: it runs when the tab shows again. */
let owed = false;
/**
 * The runs that the server announced, by job, with the time of the
 * announcement. A list that was asked for before that time does not have
 * the run: its answer must not take the run off the screen.
 */
const announced = new Map<string, { at: number; running: CronRunning }>();
/** The jobs whose chats the list shows. */
const wanted = new Set<string>();
/** Counts the requests for a job's chats, so that only the answer to the latest one is kept. */
const chatLoads = new Map<string, number>();
/** The jobs whose chats are being read. */
const chatsOnTheWay = new Set<string>();

const hidden = () => typeof document !== 'undefined' && document.hidden;

/** The `detail` text of a refused request (`409: {"detail": "..."}`), or `fallback`. */
function refusal(e: unknown, fallback: string): string {
  const raw = e instanceof Error ? e.message : '';
  try {
    const detail: unknown = JSON.parse(raw.slice(raw.indexOf(':') + 1)).detail;
    if (typeof detail === 'string') return detail;
  } catch {
    // Not a JSON body.
  }
  return fallback;
}

export const useCronBoardStore = create<CronBoardState>((set, get) => ({
  jobs: [],
  loaded: false,
  chats: {},
  busy: null,
  error: null,

  load: async () => {
    const load = ++loads;
    const asked = Date.now();
    lastLoad = asked;
    loading += 1;
    try {
      const answer = await api.listCronJobs();
      if (load !== loads) return;
      // An answer without a list (a server without the scheduler) is no jobs.
      const listed: CronJob[] = Array.isArray(answer?.jobs) ? answer.jobs : [];
      // A run that was announced after this list was asked for is not in it.
      const jobs = listed.map((job) => {
        const start = announced.get(job.id);
        return start && start.at >= asked && !job.running ? { ...job, running: start.running } : job;
      });
      for (const [jobId, start] of announced) if (start.at < asked) announced.delete(jobId);
      const before = new Map(get().jobs.map(job => [job.id, job]));
      set({ jobs, loaded: true });
      // The chats of an open job follow its runs. A job whose chats could
      // not be read is asked again.
      const { chats } = get();
      for (const job of jobs) {
        if (!wanted.has(job.id)) continue;
        const missing = !(job.id in chats) && !chatsOnTheWay.has(job.id);
        if (missing || cronJobActivity(job) !== cronJobActivity(before.get(job.id))) {
          void get().loadChats(job.id);
        }
      }
    } catch (e) {
      console.error('Failed to load the cron jobs for the session list:', e);
    } finally {
      loading -= 1;
    }
  },

  ensure: () => {
    if (loading === 0) void get().load();
  },

  touch: () => {
    // Nobody looks at a hidden tab: it catches up when it shows again.
    if (hidden()) {
      owed = true;
      return;
    }
    if (pending) return;
    pending = setTimeout(() => {
      pending = null;
      void get().load();
    }, Math.max(0, lastLoad + pace - Date.now()));
  },

  poll: () => {
    const { loaded, jobs } = get();
    // The source polls are no jobs of the list.
    const none = loaded && !jobs.some(job => job.kind !== 'source');
    if (none && Date.now() - lastLoad < BOARD_IDLE_REFRESH_MS) return;
    get().touch();
  },

  setQuiet: (quiet: boolean) => {
    pace = quiet ? BOARD_QUIET_REFRESH_MS : BOARD_REFRESH_MS;
    if (!quiet && pending) {
      // Unfolded: do not wait out the slow pace.
      clearTimeout(pending);
      pending = null;
      get().touch();
    }
  },

  noteRun: (jobId: string, running: boolean, sessionId: string | null = null) => {
    if (running) {
      const run = { runs: 1, started_at: new Date().toISOString(), session_id: sessionId };
      announced.set(jobId, { at: Date.now(), running: run });
      set(s => ({
        jobs: s.jobs.map(job => (job.id === jobId && !job.running ? { ...job, running: run } : job)),
      }));
    } else {
      announced.delete(jobId);
    }
    get().touch();
  },

  showChats: (jobIds: Iterable<string>) => {
    const open = new Set(jobIds);
    for (const id of open) if (!wanted.has(id)) void get().loadChats(id);
    for (const id of [...wanted]) if (!open.has(id)) get().dropChats(id);
  },

  loadChats: async (jobId: string) => {
    wanted.add(jobId);
    const turn = (chatLoads.get(jobId) ?? 0) + 1;
    chatLoads.set(jobId, turn);
    chatsOnTheWay.add(jobId);
    try {
      const answer = await api.getCronChats(jobId, BOARD_CHATS);
      // The job was closed meanwhile, or a later request is on its way.
      if (!wanted.has(jobId) || chatLoads.get(jobId) !== turn) return;
      const chats = (Array.isArray(answer?.chats) ? answer.chats : []) as CronChat[];
      set(s => ({ chats: { ...s.chats, [jobId]: chats } }));
    } catch (e) {
      console.error(`Failed to load the chats of cron job ${jobId}:`, e);
    } finally {
      if (chatLoads.get(jobId) === turn) chatsOnTheWay.delete(jobId);
    }
  },

  dropChats: (jobId: string) => {
    wanted.delete(jobId);
    set(s => {
      if (!(jobId in s.chats)) return s;
      const chats = { ...s.chats };
      delete chats[jobId];
      return { chats };
    });
  },

  runNow: async (jobId: string) => {
    set({ busy: jobId, error: null });
    // The request answers when the run ends, which can be an hour away:
    // the list is read as soon as the run has had time to start. At once,
    // not at the list's pace: somebody waits to see the run.
    let started = false;
    const timer = setTimeout(() => {
      started = true;
      set(s => (s.busy === jobId ? { busy: null } : s));
      void get().load();
    }, RUN_START_MS);
    try {
      await api.triggerCronJob(jobId);
    } catch (e) {
      // A refusal comes at once. An error after the run has started is of
      // the long request (a proxy's time limit), not of the start.
      if (!started) set({ error: { jobId, message: refusal(e, 'The job could not be started.') } });
    } finally {
      clearTimeout(timer);
      set(s => (s.busy === jobId ? { busy: null } : s));
      void get().load();
    }
  },

  setEnabled: async (jobId: string, enabled: boolean) => {
    set({ busy: jobId, error: null });
    try {
      await api.setCronJobEnabled(jobId, enabled);
      await get().load();
    } catch (e) {
      set({ error: { jobId, message: refusal(e, 'The job could not be switched.') } });
    } finally {
      set(s => (s.busy === jobId ? { busy: null } : s));
    }
  },

  rotate: async (jobId: string) => {
    set({ busy: jobId, error: null });
    try {
      await api.rotateCronJob(jobId);
      await get().load();
    } catch (e) {
      set({ error: { jobId, message: refusal(e, 'A fresh chat could not be started.') } });
    } finally {
      set(s => (s.busy === jobId ? { busy: null } : s));
    }
  },

  clearError: () => set({ error: null }),
}));

if (typeof document !== 'undefined') {
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden && owed) {
      owed = false;
      useCronBoardStore.getState().touch();
    }
  });
}

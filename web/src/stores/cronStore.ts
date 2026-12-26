import { create } from 'zustand';
import { api, type CronSchedule } from '../api/client';

export const LOGS_PAGE_SIZE = 50;

/** A run's result: null while the run goes on. `stopped`: somebody stopped
 *  the run, so it did not fail and did not succeed. */
export type CronRunStatus = 'success' | 'error' | 'stopped' | 'missed' | null;

/** The latest run of a job (`GET /api/cron/jobs`). */
export interface CronLastRun {
  status: CronRunStatus;
  started_at: string;
  finished_at: string | null;
  /** The chat of the run, also while the run goes on; null when it was deleted. */
  session_id?: string | null;
}

/** The run of a job that goes on: the one that started last, when several do. */
export interface CronRunning {
  /** How many runs of the job go on: a run started by hand can overlap a scheduled one. */
  runs: number;
  started_at: string;
  /** The chat of the run, once it exists. */
  session_id: string | null;
}

/** The latest run of a job that has a result: the run before a run that goes on. */
export interface CronLastFinished {
  status: 'success' | 'error';
  started_at: string;
  finished_at: string | null;
  /** The result in one line: the first sentence of the run's final message. */
  summary: string | null;
  error: string | null;
  /** The chat of the run; null when it was deleted. */
  session_id: string | null;
}

/** One chat of a job with the latest run in it (`GET /api/cron/jobs/{id}/chats`). */
export interface CronChat {
  id: number;
  job_id: string;
  session_id: string;
  status: CronRunStatus;
  started_at: string;
  finished_at: string | null;
  summary: string | null;
  error: string | null;
  /** The run is in progress. */
  going?: boolean;
  /** The run has no result and never will: Nerve stopped during it. A run
      with no status that is neither has no result yet. */
  interrupted?: boolean;
  /** The runs in the chat: 1 for a job with a chat per run. */
  runs: number;
  /** The start of the earliest run in the chat. */
  first_started_at: string;
  /** What the chat has cost so far. */
  cost_usd: number | null;
}

/** The runs that started in the last 7 days, by result. */
export interface CronJobStats {
  runs: number;
  success: number;
  error: number;
  missed: number;
}

/** The MCP servers that a job's sessions get: all of them, `servers` and no
 *  other, or all except `servers`. */
export interface CronMcpChoice {
  mode: 'all' | 'only' | 'exclude';
  servers: string[];
}

/** A tool that tools_only can name, with a line on what it is for. */
export interface LimitableTool {
  name: string;
  source: 'built-in' | 'nerve';
  description: string;
}

/** A tool of an MCP server, with its description. */
export interface McpServerTool {
  name: string;
  description: string;
}

/** The tools of one MCP server: `tools` is null while they load; `error` says
 *  why the server could not be asked (and `tools` is then empty). */
export interface McpServerTools {
  tools: McpServerTool[] | null;
  error: string | null;
}

/** The tools of MCP servers that are off, by server: `mcp_tools_exclude`. */
export type McpToolsOff = Record<string, string[]>;

export interface CronJob {
  id: string;
  type: 'cron' | 'source';
  /** What a run does: an agent turn, a workflow run, or a source poll. */
  kind: 'agent' | 'workflow' | 'source';
  schedule: string;
  description: string;
  /** Prompt file path when the job's prompt is file-based. */
  prompt_file?: string;
  /** The prompt file from the workspace root; null when the Files page
      cannot open it. Absent from an older server. */
  prompt_workspace_path?: string | null;
  enabled: boolean;
  session_mode?: string;
  /** Human-readable run-gate conditions; job runs only if all are satisfied. */
  gates?: string[];
  /** Null for a workflow job. Absent on a source and from an older server. */
  mcp?: CronMcpChoice | null;
  /** The only tools besides MCP servers that the job gets; null for no limit. */
  tools_only?: string[] | null;
  /** Single tools of its MCP servers that the job cannot use; null for none. */
  mcp_tools_exclude?: McpToolsOff | null;
  next_run: string | null;
  /** Most recently active chat session for this job (cron:{id}[:{run}]). */
  last_session_id?: string | null;
  /** What the gates say about the next run, judged now; null when unknown. */
  forecast?: 'run' | 'skip' | null;
  /** Why the next run is forecast to skip. */
  forecast_reason?: string | null;
  last_run: CronLastRun | null;
  /** The run that goes on, or null. The latest run does not tell: of two
      runs that overlap, the later one can end first. */
  running?: CronRunning | null;
  /** The latest run with a result; absent from an older server. */
  last_finished?: CronLastFinished | null;
  /** How many runs in a row have failed; 0 when the latest result is a success. */
  failures?: number;
  stats_7d: CronJobStats;
}

/** Each job with the forecast the schedule reports for it. */
function withForecasts(jobs: CronJob[], schedule: CronSchedule | null): CronJob[] {
  const byId = new Map((schedule?.jobs ?? []).map(f => [f.id, f]));
  return jobs.map(job => {
    const f = byId.get(job.id);
    return { ...job, forecast: f?.forecast ?? null, forecast_reason: f?.reason ?? null };
  });
}

/** Each job with the forecast it had in `previous`, until fresh ones arrive. */
function keepForecasts(jobs: CronJob[], previous: CronJob[]): CronJob[] {
  const byId = new Map(previous.map(job => [job.id, job]));
  return jobs.map(job => {
    const before = byId.get(job.id);
    return {
      ...job,
      forecast: before?.forecast ?? null,
      forecast_reason: before?.forecast_reason ?? null,
    };
  });
}

/**
 * How long the Cron page waits for the forecasts. Every job's gates are asked
 * for them on the server, so a slow gate makes them slow; the job list never
 * waits for them, and after this long the page goes on without them.
 */
export const FORECAST_TIMEOUT_MS = 10_000;

/** The schedule, or null when it fails or takes longer than FORECAST_TIMEOUT_MS. */
async function loadSchedule(): Promise<CronSchedule | null> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timedOut = new Promise<null>(resolve => {
    timer = setTimeout(() => {
      controller.abort();
      console.error(`The cron forecasts took longer than ${FORECAST_TIMEOUT_MS / 1000}s; showing the jobs without them`);
      resolve(null);
    }, FORECAST_TIMEOUT_MS);
  });
  try {
    return await Promise.race([api.getCronSchedule(controller.signal), timedOut]);
  } catch (e) {
    console.error('Failed to load the cron schedule:', e);
    return null;
  } finally {
    clearTimeout(timer);
  }
}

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

/** Counts loadJobs calls, so that answers to an older one never replace a newer one's. */
let jobsLoads = 0;

export interface CronLog {
  id: number;
  job_id: string;
  started_at: string;
  finished_at: string | null;
  status: string | null;
  output: string | null;
  error: string | null;
  /** Session the run executed in — deep-links to the chat page. */
  session_id?: string | null;
  /** Records that a source run fetched (stored or dropped); null for other runs. */
  records?: number | null;
  /** The result of an agent run in one line. */
  summary?: string | null;
  /** What the run's chat has cost so far; a persistent job's runs share it. */
  session_cost_usd?: number | null;
  /** The run is in progress. */
  going?: boolean;
  /** The run has no result and never will: Nerve stopped during it. A run
      with no status that is neither has no result yet. */
  interrupted?: boolean;
}

interface CronState {
  jobs: CronJob[];
  logs: CronLog[];
  logsTotal: number;
  logsOffset: number;
  /** Source runs that found nothing new, for the selected job or all jobs. */
  logsEmpty: number;
  /** Whether the history shows the runs that found nothing new. */
  showEmpty: boolean;
  /** The selected job; null for the runs of all jobs. */
  selectedJobId: string | null;
  loading: boolean;
  triggering: string | null;
  rotating: string | null;
  /** The job whose Active switch is being saved. */
  toggling: string | null;
  /** Why the last switch of a job failed. */
  toggleError: { jobId: string; message: string } | null;

  /** The names of the MCP servers that a job can be given; null until loaded. */
  mcpServers: string[] | null;
  /** The tools that tools_only can name; null until loaded. */
  tools: LimitableTool[] | null;
  /** The tools of each MCP server that has been asked, by server. */
  serverTools: Record<string, McpServerTools>;
  /** The job whose MCP servers or tools are being saved. */
  savingMcp: string | null;
  /** Why the last change of a job's MCP servers or tools failed. */
  mcpError: { jobId: string; message: string } | null;

  /** Load the page: the jobs, the first job if none is selected, its runs. */
  open: () => Promise<void>;
  /** Load the jobs. A selected job that is gone gives way to the first job. */
  loadJobs: () => Promise<void>;
  loadLogs: (offset?: number) => Promise<void>;
  setLogsPage: (offset: number) => void;
  setShowEmpty: (show: boolean) => void;
  selectJob: (jobId: string | null) => void;
  triggerJob: (jobId: string) => Promise<void>;
  rotateSession: (jobId: string) => Promise<void>;
  setJobEnabled: (jobId: string, enabled: boolean) => Promise<void>;
  loadMcpServers: () => Promise<void>;
  loadTools: () => Promise<void>;
  setJobMcp: (jobId: string, choice: CronMcpChoice) => Promise<void>;
  setJobTools: (jobId: string, tools: string[] | null) => Promise<void>;
  /** Ask a server for its tools, once; again after a failure. */
  loadServerTools: (server: string) => Promise<void>;
  setJobMcpTools: (jobId: string, toolsOff: McpToolsOff | null) => Promise<void>;
  refresh: () => Promise<void>;
}

export const useCronStore = create<CronState>((set, get) => ({
  jobs: [],
  logs: [],
  logsTotal: 0,
  logsOffset: 0,
  logsEmpty: 0,
  showEmpty: false,
  selectedJobId: null,
  loading: false,
  triggering: null,
  rotating: null,
  toggling: null,
  toggleError: null,
  mcpServers: null,
  tools: null,
  serverTools: {},
  savingMcp: null,
  mcpError: null,

  open: async () => {
    await get().loadJobs();
    const { selectedJobId, jobs } = get();
    if (selectedJobId === null && jobs.length > 0) set({ selectedJobId: jobs[0].id, logsOffset: 0 });
    await get().loadLogs();
  },

  loadJobs: async () => {
    const load = ++jobsLoads;
    // Asked for alongside the list, but the list never waits for them: the
    // jobs show as soon as they arrive (with the forecasts they had), and the
    // fresh forecasts are filled in when they come.
    const schedule = loadSchedule();
    try {
      const { jobs } = await api.listCronJobs();
      if (load !== jobsLoads) return;
      // A selected job that is gone from the list gives way to the first job.
      const { selectedJobId } = get();
      const gone = selectedJobId !== null && !jobs.some((job: CronJob) => job.id === selectedJobId);
      set({
        jobs: keepForecasts(jobs, get().jobs),
        ...(gone ? { selectedJobId: jobs[0]?.id ?? null, logsOffset: 0, toggleError: null, mcpError: null } : {}),
      });
    } catch (e) {
      console.error('Failed to load cron jobs:', e);
      return;
    }
    void schedule.then(forecasts => {
      if (load === jobsLoads) set({ jobs: withForecasts(get().jobs, forecasts) });
    });
  },

  loadLogs: async (offset?: number) => {
    const { selectedJobId, logsOffset, showEmpty } = get();
    const effectiveOffset = offset ?? logsOffset;
    set({ loading: true });
    try {
      const { logs, total, empty } = await api.getCronLogs(
        selectedJobId || undefined, LOGS_PAGE_SIZE, effectiveOffset, !showEmpty,
      );
      set({
        logs, logsTotal: total, logsEmpty: empty, logsOffset: effectiveOffset, loading: false,
      });
    } catch (e) {
      console.error('Failed to load cron logs:', e);
      set({ loading: false });
    }
  },

  setLogsPage: (offset: number) => {
    get().loadLogs(Math.max(0, offset));
  },

  setShowEmpty: (show: boolean) => {
    set({ showEmpty: show });
    get().loadLogs(0);
  },

  selectJob: (jobId: string | null) => {
    set({ selectedJobId: jobId, logsOffset: 0, toggleError: null, mcpError: null });
    get().loadLogs(0);
  },

  triggerJob: async (jobId: string) => {
    set({ triggering: jobId });
    try {
      await api.triggerCronJob(jobId);
      // Short delay to let the job start and log
      await new Promise(r => setTimeout(r, 500));
      await get().refresh();
    } catch (e) {
      console.error('Failed to trigger job:', e);
    } finally {
      set({ triggering: null });
    }
  },

  rotateSession: async (jobId: string) => {
    set({ rotating: jobId });
    try {
      await api.rotateCronJob(jobId);
      await get().refresh();
    } catch (e) {
      console.error('Failed to rotate session:', e);
    } finally {
      set({ rotating: null });
    }
  },

  setJobEnabled: async (jobId: string, enabled: boolean) => {
    set({ toggling: jobId, toggleError: null });
    try {
      await api.setCronJobEnabled(jobId, enabled);
      await get().loadJobs();
    } catch (e) {
      set({ toggleError: { jobId, message: refusal(e, 'The job could not be switched.') } });
    } finally {
      set({ toggling: null });
    }
  },

  loadMcpServers: async () => {
    try {
      const { servers } = await api.listCronMcpServers();
      set({ mcpServers: servers.map(server => server.name) });
    } catch (e) {
      console.error('Failed to load the MCP servers:', e);
    }
  },

  loadTools: async () => {
    try {
      const { tools } = await api.listCronTools();
      set({ tools: Array.isArray(tools) ? tools : null });
    } catch (e) {
      console.error('Failed to load the tools:', e);
    }
  },

  setJobMcp: async (jobId: string, choice: CronMcpChoice) => {
    set({ savingMcp: jobId, mcpError: null });
    try {
      await api.setCronJobMcp(jobId, choice);
      await get().loadJobs();
    } catch (e) {
      set({ mcpError: { jobId, message: refusal(e, 'The MCP servers could not be changed.') } });
    } finally {
      set({ savingMcp: null });
    }
  },

  setJobTools: async (jobId: string, tools: string[] | null) => {
    set({ savingMcp: jobId, mcpError: null });
    try {
      await api.setCronJobTools(jobId, tools);
      await get().loadJobs();
    } catch (e) {
      set({ mcpError: { jobId, message: refusal(e, 'The tools could not be changed.') } });
    } finally {
      set({ savingMcp: null });
    }
  },

  loadServerTools: async (server: string) => {
    const known = get().serverTools[server];
    if (known && !known.error) return;
    const put = (entry: McpServerTools) =>
      set(state => ({ serverTools: { ...state.serverTools, [server]: entry } }));
    put({ tools: null, error: null });
    try {
      const { tools, error } = await api.listCronMcpServerTools(server);
      put(error
        ? { tools: [], error }
        : { tools: Array.isArray(tools) ? tools : [], error: null });
    } catch (e) {
      put({ tools: [], error: refusal(e, 'The tools of this server could not be listed.') });
    }
  },

  setJobMcpTools: async (jobId: string, toolsOff: McpToolsOff | null) => {
    set({ savingMcp: jobId, mcpError: null });
    try {
      await api.setCronJobMcpTools(jobId, toolsOff);
      await get().loadJobs();
    } catch (e) {
      set({ mcpError: { jobId, message: refusal(e, 'The tools of the server could not be changed.') } });
    } finally {
      set({ savingMcp: null });
    }
  },

  refresh: async () => {
    // The jobs first: they can change the selected job, whose runs come next.
    await get().loadJobs();
    await get().loadLogs();
  },
}));

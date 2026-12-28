import { ClickUIProvider } from '@clickhouse/click-ui';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { CronSchedule } from '../../api/client';
import type { CronJob } from '../../stores/cronStore';

vi.mock('../../api/client', () => ({
  api: {
    listCronJobs: vi.fn(),
    getCronSchedule: vi.fn(),
    getCronLogs: vi.fn(),
    triggerCronJob: vi.fn(),
    rotateCronJob: vi.fn(),
    setCronJobEnabled: vi.fn(),
    listCronMcpServers: vi.fn(),
    listCronTools: vi.fn(),
    setCronJobMcp: vi.fn(),
    setCronJobTools: vi.fn(),
    listCronMcpServerTools: vi.fn(),
    setCronJobMcpTools: vi.fn(),
  },
}));

const { api } = await import('../../api/client');
const { FORECAST_TIMEOUT_MS, useCronStore } = await import('../../stores/cronStore');
const { JobSheet } = await import('./JobSheet');

const listCronJobs = vi.mocked(api.listCronJobs);
const getCronSchedule = vi.mocked(api.getCronSchedule);
const getCronLogs = vi.mocked(api.getCronLogs);
const setCronJobEnabled = vi.mocked(api.setCronJobEnabled);
const listCronMcpServers = vi.mocked(api.listCronMcpServers);
const listCronTools = vi.mocked(api.listCronTools);
const setCronJobMcp = vi.mocked(api.setCronJobMcp);
const setCronJobTools = vi.mocked(api.setCronJobTools);
const listCronMcpServerTools = vi.mocked(api.listCronMcpServerTools);
const setCronJobMcpTools = vi.mocked(api.setCronJobMcpTools);

const SKIP_REASON = "gate 'tasks' not satisfied (pending tasks exist)";

function job(overrides: Partial<CronJob> = {}): CronJob {
  return {
    id: 'planner',
    type: 'cron',
    kind: 'agent',
    schedule: '0 * * * *',
    description: '',
    enabled: true,
    next_run: '2030-01-01T09:00:00+00:00',
    last_run: null,
    stats_7d: { runs: 0, success: 0, error: 0, missed: 0 },
    ...overrides,
  };
}

function renderSheet(overrides: Partial<CronJob> = {}) {
  return render(
    <ClickUIProvider theme="dark" persistTheme={false}>
      <MemoryRouter>
        <JobSheet job={job(overrides)} />
      </MemoryRouter>
    </ClickUIProvider>,
  );
}

function fact(label: string): HTMLElement {
  return screen.getByText(label, { selector: 'dt' }).parentElement!;
}

describe('the job sheet', () => {
  beforeEach(() => {
    useCronStore.setState({ toggling: null, toggleError: null });
  });

  it('says the schedule in words, with the expression beside it', () => {
    renderSheet({ schedule: '0 8 * * *' });
    expect(within(fact('Schedule')).getByText('At 08:00')).toBeInTheDocument();
    expect(within(fact('Schedule')).getByText('0 8 * * *')).toBeInTheDocument();
  });

  it('says an interval in words', () => {
    renderSheet({ schedule: '1h30m' });
    expect(fact('Schedule').textContent).toBe('ScheduleEvery 1h 30m');
  });

  it('shows a schedule that it cannot read as written', () => {
    renderSheet({ schedule: 'hourly' });
    expect(fact('Schedule').textContent).toBe('Schedulehourly');
  });

  it('links the prompt file to the Files page', () => {
    renderSheet({
      prompt_file: 'prompts/weekly digest.md',
      prompt_workspace_path: 'config/cron/prompts/weekly digest.md',
    });
    expect(screen.getByRole('link', { name: 'prompts/weekly digest.md' }))
      .toHaveAttribute('href', '/files/config/cron/prompts/weekly%20digest.md');
  });

  it('shows only the name of a prompt file that the Files page cannot open', () => {
    renderSheet({ prompt_file: '/srv/prompts/digest.md', prompt_workspace_path: null });
    expect(screen.getByText('/srv/prompts/digest.md')).toBeInTheDocument();
    expect(screen.queryByRole('link')).not.toBeInTheDocument();
  });

  it('shows the last run with its result', () => {
    renderSheet({
      last_run: { status: 'error', started_at: '2030-01-01 08:00:00', finished_at: '2030-01-01T08:00:12+00:00' },
    });
    const last = within(fact('Last run'));
    expect(last.getByRole('img', { name: 'Failed' })).toBeInTheDocument();
    expect(last.getByText('Took 12.0s')).toBeInTheDocument();
  });

  it('says when a job never ran', () => {
    renderSheet();
    expect(within(fact('Last run')).getByText('No runs yet')).toBeInTheDocument();
    expect(screen.getByTestId('cron-success').textContent).toBe('No runs');
  });

  it('counts the runs of the last 7 days that succeeded', () => {
    renderSheet({ stats_7d: { runs: 8, success: 6, error: 1, missed: 0 } });
    expect(screen.getByTestId('cron-success').textContent).toBe('6 of 7 succeeded');
    expect(within(fact('Last 7 days')).getByText('1 failed')).toBeInTheDocument();
  });

  it('says that the workflow run of a workflow job started, not that it succeeded', () => {
    renderSheet({
      kind: 'workflow',
      last_run: { status: 'success', started_at: '2030-01-01 08:00:00', finished_at: '2030-01-01T08:00:01+00:00' },
      stats_7d: { runs: 6, success: 5, error: 1, missed: 0 },
    });
    const last = within(fact('Last run'));
    expect(last.queryByRole('img')).toBeNull();
    expect(screen.getByTestId('cron-last-run').textContent).toMatch(/^Started \S/);
    expect(last.queryByText(/^Took/)).toBeNull();
    expect(screen.getByTestId('cron-success').textContent).toBe('Started 5 times');
    expect(within(fact('Last 7 days')).getByText('1 failed')).toBeInTheDocument();
  });

  it.each([
    [1, 0, 'Started once'],
    [0, 2, 'No starts'],
  ])('counts %i started and %i failed workflow runs', (success, error, text) => {
    renderSheet({ kind: 'workflow', stats_7d: { runs: success + error, success, error, missed: 0 } });
    expect(screen.getByTestId('cron-success').textContent).toBe(text);
  });

  it('shows a workflow run that failed to start as failed', () => {
    renderSheet({
      kind: 'workflow',
      last_run: { status: 'error', started_at: '2030-01-01 08:00:00', finished_at: '2030-01-01T08:00:01+00:00' },
    });
    expect(within(fact('Last run')).getByRole('img', { name: 'Failed' })).toBeInTheDocument();
    expect(screen.getByTestId('cron-last-run').textContent).not.toMatch(/Started/);
  });

  it.each(['agent', 'source', 'other'])('shows a run of a job of kind %s that succeeded with its result', (kind) => {
    renderSheet({
      kind: kind as CronJob['kind'],
      last_run: { status: 'success', started_at: '2030-01-01 08:00:00', finished_at: '2030-01-01T08:00:12+00:00' },
      stats_7d: { runs: 2, success: 2, error: 0, missed: 0 },
    });
    const last = within(fact('Last run'));
    expect(last.getByRole('img', { name: 'Succeeded' })).toBeInTheDocument();
    expect(last.getByText('Took 12.0s')).toBeInTheDocument();
    expect(screen.getByTestId('cron-success').textContent).toBe('2 of 2 succeeded');
  });

  it('shows a forecast skip with its reason, and a run', () => {
    renderSheet({ forecast: 'skip', forecast_reason: SKIP_REASON });
    expect(screen.getByTestId('cron-forecast').textContent).toBe(`Will skip: ${SKIP_REASON}`);
  });

  it('shows a forecast run of a job with gates, and none for a job without', () => {
    renderSheet({ forecast: 'run', forecast_reason: null, gates: ['pending tasks'] });
    expect(screen.getByTestId('cron-forecast').textContent).toBe('Will run');
    renderSheet({ id: 'digest', forecast: 'run', forecast_reason: null });
    expect(screen.getAllByTestId('cron-forecast')).toHaveLength(1);
  });

  it('shows no forecast when none was loaded, and none for a paused job', () => {
    renderSheet();
    expect(screen.queryByTestId('cron-forecast')).toBeNull();
    expect(within(fact('Next run')).getByText(/^in /)).toBeInTheDocument();
  });

  it('says a disabled job is paused', () => {
    renderSheet({ enabled: false, next_run: null, forecast: 'run' });
    expect(within(fact('Next run')).getByText('Paused')).toBeInTheDocument();
    expect(screen.queryByTestId('cron-forecast')).toBeNull();
    expect(screen.queryByRole('button', { name: /Run now/ })).toBeNull();
  });
});

const TOOLS = [
  { name: 'Bash', source: 'built-in' as const, description: 'Runs shell commands.' },
  { name: 'Read', source: 'built-in' as const, description: 'Reads files.' },
  { name: 'WebFetch', source: 'built-in' as const, description: 'Fetches a web page and reads it.' },
  { name: 'WebSearch', source: 'built-in' as const, description: 'Searches the web.' },
  { name: 'notify', source: 'nerve' as const, description: 'Send an async notification to the user.' },
  { name: 'task_create', source: 'nerve' as const, description: 'Create a new task.' },
];

/** The names on the chips of a strict job's tools. */
const chips = () =>
  within(screen.getByRole('list', { name: 'Tools of the job' }))
    .getAllByRole('listitem').map(item => item.querySelector('span')!.textContent);

/** The names of the tools that the open list offers. */
const offered = () =>
  within(screen.getByRole('listbox')).getAllByRole('option')
    .map(option => option.querySelector('span')!.textContent);

/** Wait until the tools are loaded and the field takes input. */
const waitForTools = async (field: HTMLElement) => {
  await vi.waitFor(() => expect(field).not.toBeDisabled());
};

describe('the MCP servers', () => {
  beforeEach(() => {
    setCronJobMcp.mockReset().mockResolvedValue({ job_id: 'planner' });
    listCronJobs.mockReset().mockResolvedValue({ jobs: [job()] });
    getCronSchedule.mockReset().mockResolvedValue({ next: null, jobs: [] });
    listCronMcpServers.mockReset().mockResolvedValue({
      servers: [{ name: 'chrome', type: 'http' }, { name: 'notion', type: 'stdio' }],
    });
    listCronTools.mockReset().mockResolvedValue({ tools: TOOLS });
    useCronStore.setState({ mcpServers: null, tools: null, savingMcp: null, mcpError: null });
  });
  afterEach(() => { vi.unstubAllGlobals(); });

  const isOn = async (name: string) =>
    (await screen.findByRole('switch', { name })).getAttribute('aria-checked') === 'true';

  it('is absent for a job without the choice', () => {
    renderSheet({ mcp: null });
    renderSheet({ kind: 'source' });
    expect(screen.queryByText('MCP servers')).toBeNull();
    expect(screen.queryByRole('switch', { name: /Strict/ })).toBeNull();
  });

  it('turns one server off, and the last one on again', async () => {
    const { unmount } = renderSheet({ mcp: { mode: 'all', servers: [] } });
    expect([await isOn('chrome'), await isOn('notion')]).toEqual([true, true]);
    await userEvent.click(screen.getByRole('switch', { name: 'chrome' }));
    expect(setCronJobMcp).toHaveBeenLastCalledWith('planner', { mode: 'exclude', servers: ['chrome'] });
    unmount();

    renderSheet({ mcp: { mode: 'exclude', servers: ['chrome'] } });
    expect([await isOn('chrome'), await isOn('notion')]).toEqual([false, true]);
    await userEvent.click(screen.getByRole('switch', { name: 'chrome' }));
    expect(setCronJobMcp).toHaveBeenLastCalledWith('planner', { mode: 'all', servers: [] });
  });

  it('adds to and takes from the servers of a job that gets only those', async () => {
    renderSheet({ mcp: { mode: 'only', servers: ['notion'] } });
    expect([await isOn('chrome'), await isOn('notion')]).toEqual([false, true]);
    await userEvent.click(screen.getByRole('switch', { name: 'chrome' }));
    expect(setCronJobMcp).toHaveBeenLastCalledWith('planner', { mode: 'only', servers: ['chrome', 'notion'] });
    await userEvent.click(screen.getByRole('switch', { name: 'notion' }));
    expect(setCronJobMcp).toHaveBeenLastCalledWith('planner', { mode: 'only', servers: [] });
  });

  it('changes what happens to later servers and keeps the switches', async () => {
    const { unmount } = renderSheet({ mcp: { mode: 'exclude', servers: ['chrome'] } });
    await screen.findByRole('switch', { name: 'chrome' });
    const later = () => screen.getByRole('combobox', { name: 'Servers added later' });
    await userEvent.selectOptions(later(), 'off');
    expect(setCronJobMcp).toHaveBeenLastCalledWith('planner', { mode: 'only', servers: ['notion'] });
    unmount();

    renderSheet({ mcp: { mode: 'only', servers: ['notion'] } });
    await userEvent.selectOptions(later(), 'on');
    expect(setCronJobMcp).toHaveBeenLastCalledWith('planner', { mode: 'exclude', servers: ['chrome'] });
  });

  it('limits the job to notify besides its servers, and lifts the limit', async () => {
    setCronJobTools.mockResolvedValue({ job_id: 'planner' });
    const { unmount } = renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: null });
    await userEvent.click(screen.getByRole('switch', { name: /Strict/ }));
    expect(setCronJobTools).toHaveBeenLastCalledWith('planner', ['notify']);
    unmount();

    renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: ['Read', 'notify'] });
    expect(screen.getByText(/can use only the tools below\./)).toBeInTheDocument();
    expect(chips()).toEqual(['Read', 'notify']);
    await userEvent.click(screen.getByRole('switch', { name: /Strict/ }));
    expect(setCronJobTools).toHaveBeenLastCalledWith('planner', null);
  });

  it('shows no tool field while the job is not strict', async () => {
    renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: null });
    await screen.findByRole('switch', { name: 'chrome' });
    expect(screen.queryByRole('combobox', { name: 'Add a tool' })).toBeNull();
  });

  it('searches the tools there are and adds one to a strict job', async () => {
    setCronJobTools.mockResolvedValue({ job_id: 'planner' });
    renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: ['notify'] });
    const field = await screen.findByRole('combobox', { name: 'Add a tool' });
    await waitForTools(field);
    await userEvent.click(field);
    // The ones it has already are not offered.
    expect(offered()).toEqual(['Bash', 'Read', 'WebFetch', 'WebSearch', 'task_create']);

    await userEvent.type(field, 'web');
    expect(offered()).toEqual(['WebFetch', 'WebSearch']);
    await userEvent.click(screen.getByRole('option', { name: /WebSearch/ }));
    expect(setCronJobTools).toHaveBeenLastCalledWith('planner', ['notify', 'WebSearch']);
    expect(field).toHaveValue('');
  });

  it('finds a tool by what it does, and adds it with the keyboard', async () => {
    setCronJobTools.mockResolvedValue({ job_id: 'planner' });
    renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: ['notify'] });
    const field = await screen.findByRole('combobox', { name: 'Add a tool' });
    await waitForTools(field);
    await userEvent.type(field, 'shell');
    expect(offered()).toEqual(['Bash']);
    await userEvent.clear(field);
    await userEvent.type(field, 'task');
    expect(offered()).toEqual(['task_create']);
    await userEvent.keyboard('{Enter}');
    expect(setCronJobTools).toHaveBeenLastCalledWith('planner', ['notify', 'task_create']);

    await userEvent.type(field, 'we');
    await userEvent.keyboard('{ArrowDown}{Enter}');
    expect(setCronJobTools).toHaveBeenLastCalledWith('planner', ['notify', 'WebSearch']);
    await userEvent.keyboard('{Escape}');
    expect(screen.queryByRole('listbox')).toBeNull();
  });

  it('tells what a tool is for on hover', async () => {
    // The tooltip measures its trigger.
    vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} });
    renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: ['notify'] });
    const field = await screen.findByRole('combobox', { name: 'Add a tool' });
    await waitForTools(field);
    await userEvent.hover(screen.getByText('notify', { selector: 'span' }));
    expect(await screen.findByRole('tooltip')).toHaveTextContent('Send an async notification to the user.');

    await userEvent.click(field);
    await userEvent.hover(screen.getByRole('option', { name: /task_create/ }));
    await vi.waitFor(() => expect(
      screen.getAllByRole('tooltip').map(tip => tip.textContent),
    ).toContain('Create a new task.'));
  });

  it('takes a tool off, and warns when notify is gone', async () => {
    setCronJobTools.mockResolvedValue({ job_id: 'planner' });
    const { unmount } = renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: ['notify', 'Bash'] });
    expect(screen.queryByText(/cannot send you its result/)).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Remove notify' }));
    expect(setCronJobTools).toHaveBeenLastCalledWith('planner', ['Bash']);
    unmount();

    renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: ['Bash'] });
    expect(screen.getByText('Without notify, the job cannot send you its result.')).toBeInTheDocument();
  });

  it('marks a name that the list leaves out, and does not call it nothing', async () => {
    vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} });
    renderSheet({ mcp: { mode: 'all', servers: [] }, tools_only: ['notify', 'Monitor'] });
    const field = await screen.findByRole('combobox', { name: 'Add a tool' });
    await waitForTools(field);
    expect(chips()).toEqual(['notify', 'Monitor (not listed)']);
    await userEvent.hover(screen.getByText('Monitor (not listed)'));
    expect(await screen.findByRole('tooltip')).toHaveTextContent(
      'If the runtime has a tool of this name, the job gets it',
    );
  });

  it('shows a chosen server that is no longer configured', async () => {
    renderSheet({ mcp: { mode: 'exclude', servers: ['old'] } });
    await screen.findByRole('switch', { name: 'chrome' });
    expect(screen.getByRole('switch', { name: 'old (not configured)' })).toHaveAttribute('aria-checked', 'false');
  });

  it('shows why a change failed', async () => {
    setCronJobMcp.mockRejectedValue(new Error('409: {"detail": "This instance is in lockdown."}'));
    renderSheet({ mcp: { mode: 'all', servers: [] } });
    await userEvent.click(await screen.findByRole('switch', { name: 'chrome' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('This instance is in lockdown.');
  });
});

const CHROME_TOOLS = [
  { name: 'browser_click', description: 'Perform click on a web page' },
  { name: 'browser_run_code_unsafe', description: 'Run a Playwright code snippet. Unsafe.' },
  { name: 'browser_file_upload', description: 'Upload one or multiple files' },
];

describe('the tools of an MCP server', () => {
  beforeEach(() => {
    listCronJobs.mockReset().mockResolvedValue({ jobs: [job()] });
    getCronSchedule.mockReset().mockResolvedValue({ next: null, jobs: [] });
    listCronMcpServers.mockReset().mockResolvedValue({
      servers: [{ name: 'chrome', type: 'http' }, { name: 'notion', type: 'stdio' }],
    });
    listCronTools.mockReset().mockResolvedValue({ tools: TOOLS });
    listCronMcpServerTools.mockReset().mockResolvedValue({ tools: CHROME_TOOLS, error: null });
    setCronJobMcpTools.mockReset().mockResolvedValue({ job_id: 'planner' });
    useCronStore.setState({ mcpServers: null, tools: null, serverTools: {}, savingMcp: null, mcpError: null });
  });
  afterEach(() => { vi.unstubAllGlobals(); });

  const field = async (server: string) => {
    const input = await screen.findByRole('combobox', { name: `Turn off a tool of ${server}` });
    await waitForTools(input);
    return input;
  };
  const offChips = (server: string) =>
    within(screen.getByRole('list', { name: `Tools of ${server} that are off` }))
      .getAllByRole('listitem').map(item => item.querySelector('span')!.textContent);

  it('offers the tools of a server only while it is on', async () => {
    renderSheet({ mcp: { mode: 'exclude', servers: ['chrome'] }, mcp_tools_exclude: { chrome: ['browser_click'] } });
    expect(await screen.findByRole('button', { name: 'Tools of notion' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Tools of chrome' })).toBeNull();
    expect(screen.queryByRole('combobox', { name: /Turn off a tool/ })).toBeNull();
  });

  it('turns a tool of a server off from its list, and on again', async () => {
    const { unmount } = renderSheet({ mcp: { mode: 'all', servers: [] }, mcp_tools_exclude: { notion: ['search'] } });
    await userEvent.click(await screen.findByRole('button', { name: 'Tools of chrome' }));
    expect(listCronMcpServerTools).toHaveBeenCalledWith('chrome');
    expect(screen.getByText('Tools of chrome that the job cannot use')).toBeInTheDocument();
    const input = await field('chrome');
    await userEvent.type(input, 'unsafe');
    expect(offered()).toEqual(['browser_run_code_unsafe']);
    await userEvent.click(screen.getByRole('option', { name: /browser_run_code_unsafe/ }));
    // The other server keeps its tools that are off.
    expect(setCronJobMcpTools).toHaveBeenLastCalledWith('planner', {
      notion: ['search'], chrome: ['browser_run_code_unsafe'],
    });
    unmount();

    renderSheet({ mcp: { mode: 'all', servers: [] }, mcp_tools_exclude: { chrome: ['browser_run_code_unsafe'] } });
    const button = await screen.findByRole('button', { name: 'Tools of chrome' });
    expect(button).toHaveTextContent('1 off');
    await userEvent.click(button);
    await field('chrome');
    expect(offChips('chrome')).toEqual(['browser_run_code_unsafe']);
    // Asked once: the list is kept in the store.
    expect(listCronMcpServerTools).toHaveBeenCalledTimes(1);
    await userEvent.click(screen.getByRole('button', { name: 'Remove browser_run_code_unsafe' }));
    expect(setCronJobMcpTools).toHaveBeenLastCalledWith('planner', null);
  });

  it('says when a server cannot be asked, takes a typed name, and keeps a server that is off', async () => {
    listCronMcpServerTools.mockResolvedValue({ tools: [], error: 'notion did not answer.' });
    renderSheet({ mcp: { mode: 'exclude', servers: ['chrome'] }, mcp_tools_exclude: { chrome: ['browser_click'] } });
    await userEvent.click(await screen.findByRole('button', { name: 'Tools of notion' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('notion did not answer. You can still type the name of a tool.');
    const input = await field('notion');
    await userEvent.type(input, 'search_pages');
    expect(screen.getByRole('option', { name: 'Turn off “search_pages”' })).toBeInTheDocument();
    await userEvent.keyboard('{Enter}');
    expect(setCronJobMcpTools).toHaveBeenLastCalledWith('planner', {
      chrome: ['browser_click'], notion: ['search_pages'],
    });
  });

  it('asks a server again after it failed', async () => {
    listCronMcpServerTools.mockRejectedValueOnce(new Error('500: {"detail": "Boom."}'));
    renderSheet({ mcp: { mode: 'all', servers: [] } });
    const button = await screen.findByRole('button', { name: 'Tools of chrome' });
    await userEvent.click(button);
    expect(await screen.findByRole('alert')).toHaveTextContent('Boom.');
    await userEvent.click(button);
    await userEvent.click(button);
    await field('chrome');
    expect(screen.queryByRole('alert')).toBeNull();
    expect(listCronMcpServerTools).toHaveBeenCalledTimes(2);
  });

  it('marks a name that the server does not list', async () => {
    vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} });
    renderSheet({ mcp: { mode: 'all', servers: [] }, mcp_tools_exclude: { chrome: ['browser_click', 'gone_tool'] } });
    await userEvent.click(await screen.findByRole('button', { name: 'Tools of chrome' }));
    await field('chrome');
    expect(offChips('chrome')).toEqual(['browser_click', 'gone_tool (not listed)']);
    await userEvent.hover(screen.getByText('gone_tool (not listed)'));
    expect(await screen.findByRole('tooltip')).toHaveTextContent('chrome did not list a tool of this name.');
  });

  it('shows why a change failed', async () => {
    setCronJobMcpTools.mockRejectedValue(new Error('400: {"detail": "Bad tool list."}'));
    renderSheet({ mcp: { mode: 'all', servers: [] } });
    await userEvent.click(await screen.findByRole('button', { name: 'Tools of chrome' }));
    await userEvent.type(await field('chrome'), 'click');
    await userEvent.keyboard('{Enter}');
    expect(await screen.findByText('Bad tool list.')).toBeInTheDocument();
  });
});

describe('the Active switch', () => {
  beforeEach(() => {
    setCronJobEnabled.mockReset();
    listCronJobs.mockReset();
    getCronSchedule.mockReset();
    getCronSchedule.mockResolvedValue({ next: null, jobs: [] });
    useCronStore.setState({ jobs: [job()], toggling: null, toggleError: null });
  });

  it('switches the job off and reloads the jobs', async () => {
    setCronJobEnabled.mockResolvedValue({ job_id: 'planner', enabled: false });
    listCronJobs.mockResolvedValue({ jobs: [job({ enabled: false })] });
    renderSheet();

    const toggle = screen.getByRole('switch', { name: 'Active' });
    expect(toggle).toHaveAttribute('aria-checked', 'true');
    await userEvent.click(toggle);

    expect(setCronJobEnabled).toHaveBeenCalledWith('planner', false);
    await vi.waitFor(() => expect(useCronStore.getState().jobs[0].enabled).toBe(false));
  });

  it('shows why a switch failed', async () => {
    setCronJobEnabled.mockRejectedValue(new Error('409: {"detail": "This instance is in lockdown."}'));
    renderSheet();

    await userEvent.click(screen.getByRole('switch', { name: 'Active' }));

    expect(await screen.findByRole('alert')).toHaveTextContent('This instance is in lockdown.');
    expect(listCronJobs).not.toHaveBeenCalled();
  });

  it('is not there for a source', () => {
    renderSheet({ id: 'source:mail', type: 'source', kind: 'source' });
    expect(screen.queryByRole('switch')).toBeNull();
  });
});

describe('opening the page', () => {
  beforeEach(() => {
    listCronJobs.mockReset();
    getCronLogs.mockReset();
    getCronSchedule.mockResolvedValue({ next: null, jobs: [] });
    getCronLogs.mockResolvedValue({ logs: [], total: 0, empty: 0, limit: 50, offset: 0 });
    useCronStore.setState({ jobs: [], selectedJobId: null, showEmpty: false });
  });

  it("opens on the first job's sheet, with the empty runs hidden", async () => {
    listCronJobs.mockResolvedValue({ jobs: [job({ id: 'digest' }), job({ id: 'triage' })] });

    await useCronStore.getState().open();

    expect(useCronStore.getState().selectedJobId).toBe('digest');
    await vi.waitFor(() => expect(getCronLogs).toHaveBeenCalledWith('digest', 50, 0, true));
  });

  it('selects the first job when the selected one is gone, on open and on refresh', async () => {
    listCronJobs.mockResolvedValue({ jobs: [job({ id: 'digest' }), job({ id: 'triage' })] });
    useCronStore.setState({ selectedJobId: 'removed' });

    await useCronStore.getState().open();

    expect(useCronStore.getState().selectedJobId).toBe('digest');
    expect(getCronLogs.mock.calls).toEqual([['digest', 50, 0, true]]);

    useCronStore.setState({ selectedJobId: 'triage' });
    listCronJobs.mockResolvedValue({ jobs: [job({ id: 'digest' })] });
    await useCronStore.getState().refresh();

    expect(useCronStore.getState().selectedJobId).toBe('digest');
    expect(getCronLogs).toHaveBeenLastCalledWith('digest', 50, 0, true);
  });

  it('keeps the list of all jobs on a refresh', async () => {
    listCronJobs.mockResolvedValue({ jobs: [job({ id: 'digest' })] });

    await useCronStore.getState().refresh();

    expect(useCronStore.getState().selectedJobId).toBeNull();
    expect(getCronLogs).toHaveBeenLastCalledWith(undefined, 50, 0, true);
  });

  it('keeps a job that was selected before', async () => {
    useCronStore.setState({ selectedJobId: 'triage' });
    listCronJobs.mockResolvedValue({ jobs: [job({ id: 'digest' }), job({ id: 'triage' })] });

    await useCronStore.getState().open();

    expect(useCronStore.getState().selectedJobId).toBe('triage');
    expect(getCronLogs).toHaveBeenCalledWith('triage', 50, 0, true);
  });
});

describe('loading the jobs', () => {
  beforeEach(() => {
    listCronJobs.mockReset();
    getCronSchedule.mockReset();
    useCronStore.setState({ jobs: [] });
  });

  it('puts each job next to its forecast', async () => {
    listCronJobs.mockResolvedValue({
      jobs: [job(), job({ id: 'digest' }), job({ id: 'source:mail', type: 'source' })],
    });
    getCronSchedule.mockResolvedValue({
      next: { at: '2030-01-01T10:00:00+00:00', name: 'digest', kind: 'cron' },
      jobs: [
        { id: 'planner', next_run: '2030-01-01T09:00:00+00:00', forecast: 'skip', reason: SKIP_REASON },
        { id: 'digest', next_run: '2030-01-01T10:00:00+00:00', forecast: 'run', reason: null },
      ],
    });

    await useCronStore.getState().loadJobs();

    await vi.waitFor(() =>
      expect(useCronStore.getState().jobs.map(j => [j.id, j.forecast, j.forecast_reason])).toEqual([
        ['planner', 'skip', SKIP_REASON],
        ['digest', 'run', null],
        ['source:mail', null, null],
      ]),
    );
  });

  it('still lists the jobs when the schedule cannot be read', async () => {
    const quiet = vi.spyOn(console, 'error').mockImplementation(() => {});
    listCronJobs.mockResolvedValue({ jobs: [job()] });
    getCronSchedule.mockRejectedValue(new Error('unreachable'));

    await useCronStore.getState().loadJobs();

    await vi.waitFor(() => expect(quiet).toHaveBeenCalled());
    expect(forecasts()).toEqual([['planner', null]]);
    quiet.mockRestore();
  });

  it('shows the jobs before their forecasts arrive', async () => {
    const pending = deferred<CronSchedule>();
    listCronJobs.mockResolvedValue({ jobs: [job()] });
    getCronSchedule.mockReturnValue(pending.promise);

    await useCronStore.getState().loadJobs();
    expect(forecasts()).toEqual([['planner', null]]);

    pending.resolve(scheduleSaying('skip'));
    await vi.waitFor(() => expect(forecasts()).toEqual([['planner', 'skip']]));
  });

  it('goes on without forecasts that take too long, keeping the last ones meanwhile', async () => {
    vi.useFakeTimers();
    const quiet = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      useCronStore.setState({ jobs: [job({ forecast: 'run' })] });
      listCronJobs.mockResolvedValue({ jobs: [job()] });
      let signal: AbortSignal | undefined;
      getCronSchedule.mockImplementation((given) => {
        signal = given;
        return new Promise<CronSchedule>(() => {});
      });

      await useCronStore.getState().loadJobs();
      expect(forecasts()).toEqual([['planner', 'run']]);

      await vi.advanceTimersByTimeAsync(FORECAST_TIMEOUT_MS);
      await vi.waitFor(() => expect(forecasts()).toEqual([['planner', null]]));
      expect(signal?.aborted).toBe(true);
    } finally {
      quiet.mockRestore();
      vi.useRealTimers();
    }
  });

  it("never lets an older load's forecasts replace a newer one's", async () => {
    const older = deferred<CronSchedule>();
    listCronJobs.mockResolvedValue({ jobs: [job()] });
    getCronSchedule.mockReturnValueOnce(older.promise).mockResolvedValueOnce(scheduleSaying('run'));

    await useCronStore.getState().loadJobs();
    await useCronStore.getState().loadJobs();
    await vi.waitFor(() => expect(forecasts()).toEqual([['planner', 'run']]));

    older.resolve(scheduleSaying('skip'));
    await new Promise(resolve => setTimeout(resolve, 0));
    expect(forecasts()).toEqual([['planner', 'run']]);
  });
});

function forecasts() {
  return useCronStore.getState().jobs.map(j => [j.id, j.forecast]);
}

function scheduleSaying(forecast: 'run' | 'skip'): CronSchedule {
  return {
    next: null,
    jobs: [{
      id: 'planner',
      next_run: '2030-01-01T09:00:00+00:00',
      forecast,
      reason: forecast === 'skip' ? SKIP_REASON : null,
    }],
  };
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(settle => { resolve = settle; });
  return { promise, resolve };
}

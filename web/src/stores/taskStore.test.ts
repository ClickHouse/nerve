import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Task } from '../api/client';

vi.mock('../api/client', async () => ({
  ...await vi.importActual<typeof import('../api/client')>('../api/client'),
  api: {
    moveTask: vi.fn(),
    updateTask: vi.fn(),
    getTaskBoard: vi.fn(),
    listTaskTags: vi.fn(),
    listTasks: vi.fn(),
    searchTasks: vi.fn(),
    getTask: vi.fn(async () => ({})),
  },
}));

const { api } = await import('../api/client');
const { ApiError } = await import('../api/hosted');
const { useTaskStore } = await import('./taskStore');

function task(id: string, status = 'pending', position = 0): Task {
  return {
    id, title: id, status, position,
    deadline: null, source: 'manual', source_url: null, tags: '',
    created_at: '2026-08-05T00:00:00Z', updated_at: '2026-08-05T00:00:00Z',
  };
}

const laneOrder = (status: string) =>
  useTaskStore.getState().lanes.find((l) => l.status === status)!.tasks.map((t) => t.id);

const laneTotal = (status: string) =>
  useTaskStore.getState().lanes.find((l) => l.status === status)!.total;

beforeEach(() => {
  vi.clearAllMocks();
  useTaskStore.setState({
    lanes: [
      {
        status: 'pending',
        total: 3,
        tasks: [task('a', 'pending', 1024), task('b', 'pending', 2048), task('c', 'pending', 3072)],
      },
      { status: 'in_progress', total: 1, tasks: [task('x', 'in_progress', 1024)] },
      { status: 'done', total: 0, tasks: [] },
    ],
    selectedTask: null,
    boardError: null,
    viewMode: 'board',
    searchQuery: '',
    tagFilter: '',
    statusSince: {},
  });
});

describe('applyLocalMove', () => {
  it('reorders within a lane', () => {
    useTaskStore.getState().applyLocalMove('c', {
      status: 'pending', beforeId: null, afterId: 'a',
    });
    expect(laneOrder('pending')).toEqual(['c', 'a', 'b']);
  });

  it('appends when there are no anchors', () => {
    useTaskStore.getState().applyLocalMove('a', {
      status: 'pending', beforeId: null, afterId: null,
    });
    expect(laneOrder('pending')).toEqual(['b', 'c', 'a']);
  });

  it('moves across lanes and fixes both totals', () => {
    useTaskStore.getState().applyLocalMove('a', {
      status: 'in_progress', beforeId: null, afterId: 'x',
    });
    expect(laneOrder('pending')).toEqual(['b', 'c']);
    expect(laneOrder('in_progress')).toEqual(['a', 'x']);
    // Counts drive the lane headers and the "+N more" affordance; a move
    // that shifts a card without shifting the totals shows a lane claiming
    // more cards than it can ever display.
    expect(laneTotal('pending')).toBe(2);
    expect(laneTotal('in_progress')).toBe(2);
  });
});

describe('moveTask', () => {
  it('applies optimistically before the request resolves', async () => {
    let resolveRequest: (v: { task: Task }) => void = () => {};
    vi.mocked(api.moveTask).mockReturnValue(
      new Promise((res) => { resolveRequest = res; }) as ReturnType<typeof api.moveTask>,
    );

    const pending = useTaskStore.getState().moveTask('c', {
      status: 'pending', beforeId: null, afterId: 'a',
    });

    // The card has already moved — that's the point of optimistic UI.
    expect(laneOrder('pending')).toEqual(['c', 'a', 'b']);
    resolveRequest({ task: task('c', 'pending', 512) });
    await pending;
    expect(laneOrder('pending')).toEqual(['c', 'a', 'b']);
  });

  it('reconciles the server row into the moved card', async () => {
    vi.mocked(api.moveTask).mockResolvedValue({
      task: { ...task('c', 'pending', 512), updated_at: '2026-08-05T09:00:00Z' },
    });

    await useTaskStore.getState().moveTask('c', {
      status: 'pending', beforeId: null, afterId: 'a',
    });

    const moved = useTaskStore.getState().lanes[0].tasks[0];
    // The server owns the rank; without adopting it the next drag computes
    // anchors from a position that never existed.
    expect(moved.position).toBe(512);
    expect(moved.updated_at).toBe('2026-08-05T09:00:00Z');
  });

  it('restarts the aging clock when the card changes lane', async () => {
    // Otherwise the badge keeps counting from the lane the card just left,
    // so the card you are actively working reads as the most stalled one on
    // the board — and nothing polls, so it stays wrong until a reload.
    useTaskStore.setState({ statusSince: { a: '2026-07-28T00:00:00Z' } });
    vi.mocked(api.moveTask).mockResolvedValue({
      task: { ...task('a', 'in_progress', 512), updated_at: '2026-08-05T09:00:00Z' },
    });

    await useTaskStore.getState().moveTask('a', {
      status: 'in_progress', beforeId: null, afterId: null,
    });

    expect(useTaskStore.getState().statusSince.a).toBe('2026-08-05T09:00:00Z');
  });

  it('leaves the aging clock alone on a reorder within a lane', async () => {
    // A reorder records no transition server-side, so resetting here would
    // let anyone clear an aging badge by nudging the card.
    useTaskStore.setState({ statusSince: { c: '2026-07-28T00:00:00Z' } });
    vi.mocked(api.moveTask).mockResolvedValue({
      task: { ...task('c', 'pending', 512), updated_at: '2026-08-05T09:00:00Z' },
    });

    await useTaskStore.getState().moveTask('c', {
      status: 'pending', beforeId: null, afterId: 'a',
    });

    expect(useTaskStore.getState().statusSince.c).toBe('2026-07-28T00:00:00Z');
  });

  it('rolls back to the exact prior order when the request fails', async () => {
    vi.mocked(api.moveTask).mockRejectedValue(new Error('409: conflict'));
    // Resync in flight but unresolved — this asserts the *immediate*
    // rollback, which is what the user sees while the refetch travels.
    vi.mocked(api.getTaskBoard).mockReturnValue(
      new Promise(() => {}) as ReturnType<typeof api.getTaskBoard>,
    );

    await useTaskStore.getState().moveTask('a', {
      status: 'in_progress', beforeId: null, afterId: 'x',
    });

    // Restored from the snapshot, not recomputed — totals included.
    expect(laneOrder('pending')).toEqual(['a', 'b', 'c']);
    expect(laneTotal('pending')).toBe(3);
    expect(laneOrder('in_progress')).toEqual(['x']);
    expect(useTaskStore.getState().boardError).toBeTruthy();
  });

  it('resyncs from the server after a failed move', async () => {
    vi.mocked(api.moveTask).mockRejectedValue(new Error('409: conflict'));
    // A rejected move means the board was already out of date, so the
    // snapshot is a stopgap: the server's state wins once it arrives.
    vi.mocked(api.getTaskBoard).mockResolvedValue({
      statuses: [],
      lanes: [
        { status: 'pending', total: 1, tasks: [task('b', 'pending', 2048)] },
        { status: 'in_progress', total: 1, tasks: [task('a', 'in_progress', 1024)] },
      ],
      status_since: {},
    });

    await useTaskStore.getState().moveTask('a', {
      status: 'in_progress', beforeId: null, afterId: 'x',
    });
    // Let the un-awaited resync settle.
    await vi.waitFor(() => expect(api.getTaskBoard).toHaveBeenCalled());
    await Promise.resolve();

    expect(laneOrder('pending')).toEqual(['b']);
    expect(laneOrder('in_progress')).toEqual(['a']);
  });
});

describe('handleTaskEvent', () => {
  it('updates a card in place when the lane is unchanged', () => {
    useTaskStore.getState().handleTaskEvent(
      { ...task('b', 'pending', 2048), title: 'renamed' },
    );
    expect(laneOrder('pending')).toEqual(['a', 'b', 'c']);
    expect(useTaskStore.getState().lanes[0].tasks[1].title).toBe('renamed');
    // An in-place edit must not inflate the count.
    expect(laneTotal('pending')).toBe(3);
  });

  it('gives a row of the list only the new state of its pull requests', () => {
    useTaskStore.setState({ tasks: [task('a'), task('b')], lanes: [] });
    const pull_requests = [{
      url: 'https://github.com/acme/widgets/pull/12', repo: 'acme/widgets', number: 12,
      state: 'merged' as const, review: null, checks_failed: 0, checks_running: 0,
      seen_at: null, error: null,
    }];
    useTaskStore.getState().handleTaskEvent({ ...task('b', 'done'), pull_requests });
    expect(useTaskStore.getState().tasks).toEqual([task('a'), { ...task('b'), pull_requests }]);
  });

  it('re-slots a card that changed status elsewhere', () => {
    useTaskStore.getState().handleTaskEvent(task('a', 'in_progress', 2048));

    expect(laneOrder('pending')).toEqual(['b', 'c']);
    // Inserted by rank, not appended: position 2048 sorts after x's 1024.
    expect(laneOrder('in_progress')).toEqual(['x', 'a']);
    expect(laneTotal('pending')).toBe(2);
    expect(laneTotal('in_progress')).toBe(2);
  });

  it('restarts the aging clock for a card it watched change lane', () => {
    useTaskStore.setState({ statusSince: { a: '2026-07-28T00:00:00Z' } });

    useTaskStore.getState().handleTaskEvent({
      ...task('a', 'in_progress', 2048), updated_at: '2026-08-05T09:00:00Z',
    });

    expect(useTaskStore.getState().statusSince.a).toBe('2026-08-05T09:00:00Z');
  });

  it('invents no entry time for a card it has never seen', () => {
    // An absent entry renders no badge, which is the right answer when we
    // genuinely don't know how long the card has been where it is.
    useTaskStore.getState().handleTaskEvent(task('new', 'pending', 0));

    expect(useTaskStore.getState().statusSince.new).toBeUndefined();
  });

  it('inserts a task the board has never seen', () => {
    useTaskStore.getState().handleTaskEvent(task('new', 'pending', 0));

    // Rank 0 sorts above everything — where a newly created task belongs.
    expect(laneOrder('pending')).toEqual(['new', 'a', 'b', 'c']);
    expect(laneTotal('pending')).toBe(4);
  });

  it('reloads instead of inserting into a lane it has not fully loaded', () => {
    // The lane holds 40 tasks and shows 3. An update for one of the other
    // 37 looks identical to a brand-new task from here, and inserting it
    // would count it twice — once in the page, once in the total that
    // drives "+N more".
    useTaskStore.setState({
      lanes: [
        { status: 'pending', total: 40, tasks: [task('a', 'pending', 1024)] },
        { status: 'in_progress', total: 1, tasks: [task('x', 'in_progress', 1024)] },
      ],
    });
    vi.mocked(api.getTaskBoard).mockResolvedValue({
      statuses: [], lanes: [], status_since: {},
    });

    useTaskStore.getState().handleTaskEvent(task('deep', 'pending', 9999));

    expect(api.getTaskBoard).toHaveBeenCalled();
    expect(laneOrder('pending')).toEqual(['a']);
    expect(laneTotal('pending')).toBe(40);
  });

  it('loads the board two times for many events that come together', async () => {
    useTaskStore.setState({ tagFilter: 'urgent' });
    const answers: (() => void)[] = [];
    const lanes = useTaskStore.getState().lanes;
    vi.mocked(api.getTaskBoard).mockImplementation(() => new Promise((resolve) => {
      answers.push(() => resolve({ statuses: [], lanes, status_since: {} }));
    }));

    for (const id of ['k', 'l', 'm']) useTaskStore.getState().handleTaskEvent(task(id));
    expect(answers).toHaveLength(1);
    answers[0]();
    // The events that came during the first load need one more.
    await vi.waitFor(() => expect(answers).toHaveLength(2));
    answers[1]();
    await new Promise((resolve) => setTimeout(resolve));
    expect(answers).toHaveLength(2);

    useTaskStore.getState().handleTaskEvent(task('n'));
    expect(answers).toHaveLength(3);
    answers[2]();
    await new Promise((resolve) => setTimeout(resolve));
  });

  it('reloads instead of showing a card the tag filter excludes', () => {
    // The lanes on screen are the filtered set, so a task that is missing
    // from them may simply not match. Inserting it puts a card on the board
    // that contradicts the filter the user set.
    useTaskStore.setState({ tagFilter: 'urgent' });
    vi.mocked(api.getTaskBoard).mockResolvedValue({
      statuses: [], lanes: [], status_since: {},
    });

    useTaskStore.getState().handleTaskEvent(task('chore', 'pending', 0));

    expect(api.getTaskBoard).toHaveBeenCalled();
    expect(laneOrder('pending')).toEqual(['a', 'b', 'c']);
  });

  it('reloads instead of showing a card the search excludes', () => {
    // Same reasoning as the tag filter, and it needs its own check: under a
    // search the server sets total to the match count, so the lane never
    // looks truncated.
    useTaskStore.setState({ searchQuery: 'encoder' });
    vi.mocked(api.getTaskBoard).mockResolvedValue({
      statuses: [], lanes: [], status_since: {},
    });

    useTaskStore.getState().handleTaskEvent(task('unrelated', 'pending', 0));

    expect(api.getTaskBoard).toHaveBeenCalled();
    expect(laneOrder('pending')).toEqual(['a', 'b', 'c']);
  });

  it('reloads when the status has no lane on this board', () => {
    vi.mocked(api.getTaskBoard).mockResolvedValue({ statuses: [], lanes: [], status_since: {} });

    useTaskStore.getState().handleTaskEvent(task('a', 'in_review', 1024));

    // Someone added a status; only a refetch can produce its column.
    expect(api.getTaskBoard).toHaveBeenCalled();
  });

  it('is a no-op on an empty board', () => {
    useTaskStore.setState({ lanes: [] });
    expect(() =>
      useTaskStore.getState().handleTaskEvent(task('a')),
    ).not.toThrow();
  });

  it('refreshes the open detail task without dropping its loaded content', () => {
    useTaskStore.setState({
      selectedTask: { ...task('a'), content: '# loaded markdown' },
    });

    useTaskStore.getState().handleTaskEvent(
      { ...task('a', 'in_progress', 1024), title: 'renamed' },
    );

    const sel = useTaskStore.getState().selectedTask!;
    expect(sel.title).toBe('renamed');
    expect(sel.status).toBe('in_progress');
    // The broadcast carries the row, not the file — merging must not blank
    // the markdown the detail view already fetched.
    expect(sel.content).toBe('# loaded markdown');
  });

  it('reads the sessions of the open detail task again and keeps its content', async () => {
    useTaskStore.setState({
      selectedTask: {
        ...task('a'), content: '# edited here',
        sessions: [{ id: 's-1', title: 'Plan the release', relation: 'created' }],
      },
    });
    const sessions = [
      { id: 's-1', title: 'Plan the release', relation: 'created' as const },
      { id: 's-2', title: 'Weekly triage', relation: 'updated' as const },
    ];
    vi.mocked(api.getTask).mockResolvedValue({
      ...task('a', 'in_progress'), content: '# from the server', sessions,
    });

    useTaskStore.getState().handleTaskEvent(task('a', 'in_progress', 1024));

    expect(api.getTask).toHaveBeenCalledWith('a');
    await vi.waitFor(() =>
      expect(useTaskStore.getState().selectedTask!.sessions).toEqual(sessions));
    expect(useTaskStore.getState().selectedTask!.content).toBe('# edited here');
  });

  it('does not read the detail for a broadcast of another task', () => {
    useTaskStore.setState({ selectedTask: task('b') });
    useTaskStore.getState().handleTaskEvent(task('a', 'in_progress', 1024));
    expect(api.getTask).not.toHaveBeenCalled();
  });
});

describe('setSearch', () => {
  it('refreshes the board when the board is on screen', async () => {
    // The bug this pins: setSearch called loadTasks(), which only fills
    // tasks[] — the list's state. The board renders from lanes[], so
    // typing in the search box filtered an array nothing was reading.
    useTaskStore.setState({ viewMode: 'board' });
    vi.mocked(api.getTaskBoard).mockResolvedValue({
      statuses: [], lanes: [], status_since: {},
    });

    useTaskStore.getState().setSearch('encoder');

    await vi.waitFor(() => expect(api.getTaskBoard).toHaveBeenCalled());
    expect(api.listTasks).not.toHaveBeenCalled();
  });

  it('sends the query to the board endpoint', async () => {
    useTaskStore.setState({ viewMode: 'board' });
    vi.mocked(api.getTaskBoard).mockResolvedValue({
      statuses: [], lanes: [], status_since: {},
    });

    useTaskStore.getState().setSearch('  encoder  ');

    await vi.waitFor(() =>
      expect(api.getTaskBoard).toHaveBeenCalledWith(
        expect.objectContaining({ q: 'encoder' }),
      ),
    );
  });

  it('omits the query entirely once search is cleared', async () => {
    useTaskStore.setState({ viewMode: 'board', searchQuery: 'encoder' });
    vi.mocked(api.getTaskBoard).mockResolvedValue({
      statuses: [], lanes: [], status_since: {},
    });

    useTaskStore.getState().setSearch('');

    // undefined, not '' — an empty q would make the server run a search
    // that matches nothing instead of listing the lane.
    await vi.waitFor(() =>
      expect(api.getTaskBoard).toHaveBeenCalledWith(
        expect.objectContaining({ q: undefined }),
      ),
    );
  });

  it('still refreshes the list in list view', async () => {
    useTaskStore.setState({ viewMode: 'list' });
    // A non-empty query routes through searchTasks, not listTasks.
    vi.mocked(api.searchTasks).mockResolvedValue({
      tasks: [], total: 0, limit: 0, offset: 0,
    });

    useTaskStore.getState().setSearch('encoder');

    await vi.waitFor(() => expect(api.searchTasks).toHaveBeenCalled());
    expect(api.getTaskBoard).not.toHaveBeenCalled();
  });
});

describe('loadTasks', () => {
  it('does not apply the board tag filter to the list', async () => {
    // tagFilter belongs to the board: only the facet bar sets it and only
    // the board renders it. Leaking it into the list silently hides rows in
    // a view with nothing to show for the filter and no way to clear it —
    // and only while the search box is empty, since /tasks/search takes no
    // tag, so the result set would change on typing for no visible reason.
    useTaskStore.setState({ viewMode: 'list', tagFilter: 'urgent' });
    vi.mocked(api.listTasks).mockResolvedValue({
      tasks: [], total: 0, limit: 0, offset: 0,
    });

    await useTaskStore.getState().loadTasks();

    expect(api.listTasks).toHaveBeenCalledWith(
      expect.not.objectContaining({ tag: expect.anything() }),
    );
  });
});

describe('loadTask', () => {
  const getTask = vi.mocked(api.getTask);
  const load = (id: string) => useTaskStore.getState().loadTask(id);
  const detail = () => {
    const { selectedTask, detailLoading } = useTaskStore.getState();
    return { id: selectedTask?.id, revision: selectedTask?.revision, detailLoading };
  };

  /** The next load of `id` runs until one of the returned functions is called. */
  function holdLoad(id: string, revision: number) {
    let end!: () => void;
    let fail!: () => void;
    getTask.mockReturnValueOnce(new Promise((resolve, reject) => {
      end = () => resolve({ ...task(id), revision });
      fail = () => reject(new Error('network down'));
    }));
    return { done: load(id), end, fail };
  }

  beforeEach(() => {
    getTask.mockReset();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    return () => { vi.restoreAllMocks(); };
  });

  it.each([
    ['of the same task', 'a', 'end'],
    ['of another task', 'b', 'end'],
    ['that fails', 'a', 'fail'],
  ] as const)('ignores an earlier load %s that ends first', async (_what, id, how) => {
    const earlier = holdLoad(id, 3);
    const current = holdLoad('a', 4);

    earlier[how]();
    await earlier.done;
    expect(detail()).toEqual({ id: undefined, revision: undefined, detailLoading: true });

    current.end();
    await current.done;
    expect(detail()).toEqual({ id: 'a', revision: 4, detailLoading: false });
  });

  it.each(['end', 'fail'] as const)('ignores an earlier load that ends last: %s', async (how) => {
    const earlier = holdLoad('b', 3);
    const current = holdLoad('a', 4);
    current.end();
    await current.done;

    earlier[how]();
    await earlier.done;

    expect(detail()).toEqual({ id: 'a', revision: 4, detailLoading: false });
  });

  it('shows nothing when the task was closed before the answer', async () => {
    const held = holdLoad('a', 3);
    useTaskStore.getState().clearSelectedTask();
    expect(detail().detailLoading).toBe(false);

    held.end();
    await held.done;

    expect(detail()).toEqual({ id: undefined, revision: undefined, detailLoading: false });
  });

  it('shows no task when the load fails', async () => {
    const held = holdLoad('a', 3);
    held.fail();
    await held.done;
    expect(detail()).toEqual({ id: undefined, revision: undefined, detailLoading: false });
  });
});

describe('saveTaskContent', () => {
  const updateTask = vi.mocked(api.updateTask);
  const getTask = vi.mocked(api.getTask);
  const save = (content: string) => useTaskStore.getState().saveTaskContent('a', content);
  const selected = () => useTaskStore.getState().selectedTask;

  const saved = (revision: number) => ({
    task: { ...task('a'), revision }, task_id: 'a', updated: true,
  });
  const conflict = () => new ApiError(409, JSON.stringify({
    detail: { message: 'The task changed', reason: 'revision_conflict', task: task('a') },
  }));

  beforeEach(() => {
    updateTask.mockReset();
    getTask.mockReset();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    useTaskStore.setState({ selectedTask: { ...task('a'), content: 'loaded', revision: 3 } });
    return () => { vi.restoreAllMocks(); };
  });

  it('sends the revision of the loaded text, then the one of the saved text', async () => {
    updateTask.mockResolvedValueOnce(saved(5)).mockResolvedValueOnce(saved(7));

    expect(await save('one')).toBe('saved');
    expect(await save('two')).toBe('saved');

    expect(updateTask.mock.calls).toEqual([
      ['a', { content: 'one', expect_revision: 3 }],
      ['a', { content: 'two', expect_revision: 5 }],
    ]);
    expect(selected()).toMatchObject({ content: 'two', revision: 7 });
  });

  it('keeps the revision of the loaded text when the row changes', async () => {
    getTask.mockResolvedValue({ sessions: [] });
    useTaskStore.getState().handleTaskEvent({ ...task('a', 'in_progress'), revision: 9 });
    updateTask.mockResolvedValueOnce(saved(10));

    await save('mine');

    expect(updateTask).toHaveBeenCalledWith('a', { content: 'mine', expect_revision: 3 });
  });

  it('reports a conflict and takes the new text when somebody else changed it', async () => {
    updateTask.mockRejectedValueOnce(conflict()).mockResolvedValueOnce(saved(9));
    getTask.mockResolvedValueOnce({ ...task('a'), content: 'theirs', revision: 8 });

    expect(await save('mine')).toBe('conflict');
    expect(updateTask).toHaveBeenCalledTimes(1);
    expect(selected()).toMatchObject({ content: 'theirs', revision: 8 });

    // The person has been told about revision 8, so a second save replaces it.
    expect(await save('mine')).toBe('saved');
    expect(updateTask).toHaveBeenLastCalledWith('a', { content: 'mine', expect_revision: 8 });
  });

  it('reports a conflict when the text changes before the next try', async () => {
    updateTask.mockRejectedValueOnce(conflict()).mockRejectedValueOnce(conflict());
    getTask
      .mockResolvedValueOnce({ ...task('a'), content: 'loaded', revision: 4 })
      .mockResolvedValueOnce({ ...task('a'), content: 'theirs', revision: 5 });

    expect(await save('mine')).toBe('conflict');
    expect(updateTask).toHaveBeenLastCalledWith('a', { content: 'mine', expect_revision: 4 });
    expect(selected()).toMatchObject({ content: 'theirs', revision: 5 });
  });

  it.each([
    ['only the row changed, for example by a comment', 'loaded'],
    ['the text of this save is there already', 'mine'],
  ])('saves without a question when %s', async (_why, content) => {
    updateTask.mockRejectedValueOnce(conflict()).mockResolvedValueOnce(saved(9));
    getTask.mockResolvedValueOnce({ ...task('a'), content, revision: 8 });

    expect(await save('mine')).toBe('saved');

    expect(updateTask).toHaveBeenLastCalledWith('a', { content: 'mine', expect_revision: 8 });
    expect(selected()).toMatchObject({ content: 'mine', revision: 9 });
  });

  it('leaves a task that was opened again alone when a save of before ends', async () => {
    let answer!: (latest: Task) => void;
    updateTask.mockRejectedValueOnce(conflict());
    getTask
      .mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }))
      .mockResolvedValueOnce({ ...task('a'), content: 'loaded', revision: 3 });

    const saving = save('mine');
    await vi.waitFor(() => expect(getTask).toHaveBeenCalledTimes(1));
    useTaskStore.getState().clearSelectedTask();
    await useTaskStore.getState().loadTask('a');
    answer({ ...task('a'), content: 'theirs', revision: 8 });

    expect(await saving).toBe('conflict');
    // The next save is an edit of this text, so it must not pass for one of
    // revision 8.
    expect(selected()).toMatchObject({ content: 'loaded', revision: 3 });
  });

  it.each([
    ['the next task opens', () => useTaskStore.getState().loadTask('b')],
    ['the task closes', async () => useTaskStore.getState().clearSelectedTask()],
  ])('does not count as a save of the next visit when %s', async (_when, leave) => {
    const ends: Array<() => void> = [];
    updateTask.mockImplementation(() => new Promise((resolve) => {
      ends.push(() => resolve(saved(9)));
    }));
    getTask.mockResolvedValue({ ...task('b'), content: 'other', revision: 1 });
    const saving = () => useTaskStore.getState().saving;

    const earlier = save('mine');
    expect(saving()).toBe(true);
    await leave();
    expect(saving()).toBe(false);

    await useTaskStore.getState().loadTask('b');
    const next = useTaskStore.getState().saveTaskContent('b', 'more');
    ends[0]();
    expect(await earlier).toBe('saved');
    expect(saving()).toBe(true);

    ends[1]();
    expect(await next).toBe('saved');
    expect(saving()).toBe(false);
  });

  it('reports any other error as a failed save', async () => {
    updateTask.mockRejectedValueOnce(new ApiError(409, '{"detail":"Plan closed"}'));

    expect(await save('mine')).toBe('failed');

    expect(getTask).not.toHaveBeenCalled();
    expect(selected()).toMatchObject({ content: 'loaded', revision: 3 });
    expect(useTaskStore.getState().saving).toBe(false);
  });
});

import { act, render as rtlRender, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ReactElement } from 'react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { MockInstance } from 'vitest';

import { api, type Task } from '../../api/client';
import { ApiError } from '../../api/hosted';
import { useActorStore } from '../../stores/actorStore';
import { useTaskStatusStore } from '../../stores/taskStatusStore';
import { useTaskStore } from '../../stores/taskStore';
import { TaskDetailBody } from './TaskDetailBody';

vi.mock('../../api/client', async () => ({
  ...await vi.importActual<typeof import('../../api/client')>('../../api/client'),
  api: {
    updateTask: vi.fn(),
    getTask: vi.fn(),
    getTaskPlans: vi.fn(async () => ({ plans: [] })),
    listTaskComments: vi.fn(async () => ({ comments: [] })),
  },
  // The timeline's actor labels read the viewer through the auth store,
  // which wires these on import.
  setToken: vi.fn(), clearToken: vi.fn(), getToken: vi.fn(),
  setUnauthorizedHandler: vi.fn(),
}));

/**
 * The dirty guard is the one piece of behaviour here that a reader cannot
 * verify by looking: it only shows itself when a re-render arrives while the
 * textarea holds unsaved text. Now that the full page and the board's modal
 * both render this component, a regression would silently discard typing in
 * two places at once.
 */

function task(content: string, updatedAt = '2026-08-05T00:00:00Z'): Task & { content: string } {
  return {
    id: 't1', title: 'Fix the encoder', status: 'pending', position: 1024,
    deadline: null, source: 'manual', source_url: null, tags: '',
    created_at: '2026-08-05T00:00:00Z', updated_at: updatedAt,
    content,
  };
}

// The plan section links to the plan page, so the body needs a router.
const render = (ui: ReactElement) => rtlRender(ui, { wrapper: MemoryRouter });

const editor = () => screen.getByPlaceholderText('Task content...');
const saveButton = () => screen.queryByRole('button', { name: /save/i });

async function startEditing() {
  await userEvent.click(screen.getByTitle('Edit'));
}

describe('TaskDetailBody content sync', () => {
  it('adopts the task content when nothing has been typed', async () => {
    const { rerender } = render(<TaskDetailBody task={task('# original')} />);
    await startEditing();
    expect(editor()).toHaveValue('# original');

    rerender(<TaskDetailBody task={task('# rewritten elsewhere')} />);

    // Clean editor: the newer content is strictly better than what is shown.
    expect(editor()).toHaveValue('# rewritten elsewhere');
  });

  it('keeps unsaved edits when the task content changes underneath', async () => {
    const { rerender } = render(<TaskDetailBody task={task('# original')} />);
    await startEditing();
    await userEvent.type(editor(), ' plus my notes');
    expect(editor()).toHaveValue('# original plus my notes');

    rerender(<TaskDetailBody task={task('# rewritten elsewhere')} />);

    // The whole point: an incoming update must not throw away typing.
    expect(editor()).toHaveValue('# original plus my notes');
  });

  it('offers Save only once something has been typed', async () => {
    render(<TaskDetailBody task={task('# original')} />);
    await startEditing();
    expect(screen.queryByRole('button', { name: /save/i })).not.toBeInTheDocument();

    await userEvent.type(editor(), '!');

    expect(screen.getByRole('button', { name: /save/i })).toBeInTheDocument();
  });
});

/**
 * A save that fails has to look different from a save that worked. The old
 * code cleared `dirty` either way, which hid the Save button and left the
 * editor looking settled while the only copy of the text was still in the
 * browser — the user found out on the next reload.
 */
describe('TaskDetailBody failed saves', () => {
  const updateTask = vi.mocked(api.updateTask);
  let consoleError: MockInstance;

  const savedResponse = (content: string) => ({
    task: task(content), task_id: 't1', updated: true,
  });

  beforeEach(() => {
    updateTask.mockReset();
    // The store logs the rejection deliberately. Swallow it here so a genuine
    // React warning still stands out in the run output.
    consoleError = vi.spyOn(console, 'error').mockImplementation(() => {});
  });

  afterEach(() => {
    consoleError.mockRestore();
  });

  async function typeAndFailToSave(addition = ' plus my notes') {
    render(<TaskDetailBody task={task('# original')} />);
    await startEditing();
    await userEvent.type(editor(), addition);
    await userEvent.click(screen.getByRole('button', { name: /save/i }));
    return screen.findByRole('alert');
  }

  it('says the save failed and keeps offering the retry', async () => {
    updateTask.mockRejectedValue(new Error('network down'));

    expect(await typeAndFailToSave()).toHaveTextContent(/save failed/i);

    // The edit is still in the box, and still offered for saving. Before the
    // fix the button vanished, which read as "saved".
    expect(editor()).toHaveValue('# original plus my notes');
    expect(saveButton()).toBeInTheDocument();
  });

  it('keeps the failed edit safe from an update arriving underneath', async () => {
    updateTask.mockRejectedValue(new Error('network down'));
    const { rerender } = render(<TaskDetailBody task={task('# original')} />);
    await startEditing();
    await userEvent.type(editor(), ' plus my notes');
    await userEvent.click(screen.getByRole('button', { name: /save/i }));
    await screen.findByRole('alert');

    rerender(<TaskDetailBody task={task('# rewritten elsewhere')} />);

    // `dirty` staying set is what keeps the content-sync guard armed. Clearing
    // it on a failure would hand the only copy of the text to the next
    // re-render, which is how the edit actually got lost.
    expect(editor()).toHaveValue('# original plus my notes');
  });

  it('clears the failure once a retry succeeds', async () => {
    updateTask
      .mockRejectedValueOnce(new Error('network down'))
      .mockResolvedValueOnce(savedResponse('# original!'));

    await typeAndFailToSave('!');
    await userEvent.click(screen.getByRole('button', { name: /save/i }));

    await waitFor(() => expect(screen.queryByRole('alert')).not.toBeInTheDocument());
    expect(saveButton()).not.toBeInTheDocument();
  });

  it('clears the failure as soon as the user edits again', async () => {
    updateTask.mockRejectedValue(new Error('network down'));

    await typeAndFailToSave('!');
    await userEvent.type(editor(), '?');

    // Stale complaint about text the user has already moved past, but the
    // edit is still unsaved so Save has to stay.
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(saveButton()).toBeInTheDocument();
  });
});

/** The page: the body shows the task of the store. */
function Page() {
  const selected = useTaskStore((s) => s.selectedTask);
  return selected && <TaskDetailBody task={selected} />;
}

const conflictError = () => new ApiError(409, JSON.stringify({
  detail: { message: 'The task changed', reason: 'revision_conflict', task: task('') },
}));

describe('TaskDetailBody during a save', () => {
  const updateTask = vi.mocked(api.updateTask);
  const ctrlS = () => userEvent.keyboard('{Control>}s{/Control}');
  const response = (revision: number) => ({
    task: { ...task(''), revision }, task_id: 't1', updated: true,
  });

  /** The next save runs until the returned function is called. */
  function holdSave(revision: number) {
    let end!: () => void;
    updateTask.mockReturnValueOnce(new Promise((resolve) => {
      end = () => resolve(response(revision));
    }));
    return () => act(async () => end());
  }

  beforeEach(async () => {
    updateTask.mockReset();
    useTaskStore.setState({ selectedTask: { ...task('# original'), revision: 3 } });
    render(<Page />);
    await startEditing();
    await userEvent.type(editor(), '!');
  });

  afterEach(() => {
    useTaskStore.setState({ selectedTask: null });
  });

  it('starts no second save', async () => {
    const end = holdSave(5);
    await ctrlS();
    await userEvent.type(editor(), '?');
    await ctrlS();

    expect(screen.getByRole('button', { name: 'Saving...' })).toBeDisabled();
    expect(updateTask).toHaveBeenCalledTimes(1);
    await end();
  });

  it.each([
    ['during the save', false],
    // The first try gets a conflict, because of a comment.
    ['during the second try', true],
  ])('keeps what was typed %s as not saved', async (_when, retry) => {
    if (retry) {
      updateTask.mockRejectedValueOnce(conflictError());
      vi.mocked(api.getTask).mockResolvedValueOnce({ ...task('# original'), revision: 4 });
    }
    const end = holdSave(5);
    await ctrlS();
    await waitFor(() => expect(updateTask).toHaveBeenCalledTimes(retry ? 2 : 1));
    await userEvent.type(editor(), '?');
    await end();

    expect(editor()).toHaveValue('# original!?');
    expect(saveButton()).toBeEnabled();

    updateTask.mockResolvedValueOnce(response(6));
    await ctrlS();
    expect(updateTask).toHaveBeenLastCalledWith('t1', {
      content: '# original!?', expect_revision: 5,
    });
    await waitFor(() => expect(saveButton()).not.toBeInTheDocument());

    // All is saved now, so there is nothing to send.
    updateTask.mockClear();
    await ctrlS();
    expect(updateTask).not.toHaveBeenCalled();
  });
});

describe('TaskDetailBody after another visit', () => {
  const updateTask = vi.mocked(api.updateTask);
  const getTask = vi.mocked(api.getTask);

  beforeEach(() => { updateTask.mockReset(); });

  afterEach(() => {
    getTask.mockReset();
    useTaskStore.getState().clearSelectedTask();
  });

  it('saves the text of this visit with its own revision', async () => {
    let answer!: (earlier: Task) => void;
    getTask
      .mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }))
      .mockResolvedValueOnce({ ...task('# original'), revision: 3 });
    // The save of the earlier visit gets no answer.
    updateTask.mockReturnValue(new Promise(() => {}));
    const { loadTask, saveTaskContent } = useTaskStore.getState();
    const earlier = loadTask('t0');
    void saveTaskContent('t0', '# other');

    render(<Page />);
    await act(() => loadTask('t1'));
    await startEditing();
    await userEvent.type(editor(), '!');
    await act(async () => {
      answer({ ...task('# not seen'), revision: 4 });
      await earlier;
    });
    await userEvent.click(screen.getByRole('button', { name: 'Save' }));

    expect(updateTask).toHaveBeenLastCalledWith('t1', {
      content: '# original!', expect_revision: 3,
    });
  });
});

describe('TaskDetailBody conflicts', () => {
  const updateTask = vi.mocked(api.updateTask);

  /** The person adds " mine" while somebody else changed the text. */
  async function saveIntoConflict() {
    updateTask.mockReset();
    updateTask.mockRejectedValueOnce(conflictError());
    vi.mocked(api.getTask).mockResolvedValueOnce({ ...task('# theirs'), revision: 8 });
    useTaskStore.setState({ selectedTask: { ...task('# original'), revision: 3 } });
    render(<Page />);
    await startEditing();
    await userEvent.type(editor(), ' mine');
    await userEvent.keyboard('{Control>}s{/Control}');
    expect(await screen.findByRole('alert')).toHaveTextContent(/changed in the meantime/i);
  }

  afterEach(() => {
    useTaskStore.setState({ selectedTask: null });
  });

  it('keeps the text of the person and does not save over the new text by accident', async () => {
    await saveIntoConflict();
    expect(editor()).toHaveValue('# original mine');

    await userEvent.type(editor(), '!');
    await userEvent.keyboard('{Control>}s{/Control}');

    expect(updateTask).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole('button', { name: 'Save' })).not.toBeInTheDocument();
    expect(screen.getByRole('alert')).toBeInTheDocument();
    expect(editor()).toHaveValue('# original mine!');
  });

  it('loads the new text', async () => {
    await saveIntoConflict();

    await userEvent.click(screen.getByRole('button', { name: 'Load the new text' }));

    expect(editor()).toHaveValue('# theirs');
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(saveButton()).not.toBeInTheDocument();

    // The next edit starts from the new text.
    updateTask.mockResolvedValueOnce({
      task: { ...task(''), revision: 9 }, task_id: 't1', updated: true,
    });
    await userEvent.type(editor(), '!');
    await userEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(updateTask).toHaveBeenLastCalledWith('t1', { content: '# theirs!', expect_revision: 8 });
  });

  it('saves over the new text', async () => {
    await saveIntoConflict();
    updateTask.mockResolvedValueOnce({
      task: { ...task(''), revision: 9 }, task_id: 't1', updated: true,
    });

    await userEvent.click(screen.getByRole('button', { name: 'Save over it' }));

    expect(updateTask).toHaveBeenLastCalledWith('t1', {
      content: '# original mine', expect_revision: 8,
    });
    await waitFor(() => expect(screen.queryByRole('alert')).not.toBeInTheDocument());
    expect(editor()).toHaveValue('# original mine');
    expect(saveButton()).not.toBeInTheDocument();
  });
});

describe('TaskDetailBody plan', () => {
  const getTaskPlans = vi.mocked(api.getTaskPlans);

  it('shows a plan that the agent proposes while the task is open', async () => {
    getTaskPlans.mockResolvedValueOnce({ plans: [] });
    const { rerender } = render(<TaskDetailBody task={task('# original')} />);
    await waitFor(() => expect(getTaskPlans).toHaveBeenCalledWith('t1'));
    expect(screen.queryByRole('region', { name: 'Plan' })).not.toBeInTheDocument();

    // plan_propose writes a note on the task, and the task_updated broadcast
    // carries the new updated_at.
    getTaskPlans.mockResolvedValueOnce({
      plans: [{ id: 'plan-1', task_id: 't1', status: 'pending', version: 1, feedback: null }],
    });
    rerender(<TaskDetailBody task={task('# original', '2026-08-05T01:00:00Z')} />);

    expect(await screen.findByText('Plan v1 waits for your review')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Review' })).toBeInTheDocument();
  });
});

describe('TaskDetailBody status', () => {
  beforeEach(() => {
    useTaskStatusStore.setState({
      statuses: [
        { name: 'pending', label: 'Pending', color: '#6b7280', description: '', is_system: 1, sort_order: 0 },
        { name: 'done', label: 'Done', color: '#22c55e', description: '', is_system: 1, sort_order: 1 },
      ],
      loaded: true,
    });
  });
  afterEach(() => {
    useTaskStatusStore.setState({ statuses: [], loaded: false });
  });

  it('shows the status once, as the Status select', () => {
    render(<TaskDetailBody task={task('# original')} />);

    expect(screen.getByRole('combobox', { name: 'Status' })).toHaveValue('pending');
    // The label shows only as an option of the select, not as a second badge.
    for (const el of screen.getAllByText('Pending')) {
      expect(el.tagName).toBe('OPTION');
    }
  });
});

describe('TaskDetailBody creator', () => {
  it('marks a task that another agent created', () => {
    useActorStore.setState({
      actors: {
        'actor-helper': {
          id: 'actor-helper', kind: 'agent', display_name: 'Helper', username: null,
        },
      },
    });

    render(<TaskDetailBody task={{ ...task('# from Helper'), created_by_actor_id: 'actor-helper' }} />);

    expect(screen.getByText('From Helper (agent)')).toBeInTheDocument();
  });

  it('shows the mark when it is the only fact of the task', () => {
    useActorStore.setState({
      actors: {
        'actor-helper': {
          id: 'actor-helper', kind: 'agent', display_name: 'Helper', username: null,
        },
      },
    });

    render(<TaskDetailBody task={{ ...task('# alone'), source: '', created_by_actor_id: 'actor-helper' }} />);

    expect(screen.getByText('From Helper (agent)')).toBeInTheDocument();
  });
});

import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';

import type { Task } from '../../api/client';
import type { TaskPullRequest } from '../../types/github';
import { BoardCard } from './Board/BoardCard';
import { TaskCard } from './TaskCard';
import { TaskPullRequestChip } from './TaskPullRequestChip';

function pull(fields: Partial<TaskPullRequest> = {}): TaskPullRequest {
  const number = fields.number ?? 214;
  return {
    url: `https://github.com/acme/widgets/pull/${number}`, repo: 'acme/widgets', number,
    state: 'open', review: null, checks_failed: 0, checks_running: 0,
    seen_at: '2026-08-05T00:00:00Z', error: null,
    ...fields,
  };
}

function task(pull_requests?: TaskPullRequest[]): Task {
  return {
    id: 't1', title: 'Write the release notes', status: 'pending', position: 1024,
    deadline: null, source: 'manual', source_url: null, tags: '',
    created_at: '2026-08-05T00:00:00Z', updated_at: '2026-08-05T00:00:00Z',
    pull_requests,
  };
}

describe('TaskPullRequestChip', () => {
  const merged = pull({ number: 1, state: 'merged', checks_failed: 3 });
  it.each<[string, TaskPullRequest[], string]>([
    ['#214 merged', [pull({ state: 'merged', checks_failed: 2, review: 'approved' })], 'faint'],
    ['#214 closed', [pull({ state: 'closed', checks_failed: 2 })], 'faint'],
    ['#214, 2 checks failed', [pull({ checks_failed: 2, review: 'approved' })], 'red'],
    ['#214, 1 check failed', [pull({ state: 'draft', checks_failed: 1 })], 'red'],
    ['#214 changes requested', [pull({ review: 'changes_requested' })], 'faint'],
    ['#214 approved', [pull({ review: 'approved', checks_running: 4 })], 'success'],
    ['#214 draft', [pull({ state: 'draft', review: 'review_required' })], 'faint'],
    ['#214 in review', [pull({ review: 'review_required' })], 'faint'],
    ['#214', [pull({ state: null, seen_at: null, error: 'gh_unavailable' })], 'faint'],
    ['3 PRs, 1 merged', [merged, pull(), pull({ number: 215, state: 'closed' })], 'faint'],
    ['2 PRs, merged', [merged, pull({ state: 'merged' })], 'faint'],
    ['3 PRs, 2 checks failed', [merged, pull({ checks_failed: 1 }), pull({ number: 215, checks_failed: 1 })], 'red'],
    ['2 PRs', [pull(), pull({ number: 215 })], 'faint'],
  ])('says "%s"', (text, pulls, tone) => {
    render(<TaskPullRequestChip task={task(pulls)} size={10} />);
    expect(screen.getByText(text).className).toContain(tone);
  });

  it.each([undefined, []])('shows nothing for a task without a pull request', (pulls) => {
    const { container } = render(<TaskPullRequestChip task={task(pulls)} size={10} />);
    expect(container).toBeEmptyDOMElement();
  });

  it('is on the card of the board and of the list', () => {
    render(
      <MemoryRouter>
        <BoardCard task={task([pull()])} onOpen={vi.fn()} />
        <TaskCard task={task([pull()])} onStatusChange={vi.fn()} />
      </MemoryRouter>,
    );
    expect(screen.getAllByText('#214 in review').map(chip => chip.title))
      .toEqual(['acme/widgets#214', 'acme/widgets#214']);
  });
});

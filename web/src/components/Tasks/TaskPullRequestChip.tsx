import type { Task } from '../../api/client';
import type { TaskPullRequest } from '../../types/github';
import { GitPullRequest } from '../ui/icons';

const GREY = 'text-text-faint';
const RED = 'text-hue-red';
const GREEN = 'text-success';

function failedChecks(pulls: TaskPullRequest[]): string {
  const count = pulls.reduce(
    (sum, { state, checks_failed }) => sum + (state === 'open' || state === 'draft' ? checks_failed : 0), 0,
  );
  if (count === 0) return '';
  return count === 1 ? ', 1 check failed' : `, ${count} checks failed`;
}

/** The words for the pull requests of a task, and their colour. */
function words(pulls: TaskPullRequest[]): { text: string; tone: string } {
  const failed = failedChecks(pulls);
  if (pulls.length > 1) {
    const name = `${pulls.length} PRs`;
    if (failed) return { text: name + failed, tone: RED };
    const merged = pulls.filter(({ state }) => state === 'merged').length;
    if (merged === 0) return { text: name, tone: GREY };
    return { text: `${name}, ${merged === pulls.length ? 'merged' : `${merged} merged`}`, tone: GREY };
  }
  const [{ number, state, review }] = pulls;
  const name = `#${number}`;
  if (state === null) return { text: name, tone: GREY };
  if (state === 'merged' || state === 'closed') return { text: `${name} ${state}`, tone: GREY };
  if (failed) return { text: name + failed, tone: RED };
  if (review === 'changes_requested') return { text: `${name} changes requested`, tone: GREY };
  if (review === 'approved') return { text: `${name} approved`, tone: GREEN };
  return { text: `${name} ${state === 'draft' ? 'draft' : 'in review'}`, tone: GREY };
}

/** One short text on a task card for the pull requests that the task ends with. */
export function TaskPullRequestChip({ task, size }: { task: Task; size: number }) {
  const pulls = task.pull_requests ?? [];
  if (pulls.length === 0) return null;
  const { text, tone } = words(pulls);
  return (
    <span
      className={`flex items-center gap-1 whitespace-nowrap ${tone}`}
      title={pulls.map(({ repo, number }) => `${repo}#${number}`).join(', ')}
    >
      <GitPullRequest size={size} aria-hidden="true" /> {text}
    </span>
  );
}

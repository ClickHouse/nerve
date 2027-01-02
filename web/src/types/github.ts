// `GET /api/github/pulls`: pull request summaries for the PR cards.

export type PullRequestState = 'draft' | 'open' | 'merged' | 'closed';

export type PullRequestReview = 'approved' | 'changes_requested' | 'review_required';

/** `no_access`: gh could not read the pull request (no login, no permission,
 *  no such pull request). `gh_unavailable`: gh is missing or did not answer. */
export type PullRequestError = 'no_access' | 'gh_unavailable';

export interface PullRequestChecks {
  passed: number;
  failed: number;
  running: number;
  /** Check runs that ended without a result: stopped, or set aside by GitHub. */
  cancelled: number;
}

export interface PullRequestSummary {
  /** `owner/repo` */
  repo: string;
  number: number;
  title: string;
  state: PullRequestState;
  review: PullRequestReview | null;
  checks: PullRequestChecks;
  head_ref: string | null;
  base_ref: string | null;
}

/** One result per requested URL: `pull` or `error`, never both. */
export interface PullRequestResult {
  url: string;
  pull: PullRequestSummary | null;
  error: PullRequestError | null;
}

/** A pull request that a task ends with, in each task row. */
export interface TaskPullRequest {
  url: string;
  /** `owner/repo` */
  repo: string;
  number: number;
  /** null until Nerve has read the pull request from GitHub. */
  state: PullRequestState | null;
  review: PullRequestReview | null;
  checks_failed: number;
  checks_running: number;
  /** When GitHub gave this state. */
  seen_at: string | null;
  /** Why the last read failed. The state is then the one from `seen_at`. */
  error: PullRequestError | null;
}

/** A pull request in the detail of a task, also one that is only related. */
export interface TaskLink extends TaskPullRequest {
  title: string | null;
  /** null until Nerve has read the pull request from GitHub. */
  role: 'closes' | 'related' | null;
  found_by: 'note' | 'source' | 'chat' | 'tool' | 'old';
}

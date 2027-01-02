# Task System

## Overview

Tasks are stored as markdown files with a SQLite index for querying. The agent manages tasks via built-in MCP tools.

## File Structure

```
workspace/memory/tasks/
├── active/
│   ├── 2026-02-25-fix-auth.md
│   └── 2026-02-26-review-pr.md
└── done/
    └── 2026-02-20-setup-cron.md
```

## Task File Format

```markdown
# Fix Auth Token Expiry

**Source:** https://github.com/...
**Deadline:** 2026-02-28

Context and details here...

## Updates
- 2026-02-25: Created
- 2026-02-26: Started investigation
- 2026-02-27: DONE — Fixed in PR #123
```

## Task ID

Generated from date + slugified title: `2026-02-25-fix-auth-token-expiry`

The slug is the title truncated to 40 characters, so two titles that differ only past that cut collide on the same day. `task_create` never writes over an existing task: an ID already held by a task row, or by a file in `active/` or `done/`, is skipped and the new task takes the next free suffix (`2026-02-25-fix-auth-token-expiry-2`). Completed tasks keep their IDs reserved, so a finished task is never resurrected as a new one. Past 99 suffixes on one base the create is refused instead. The response names the ID that was actually claimed — use that one, not an ID derived from the title.

## Statuses

Statuses are configurable (`task_status_list`, `task_status_create`, and the board's status manager). These ship with Nerve:

- `backlog`: not ready for work yet. No built-in cron job or gate selects it, so the agent does not pick it up. The New Task dialog uses it as its default.
- `pending`: ready for work. The default of `task_create`. The `task-planner` job and the example work jobs gate on it.
- `plan_review`: a plan for the task waits for a human decision. `plan_propose` and `plan_update` move a `pending`, `backlog` or `in_progress` task to it ([plans.md](plans.md)).
- `in_progress`: being worked on. The approval of a plan and the [start of the work](#start-the-work) move the task to it.
- `pr_open`: only the merge of the [pull requests](#pull-requests) of the task is left. Nerve closes the task after it ([moves by rule](#moves-by-rule)). If work is left after the merge, use another status.
- `done`: completed. The file moves to `done/`.
- `deferred`: postponed.

`pending`, `plan_review` and `done` are protected and cannot be deleted. Migration v059 adds `backlog` and `plan_review` to an existing install, before and after `pending`, and v087 adds `pr_open` after `in_progress`; a status that already has one of these names stays as it is.

An install that existed before has the earlier `task-planner` prompt in its `config/cron/system.yaml`, which lists all open tasks. When the scheduler starts, Nerve replaces that prompt with the current one, which lists the `pending` tasks only ([cron.md](cron.md#after-a-nerve-update)). A prompt that was edited stays, and so does a `task-planner` entry in `config/cron/jobs.yaml`: with a prompt that lists all open tasks, the planner can propose a plan for a `backlog` task.

## Start the Work

A client can start the work on a task without a plan: `POST /api/tasks/{id}/start` ([api.md](api.md#post-apitasksidstart)). It makes a new chat with the title of the task, moves the task to `in_progress` and writes a note with a link to the chat. The agent gets the text of the task, a note of the person when there is one, and full tool access. It can propose a plan first, and then waits for the decision ([plans.md](plans.md)).

A task that is `done` is refused, and so is a task with a plan that waits for a decision, or with a chat that works on it now. When Nerve stops before the first turn, the task goes back to its old status with a note, and the chat stays empty.

## Agent Tools

| Tool | Description |
|------|-------------|
| `task_create` | Create task with duplicate detection (writes .md + inserts SQLite row) |
| `task_search` | Full-text search on title + content (FTS5) |
| `task_list` | List tasks with status filter (queries SQLite) |
| `task_update` | Update status/deadline/notes (updates both), correct the [pull requests](#pull-requests) of the task, and set its [parent](#sub-tasks) and [what it waits for](#what-a-task-waits-for) |
| `task_read` | Read full task content |
| `task_done` | Mark complete, move to `done/` |
| `task_comment` | Add a comment to a task, signed as the agent (see [Comments](#comments)) |

### Duplicate Detection

`task_create` checks what a new task would double before it writes anything, and refuses in two cases:

1. **Same `source_url`** — a task already tracks that URL. The URL is the identity of a source-generated item (an issue, a PR, an email), whose title the agent may word differently each time. Pass the most specific URL you have — a comment permalink for a directive, the issue URL for the issue itself — or several deliberate tasks under one issue will each need `confirm_duplicate`.
2. **Nearly the same title** — the title scores ≥ 0.85 against an existing task (done ones included). The score is IDF-weighted token overlap over all task titles: words every title of the install shares weigh nothing, the words that identify the work (a test name, an issue number, a function) weigh the most, and dates, small numbers and time stamps are ignored (a `#41`-style ticket reference is kept at any length). It is 0..1 and does not depend on the size of the corpus or the length of the title, so the threshold holds on a ten-task install and a ten-thousand-task one. Two exceptions never refuse, however alike the words: a match whose title names a *different* ticket, and a match that tracks a different `source_url` — both are reported as related with the reason.

The refusal lists each match with its status, its similarity and the words the titles share. Tasks that merely look alike never block: those scoring ≥ 0.5, and those that share a **rare identifier** with the new title (a test name, an issue number, a symbol — a token with a digit or underscore that appears in at most five titles) whatever their score, are listed as **related** — under the duplicates on a refusal, after the new ID on a success — so the caller can link or merge them. `confirm_duplicate=true` means "create a second task": the new task gets its own ID and file, and never replaces the one it resembles; the look-alikes are still reported with it.

Earlier versions matched the new title against every task's title *and body* with an FTS5 OR query and a fixed BM25 cut-off. BM25 grows with query length and corpus size, so on a large install the cut-off fell below the score of one shared rare word and every create was refused; the title index replaced it.

### Search

`task_search` performs an FTS5 full-text search on task titles and content using AND semantics (all words must match). Supports an optional status filter (`all` to include done tasks, specific status, or empty for open tasks only).

`task_list` and `task_search` take the same status filter: `all` or `any` for every task, `open`, `active` or no status for the tasks that are not done, or one configured status. They refuse another value with the list of the configured statuses, as `task_update` does.

Note: `task_search` (user-facing) uses strict AND matching for precision. Duplicate detection does not use the FTS index at all — it scores titles against titles (see above), so it keeps working when the index is being rebuilt.

### Status Transitions

Setting a task's status to `done` via `task_update` automatically delegates to `task_done`. The tags, title and deadline of the same call are written first, to the open task, so one call can close a task and change its tags; the note goes to the completion line. `task_done`:
- Moves the markdown file from `active/` to `done/`
- Syncs the FTS index
- Appends a completion note
- Settles the plans of the task: one that waits for review is closed with the task, undecided, and one that is being implemented becomes `done` (see [Closing the task](plans.md#closing-the-task))

This prevents orphan tasks (status=done in DB but file still in active/).

Leaving `done` delegates the same way, to the inverse path: `task_update`
routes a task whose stored status is `done` through the reopen handler, which
moves the file back to `active/` and appends a `REOPENED` line. Both
directions check the tracked-config guard *before* the status flip, so a
refused move never leaves a task whose status and file disagree. When a
person reopens the task, on the board or the task page, a plan that was
closed with it is in review again; an agent's reopen leaves the plan closed.

The inverse matters because the disagreement is silent rather than loud.
`reindex()` treats a file under `done/` as terminal by definition, so a row
pointing there with an active status is an orphan it force-resets back to
`done` — a status change that appeared to work would quietly undo itself the
next time anything reindexed. A *missing* file is worse: `reindex()` only
walks files that exist, so it never sees that row to repair it. Hence the
reopen refuses outright when the file is already gone.

### Ordering (`position`)

Board lanes are hand-ordered, so the order is stored rather than derived:
`tasks.position` is a sparse REAL rank, ascending (lower sorts higher in the
lane), added in migration v043 and backfilled per status.

A move sends *intent* — "put this card between A and B" — and the server takes
the midpoint of the two neighbours' ranks. One drag is one UPDATE, with no
renumbering of the lane. If repeated midpoint inserts ever exhaust float
precision between two neighbours, that lane is re-spaced at even intervals and
the move retried.

Two rules keep ranks meaningful:

- **Preserved on omit.** `upsert_task(position=None)` keeps the stored rank.
  Nothing in the markdown file encodes a rank, so callers that rebuild a row
  from disk (`reindex`, `task_write`, the PATCH route) *cannot* supply one —
  under replace semantics, appending a note would silently reset the card's
  place in its lane.
- **Re-ranked across lanes.** A rank only means something relative to its own
  lane, so a status change places the card at the top of its destination
  instead of carrying over a number it was never ordered against.

### Status History

Every status transition is appended to `task_events` (`task_id`,
`from_status`, `to_status`, `actor`, `actor_id`, `caused_by_actor_id`,
`created_at`), added in migration v044 and seeded with one origin row per
existing task. `from_status` is NULL on
the row recording a task's creation, so an aging calculation can tell
"created here" from "moved here".

Recording happens inside the same transaction as the status write, from all
three paths that can change one: `transition_task` (which `update_task_status`
wraps), `move_task`, and the full-row `upsert_task` (which is how
`task_update` flips status when it also
writes a note). A no-op transition records nothing — that single rule is
what keeps `reindex()` from doubling the table on every run, since it
rewrites every row with the status it already had. The one case where
reindex *does* change a status, resetting an orphaned row to match its
directory, is a real correction and gets a row.

`actor` is the origin of the change, not an identity: the session id for
agent-driven changes, `web` for the HTTP API, `rule:<name>` for a
[move by rule](#moves-by-rule), `backfill` on the origin rows
v044 seeded for tasks that predate the table, and `system` otherwise.
`backfill` is load-bearing rather than cosmetic: a real creation also records
a NULL `from_status`, so the actor is the only thing distinguishing a
synthesized origin from one that actually happened.

`actor_id` and `caused_by_actor_id` (migration v053) name who made the change
and on whose behalf, as actor IDs (see
[Attribution](accounts.md#attribution)). A change through the HTTP API records
the person as both. A change by an agent tool call records the system actor
and the cause of its session: the person who started the session, or the
system actor for a cron job. Rows written before v053 have NULL in both
columns. The `GET /api/tasks/{id}/events` rows include both columns, and the
timeline shows "Nerve for <person>" when the agent changed the status in a
session that the person started.

Changes to the set of statuses (create, update, reorder, delete, through the
HTTP API or the `task_status_create` tool) append a row to
`task_status_events` (`change`, `status_name`, `detail`, `actor_id`,
`caused_by_actor_id`, `created_at`), added in migration v053. `status_name` is
NULL for a reorder, and `detail` is a JSON object with the new values.

This powers the aging indicator on board cards and the timeline in the task
detail view. Tasks whose last transition predates v044 report no entry time
rather than a guessed one, so the UI stays silent instead of showing an age
that isn't true.

### Revisions (`revision`)

Every write to a task row advances `tasks.revision` by one, added in
migration v052. The row routes return it, and `task_read` ends with a
`<!-- nerve: revision=N status=S ... -->` line that `task_write` strips again.
`S` is the task's status: the task file does not hold it.

Changes of one task that write its file and its row run one at a time: the
`PATCH` and `move` routes, `task_update`, `task_write`, `task_done` and the
reopen path hold a lock per task from their first read of the row to their
last write (`nerve/tasks/locks.py`). So an edit always lands in the file that
the row names, also when another change moves the file into or out of
`done/` at the same time. Changes of different tasks do not wait for each
other. `GET /api/tasks/{id}` takes the same lock, because some changes write the
row before the file: its `revision` is never newer than its `content`.

Pass the value you read as `expect_revision` to `task_update` or `task_done`
to make the write conditional: if the row has changed since, nothing is
written and the tool reports a conflict, so re-read and retry. Without it,
writes stay last-write-wins, except that a reopen is always conditional on
the task still being done. A `task_update` to `done` that also changes fields
is two writes, the edit and the close, each conditional on the revision that
the step before it left: when the task changes between them, the edit is
kept, the task stays open, and the tool says so. In code, `upsert_task`, `update_task_tags` and
`transition_task` take the same argument and return `False` instead of
writing.

`PATCH /api/tasks/{id}` takes `expect_revision` too, and answers `409` with the
current row when the task changed (see
[the API reference](api.md#patch-apitasksid)). The route compares it under the
lock, before the first write of the request.

The fence protects the row. Two writers that both pass it can still lose one
another's edits to the markdown body, since each builds the new body from its
own read of the file.

### Comments

People and the agent can add comments to a task. A comment is markdown text
of at most 10,000 characters. Comments are rows in `task_comments` (`id`,
`task_id`, `body`, `actor_id`, `caused_by_actor_id`, `created_at`), added in
migration v061. They are not in the task's markdown file: a file cannot hold a
trustworthy author, and an agent that rewrites the file would rewrite the
comments too.

`actor_id` is who wrote the comment and `caused_by_actor_id` on whose behalf
(see [Attribution](accounts.md#attribution)). A comment through the HTTP API
records the caller as both: the person, or the system actor for a system or
MCP token. A `task_comment` tool call records the system
actor and the cause of its session, so the web UI shows "Nerve for <person>"
when the agent wrote it in a session that the person started.

Adding or deleting a comment also updates `tasks.comment_count`,
`updated_at` and `revision` in the same transaction. Thus the count is on
every task row, the `task_updated` broadcast (`event` `commented` or
`comment_deleted`) refreshes open task views, and a writer that read the task
before the comment gets a revision conflict on a guarded write.

`task_read` shows the newest 50 comments between the file content and the
revision line, inside a `<!-- nerve: comments ... -->` block, with the time,
the author and the text of each. `task_write` strips the block, so a
read-edit-write round trip does not copy comments into the file. In the
`task_read` output, a file line that starts with `<!-- nerve:` is indented by
two spaces, so only Nerve's own block and revision line start with a marker:
file content cannot pose as comments, and the strip cannot remove file
content. Such a line stays indented after a `task_write` round trip; markdown
still reads it as an HTML comment.

Only the author of a comment can delete it, through
`DELETE /api/tasks/{id}/comments/{comment_id}`. Accounts have no roles, so
no person can delete the words of another. Comments cannot be edited.

### Pull requests

A task has links to the GitHub pull requests that it is about, and each task
row tells their state. Nerve finds the links itself, so an agent needs no new
habit:

| Where the URL is | `found_by` |
|---|---|
| The `note` of `task_update` or `task_done`, or of `PATCH /api/tasks/{id}` | `note` |
| The text of a task that is created in the status `pr_open` | `note` |
| `source_url` of a new task | `source` |
| The output of a shell command that runs `gh pr create`, also in a sub-agent, when it names one pull request and the chat was started for exactly one open task (a plan, or [Start the Work](#start-the-work)) | `chat` |

A URL in another text of a task, in a comment or in a chat makes no link. Only
`https://github.com/<owner>/<repo>/pull/<number>` counts, with at most 9 digits, and
what follows the number is cut off. A task has at most 50 links. Nerve leaves out what it finds
after that, with a line in the log.

**Role.** `closes`: the task ends with this pull request. `related`: it is only
mentioned. What GitHub says about the pull request decides. It is `closes` when the
GitHub account of Nerve opened it, and it was not merged or closed before the
task was created. Until the first answer the role is not known, and the board
does not show the link. `task_update(pull_requests="+<url>")` sets `closes`, and `-<url>` sets
`related`; Nerve does not change a role that was set in this way. The result
of a tool call names the pull requests that it linked. When the call sets the status
`pr_open`, it also says that Nerve closes the task after the merge.

**State.** Nerve reads the pull requests with `gh api graphql` and the `gh` login
that the PR cards of the chat use, at most 25 in one request. It only reads,
always in the background, so a tool call does not wait for GitHub:

- a new link, at once;
- after each run of the source `github`, `github_repos` or `github_events` by its
  schedule or from the web UI (`nerve sync` in a shell does not count), and once after
  the start when one of them is on: the pull requests of the open tasks that it read
  last more than 14 minutes ago, at most 200. A merged one is not read again;
- `POST /api/tasks/{id}/links/refresh`: the links of one task.

With [hosted GitHub](sources.md#hosted-github-source), a `github_pr_activity` record
gives the state and the review of a pull request as soon as it is in the inbox, also
without `gh`. Without a GitHub source, only a new link and the refresh read. There is
no timer, and an agent whose tasks have no pull request makes no request and runs no
`gh`. When a read fails, the last state stays, with `error` and the time of that
state (`seen_at`):

- `gh_unavailable`: `gh` is not installed, has no login, or got no answer. Nerve tries
  again after a run of a GitHub source, and what it has never read also at the next
  start.
- `no_access`: GitHub says that the pull request does not exist for this login.

A new state sends `task_updated`, and changes neither `updated_at` nor
`revision` of the task. `task_read` shows the links between the file content and
the comments, in a block that `task_write` strips. The title of a pull request
is text of other people. Only the routes that return the detail of a task have
it, and no tool result, file or log.

#### Moves by rule

Two rules move a task when the state of its pull requests makes its status out of
date (`nerve/tasks/moves.py`). Only the pull requests with the role `closes` count.

| Rule | From | To | When |
|---|---|---|---|
| `pull_request_opened` | `in_progress` | `pr_open` | One is open or a draft |
| `pull_requests_merged` | `pr_open` | `done` | All are merged. One that was closed without a merge stops the move until `task_update(pull_requests="-<url>")` makes it `related` |

Nerve looks after each read above. The move to `done` waits while a chat that was
started for the task works, also in the background, or waits for an answer, while a
plan waits for review, while a [sub-task](#sub-tasks) is open, while the task
[waits for something](#what-a-task-waits-for), and while a link has no role yet. A
pull request with `no_access` stops both rules, unless it is merged. A task in another
status never moves.

**An Undo stays.** A rule acts only on news: a pull request that was linked, or
merged after it was linked, after the last change of the status. To put the task
back, set the status it came from, as any change of a status (`PATCH`, or drag the
card). That is a newer change, so the same pull request does not move the task
again, also not after a restart. A new pull request does. The links that the
migration made are no news, only a later merge of them is.

A move is a normal change of the status. Its event in the history has the actor
`rule:pull_request_opened` or `rule:pull_requests_merged`, the `task_updated` event
has the field `move`, and the file gets a `DONE` line with the pull requests. There
is no notification. An install without the status `pr_open` has no moves by rule,
and [`tasks.pull_request_moves: false`](config.md#tasks) switches them off.

Two tables hold this, added in migration v086: `task_links` (`task_id`, `url`,
`role`, `found_by`, `created_at`, `actor_id`, `caused_by_actor_id`) and
`pull_requests`, with one row for each pull request, also when two tasks link to
it. The migration links the pull requests below `## Updates` of the open tasks
(`found_by` is `old`). The first start after it reads them.

### Sub-tasks

A task can be a sub-task of another one. There is one level: a sub-task has no
sub-tasks. `task_create` and `task_update` take `parent`, the ID of a task, and
`""` removes it. So do `POST /api/tasks` and `PATCH /api/tasks/{id}`. A task that
is done gets no new sub-task.

Each row has `parent_id`, `subtasks_done` and `subtasks_total`, and
`GET /api/tasks/{id}` has `parent` and `subtasks` with their titles and statuses.
Each change of a sub-task also sends `task_updated` for its parent. The end of all
sub-tasks does not move the parent, but an open one stops a
[move to `done` by rule](#moves-by-rule).

### What a task waits for

A task can wait for other tasks and for GitHub pull requests, also for those of other
people: `waits_for` of `task_create` and `task_update`, with IDs and URLs, at most 20.
It works like `tags`: `+x` adds, `-x` removes, and `x,y` sets all. In the API it is
the full list. A wait does not stop a person or an agent. `task_list` adds
"(waits for ...)" to the line of the task, so that a planner leaves it alone, and it
stops a [move to `done` by rule](#moves-by-rule).

Nerve refuses a wait that can never end: for the task itself, for a task that already
waits for it, through any number of other tasks, and for its own parent. A task also
waits for its sub-tasks. The check is in the transaction of the write.

**The end.** A wait is over when the task is done or the pull request is merged. Nerve
looks after each task that is done, after each read of the [pull requests](#pull-requests)
(a pull request that an open task waits for is read at the same times as a linked one),
and after the start. Once Nerve has ended a wait, it does not come back when the other task
is opened again. When the task then waits for nothing more:

- The chat that set the wait wakes up one time, with the IDs of what ended. No title is in
  this text. The wakeup goes through `session_wakeups`, so it runs after the turn that the
  chat is in. One chat that waits with several tasks gets one turn for all that end together.
- When no chat can be woken, there is one notification with a link to the task. That is so
  when a person set the wait, when the chat is archived or deleted, when it has a wakeup of
  its own, which stays, and when it is a chat that Nerve does not wake (a workflow run, an
  external client, a session of another session, a retired cron context).

A task that is done itself waits for nothing, and nobody is told, also when a
[rule](#moves-by-rule) closes it at the end of its last wait. To remove a wait also tells
nobody. A wait for a pull request that Nerve cannot read does not end by itself: its `error`
is `no_access`.

`task_read` shows the parent, the sub-tasks and the waits in a block that `task_write`
strips. A change of them through a tool or the API raises `revision`. The end of a wait
does not. `tasks.parent_id` and the table `task_waits` (`task_id`, `on_task_id` or
`on_url`, `session_id`, `created_at`, `over_at`, `actor_id`, `caused_by_actor_id`) came
with migration v088.

### Sessions (`created_session_id`)

`tasks.created_session_id` (migration v066) is the session that created the
task. `task_create` in an agent session sets it. It is NULL for a task created
through the HTTP API or by a reindex, because their actor (`web`, `system`) is
not a session ID. For tasks that existed before v066, the migration copies the
actor of the creation event in `task_events`, but only when a session with that
ID exists.

Task rows from the list, search, board and detail routes, and the
`task_updated` broadcast, have `created_session_title`: the title of that
session, or its ID when it has no title. It is `null` when the session does not
exist, for example after a delete.

A session relates to a task in one of three ways, in this order:

| Relation | Source |
|---|---|
| `created` | `tasks.created_session_id` |
| `implemented` | `plans.impl_session_id` of a plan of the task, or a chat that [started for the task](#start-the-work): `task_id` in `sessions.origin_detail` with the trigger `chat` |
| `updated` | `task_events.actor`: the session changed the status |

A session that relates in more than one way gets the first relation. The task
detail (`GET /api/tasks/{id}`) lists the sessions of the task in `sessions`,
and `GET /api/sessions/{id}/tasks` lists the tasks of a session. Both include
only sessions that exist. A change that keeps the status (a note, a content
edit) records no event, so it does not make a session `updated`.

### Live Updates

Every task mutation broadcasts a `task_updated` WebSocket event on the
`__global__` channel carrying the whole row (`event` is one of `created`,
`updated`, `moved`, `done`, `commented`, `comment_deleted`). It fires from both the HTTP routes and the tool
handlers, so a card moves on any open board whether the change came from the
web UI, another tab, or the agent working in an unrelated session. Broadcast
failures are logged and swallowed — a stale card is never worth failing a
write over.

### FTS Index

Tasks are indexed in an FTS5 virtual table (`tasks_fts`) for fast full-text search. The index is synced on every `upsert_task()` call. On startup, an integrity check compares task count vs FTS count — if they diverge, the index is automatically reseeded from the database.

## Escalation

When a task has a deadline, reminders escalate:

| Level | Trigger | Label |
|-------|---------|-------|
| 1 | At deadline | Reminder |
| 2 | +30 minutes | Follow-up |
| 3 | +2 hours | URGENT |

The escalation check pauses during quiet hours when they are set (`quiet_start`/`quiet_end`, see [config.md](config.md#quiet-hours)); with none set, a worker's default, it never pauses.

## Web UI

### Task List (`/tasks`)

Tasks are listed with status filter buttons and a search input (250ms debounce). Status can be changed via dropdown on each card. Clicking a task card navigates to the detail page.

The New Task dialog has a status picker with the configured statuses. It starts on `backlog`, or on the status of the board column whose add button opened it, and falls back to `pending` when `backlog` does not exist. A hint under the picker says that the agent may pick up a `pending` task.

Task notes that the plan tools write link to the plan (`/plans/<id>`) and to the implementation session (`/chat/<id>`). The markdown preview opens these links in the app.

### Task Detail (`/tasks/:taskId`)

Full-page markdown editor for task content:

- **Edit / Preview toggle** — raw markdown editing or rendered preview
- **Ctrl+S / Cmd+S** to save; Save button appears when content is modified
- **No lost changes**: when an agent or another person changed the text after you opened it, a save writes nothing. A row says that the task changed. **Load the new text** drops your text, and **Save over it** replaces the new one. Until you choose, the editor keeps your text. A comment, or a status change that does not write in the text, does not stop a save; a close and a reopen write a line, so they do
- **Status dropdown** — change status inline in the header. It is the only display of the status, with the status colour on its background and border
- **Metadata** — deadline, source, external link displayed in header. On a phone, they go in a second row under the status and the buttons
- **Created in**: when the session that created the task exists, "from <session title>" links to its chat in place of the source. Task cards on the board and in the list show the same link
- **Sessions**: below the content in preview mode, the sessions that created, implemented or updated the task, each with a link to its chat
- **Plan**: the latest plan of the task (`GET /api/tasks/{id}/plans`), with its version, its status and **Open plan**. A pending plan with no revision request shows one row, "Plan vN waits for your review", with **Review**; the full row opens the plan. The section reads the plans again when the task changes, for example when `plan_propose` writes its note
- **Comments**: below the content in preview mode. Each comment shows its author ("Nerve for <person>" for an agent comment), its age and its markdown text. **Comment** (or Ctrl+Enter / Cmd+Enter) adds one; the delete button shows on your own comments only. The list reads the comments again when the task changes, so a comment by another person or by the agent shows without a reload. Board cards show the comment count
- **Pull requests**: a card shows one short text for the [pull requests](#pull-requests) that the task ends with, for example "#12 in review", "#12, 2 checks failed" or "3 PRs, 1 merged"
- **Back button** — returns to the task list

Saving writes the full markdown file to disk and re-syncs the title and deadline to SQLite.

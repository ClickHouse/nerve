# Agent Sessions

An agent session can start other sessions of the same agent, on any backend
and model, and drive them: send each one more messages in the same
conversation, wait for the answer of each turn, stop a turn, and find its
sessions again. Five tools in the agent's own tool set do this, on all three
backends (Claude, Codex, Antigravity), as caller and as target:

| Tool | Main arguments | Result |
|---|---|---|
| `session_create` | `prompt` (required), `backend`, `model`, `effort`, `cwd`, `title`, `parent_session_id`, `sandbox`, `budget_usd`, `turn_timeout_seconds`, `idempotency_key`, `wake_on_done` | At once: `session_id`, `send_id`, `status: "running"`, `backend`, `model`, `cwd`, `parent_session_id`, `budget_usd` |
| `session_send` | `session_id`, `message` (both required), `idempotency_key`, `budget_usd`, `wake_on_done` | At once: `session_id`, `send_id`, `status: "running"` |
| `session_wait` | `session_ids` (1 to 8) and `wait_seconds` (both required), `until` (`all` or `any`), `send_id` and `answer_offset` (one session only), `max_answer_chars`, `answer` (`final` or `full`) | `sessions` (one state each), `timed_out`, `waited_seconds`, and `wait_clamped` or `wait_skipped` when they apply |
| `session_stop` | `session_id` (required), `send_id`, `reason` | The state, and `stopped` |
| `session_list` | `status`, `limit` | The caller's sessions, newest first, and what they spent together |

Results are JSON text (and the same object as `structured`). A refusal is an
error result with `error_code` and `error`.

Use them when a task needs several models, or one model in several fresh
contexts, and the caller reads each answer: for example a planning skill that
asks three models for a plan, then sends each one the others' plans for a
second round. For one budgeted job that orchestrates its own sub-agents, use
a [workflow run](workflow-runs.md).

## A spawned session

`session_create` makes an ordinary session row:

- `source` is `agent`. The session is in the session list and in the
  conversation feed, nested under its parent. A person can open it, read it and
  write in it.
- The prompt is its first message, as it is: Nerve adds no wrapper.
- Defaults: `backend` is `agent.backend`, `model` is the backend's default,
  `effort` is the default, and `cwd` is the caller's working folder, else the
  workspace. The folder must exist. Nerve checks the backend, model, effort,
  folder and sandbox before the row exists, as `POST /api/sessions` does.
- `sandbox` is for a Codex session only, and must be equal to or stricter than
  `codex.sandbox`.
- The system actor creates the session, for the caller's cause: spend meters
  to the person behind the caller.
- Its `trigger` and the detail of its origin tag are the caller's (for
  example `cron` and the cron job), so its model requests name the event that
  started the work. Its `origin_detail` also has `tool: "session_create"`,
  `spawned_by` (the caller) and the `idempotency_key`. Nerve writes them once.
  `spawned_by` is the record of the owner.
- `parent_session_id` is the caller by default. `"none"` makes a top-level
  session; the caller's own parent and a session that the caller started are
  also accepted. The parent only places the session in the list (and an
  archive of the parent archives it too). It gives no access, and the new
  session does not see the parent's conversation.

The turns of a spawned session run without a person:

- Interactive questions (`AskUserQuestion`, `ExitPlanMode`, forms) are denied
  at once, and the system prompt has no "Offer to automate" section.
- Its system prompt has a section with the time limit of a turn, and says that
  the session has a budget. It asks the model to work fast and to end each turn
  with the complete answer after the last tool call. Each turn's input has a
  note with the session's budget, the caller's total, and what each has spent
  so far (not stored, as the time note is). The amounts are in the note, not in
  the prompt, because they change: so the prompt stays the same.
- It cannot start sessions (`sessions.spawn.max_depth`), schedule wakeups
  (`schedule_wakeup` and Claude's `ScheduleWakeup`), start workflow runs or
  review loops, approve or revise plans, or write through `nerve_api` (it can
  read with `GET`). Each of these starts work that runs after the caller stops
  waiting, or outside the caller's limits. It cannot ask a person with
  `ask_user` either: the caller reads its answers and cannot answer. On Claude
  the tools are not offered; on Codex and Antigravity the tool list comes from
  the MCP endpoint, which is the same for all sessions, and the tools refuse.
- A person who writes in it does not make its turns interactive. A fork of it
  is a person's chat (source `web`) without these limits.

## Who may call, and on what

Callers are the agent's own sessions on any backend: a Claude session in
process, a Codex or Antigravity session through the MCP endpoint with its
session-bound token. Refused (`not_allowed`): a person's MCP client, an MCP
satellite, a workflow-run leg, an Ultracode worker, and a spawned session at
`max_depth`.

`session_send`, `session_wait`, `session_stop` and `session_list` act only on
the sessions whose `spawned_by` is the caller. Any other ID, also one that does
not exist, gives `not_found`. The agent cannot write into a person's chat, a
channel thread or a cron session with these tools.

## Turns and answers

Each message (the prompt of `session_create` and each `session_send`) writes a
delivery event to the session first. Its event ID is the message's `send_id`,
and the records of the message's turn name it, so a person's message in the
session, or a message whose turn never started, never takes another
message's turn.

- **One turn at a time.** `session_send` is refused (`busy`) while the session
  has a turn that runs or waits, also while its background work still runs. It
  is also refused for an archived session (`closed`).
- **The same conversation.** A follow-up must resume the session's native
  conversation. When none is left (no live runtime, and no stored conversation
  that the backend still has), `session_send` is refused with `context_lost`
  and nothing runs. When the runtime drops the conversation while it resumes
  it, the turn fails with `context_lost` before anything is sent. A new
  conversation never starts in its place.
- **The answer of a turn** is in the assistant messages after the turn's user
  message and before the next user message, so the answer of turn 1 stays
  readable after turn 2, and a failed turn 2 never returns turn 1's answer. By
  default (`answer: "final"`) it is the text after the turn's last tool call:
  the progress notes of the turn are left out. `answer: "full"` gives all the
  text. `max_answer_chars` (default 12000, at most 50000) cuts it;
  `answer_chars` is the whole length and `next_answer_offset` the start of the
  next page.
- A person who writes in the session meanwhile is counted in
  `intervening_messages` (their messages after this turn's message and before
  the caller's next one). It is not prevented, and it shares the conversation:
  a turn's answer ends at the next user message, so text that the runtime
  adds after a person's message (a turn that it starts by itself after
  background work) is not in the answer.

A state has `session_id`, `send_id`, `title`, `status` (`running`,
`waiting_for_answer`, `done` or `failed`), `turns`, `spent_usd`, `budget_usd`,
and when they apply `answer`, `answer_chars`, `answer_offset`,
`next_answer_offset`, `error`, `error_code`, `question` and
`intervening_messages`. A turn counts as `running` while the session's
background work still runs: a later turn of the runtime can still add to the
answer. `error_code` of a failed turn is `turn_failed`, `interrupted`,
`stopped`, `timed_out`, `queue_timed_out`, `context_lost` or `not_started`.

## Waking the caller

With `wake_on_done: true` on `session_create` or `session_send`, the caller
does not have to wait. When the turn of that message ends, with the background
work that it started, Nerve starts a turn in the caller (source `wakeup`) with
a short message from Nerve. The message names each session whose turn ended,
with its status, `error_code` and `send_id`, and says how to read the answers:
`session_wait(session_ids=[...], wait_seconds=0)`. The message is stored in
the caller's chat, so a person sees why the agent went on.

- The wake-up comes after the caller's own turn: while the caller has a turn
  that runs or waits, it waits.
- Turns that end close together, or while the caller is busy, go in one
  wake-up.
- A turn whose end the caller read already with `session_wait` wakes nothing.
- A failed turn wakes the caller too.
- After a restart, no wake-up comes for the turns of the earlier process:
  `session_list` shows their state.
- A spawned session cannot ask for wake-ups: it cannot start sessions.

Use it for work that takes longer than some minutes: the caller ends its turn
and holds no engine slot meanwhile. Use `session_wait` with a wait for short
turns, and for a caller whose reply must be in the same turn (a cron run, a
Slack reply, `/api/chat`): the reply of a wake-up turn stays in the session.

## Waiting

`session_wait` waits at most `wait_seconds` for all (`until: "all"`) or any of
the sessions to stop running, then returns their states. `wait_seconds: 0`
reads them at once. The caller gives the wait; Nerve cuts it to
`sessions.spawn.max_wait_seconds` (3600 by default), and keeps it 60 s below
the limit of the caller's runtime for one Nerve tool call: about an hour on
Claude, `codex.tool_timeout_sec` and `antigravity.tool_timeout_sec` (3600 by
default) on the others. `wait_clamped` says when it cut the wait. To wait for
hours, the caller calls it again while a status is `running`: one tool call
an hour. While the call waits, the runtime's idle timeout
(`agent.cli_idle_timeout_seconds`) does not read the silent runtime as hung.

A waiting turn holds one of the engine's `agent.max_concurrent` slots for its
whole wait. When no slot is free and a turn that the call waits for has not
started, the wait returns at once with `wait_skipped`: the turn cannot start
while the caller holds the slot. Then end the turn, with `wake_on_done` on
the message (see [Waking the caller](#waking-the-caller)). A wait longer than the
caller's prompt-cache time (5 minutes or an hour) makes the caller's next
model call read its conversation again at full price.

## Limits

The limits are in [`sessions.spawn`](config.md#sessions), read at each call.
Admission (the checks and the new row) runs under one lock, so parallel calls
cannot pass a limit together.

- Running turns: per caller (`max_running_per_caller`) and per agent
  (`max_running`).
- Sessions per caller in 24 hours (`max_created_per_caller_per_day`) and turns
  per session (`max_turns_per_session`).
- Time: each turn runs at most `turn_timeout_seconds` (default
  `default_turn_timeout_seconds`, at most `max_turn_timeout_seconds`), counted
  from its start. The limit also covers the background work that the turn
  started and that runs after the turn ends: at the limit Nerve stops the turn
  and its background work. A turn that has not started `max_queue_seconds`
  after its message is cancelled.
- Budgets: each session has `budget_usd` (default `default_budget_usd`, $10, at
  most `max_budget_usd`, $500). Size it to the task. When a session has spent
  its budget, `session_send` refuses with `budget_exhausted`; the same message
  with a larger `budget_usd` (the whole new budget) goes on in the same
  conversation. All sessions of one caller share `max_caller_budget_usd`
  ($500): what they spent, plus the rest of the budget of each running turn,
  must stay at or below it. All spawned sessions of the agent share
  `max_daily_budget_usd` ($1000) the same way: what they spent in the last 24
  hours, plus the rest of the budget of each running turn. A Codex or
  Antigravity model without a price entry is refused, because its spend would
  read as $0.
- The session cap: spawned sessions are a group of their own for
  `sessions.max_sessions`, as the system sessions are, so sessions that the
  agent starts never push a person's conversation into Archived.

Nerve records the cost of a turn when the turn ends, so the budgets are checked
when a turn is admitted (`session_create`, `session_send`), and one turn can
spend past its budget. Only the Codex backend reports usage during a turn, and
no backend reports cost, so there is no stop in the middle of a turn at the
budget. The time limit bounds one turn.

## Restart and failure

- Nothing runs again by itself after a restart: paid work is not replayed.
- A turn that the restart cut ends as `interrupted`; a message whose turn did
  not start reads as `failed` with `not_started`.
- The session and its native conversation stay. A later `session_send`
  continues the conversation, or fails with `context_lost`. `session_list`
  finds the sessions again, for example after the caller's context was
  compacted.
- While Nerve drains, `session_create` and `session_send` refuse (`draining`).
- When the caller is stopped, its sessions go on: they show as running in the
  session list, and the time limit bounds them. Stop one with `session_stop`
  or in the web UI.

## Example: two rounds with three models

```text
session_create(prompt="<brief>", backend="claude", model="<model A>", title="Plan A", idempotency_key="plan-a", wake_on_done=true)
session_create(prompt="<brief>", backend="codex", model="<model B>", title="Plan B", idempotency_key="plan-b", wake_on_done=true)
session_create(prompt="<brief>", backend="antigravity", model="<model C>", title="Plan C", idempotency_key="plan-c", wake_on_done=true)
# end the turn; each wake-up names the sessions that ended
session_wait(session_ids=[A, B, C], wait_seconds=0)      # in a wake-up turn: read what ended
# when all three ended:
session_send(session_id=A, message="<round 2: plans B and C>", idempotency_key="plan-a-2", wake_on_done=true)
...
```

Give each session a budget for its task when the default of $10 does not fit,
for example `budget_usd=40` for a planner on a large model that reads a whole
repository.

## In the web UI

A spawned session shows its own icon in the session list and "From another
session" above its first message, with a link to the session that started it.
The list reads itself again on the `session_created` WebSocket event. A parent
whose nested session runs stays in the Running group. See [web-ui.md](web-ui.md).

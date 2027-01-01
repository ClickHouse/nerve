# Sub-agents and background tasks

A session's orchestrator (the main agent) can start work that keeps running
on its own: sub-agents (`Agent`/`Task`), workflows (`Workflow`), background
shells (`Bash` with `run_in_background`), monitors (`Monitor`), teammates
and remote agents. Nerve keeps a durable **roster** of that work per session:
one record per agent, with an accurate status, its brief, live progress, a
transcript, tokens and an estimated cost.

Two facts are kept apart and never derived from each other:

| Fact | Meaning | Drives |
|---|---|---|
| **The turn is running** | The orchestrator is producing a turn: a message you sent, or an autonomous turn the runtime started after background work settled | `is_running`, the Stop button, Esc, `session_running` |
| **Agents are live** | At least one agent is `starting`, `running` or `stopping` | `has_background_tasks`, `background_count`, the agent dock, keeping the runtime alive between turns |

Background agents alone never make a session look "running": the composer
stays usable while they work, and messages you send while a turn streams
wait in a visible queue.

Sub-agent traffic never enters the orchestrator's turn. Everything a
sub-agent produces (text, thinking, tool calls and results, model usage)
goes to its own record and transcript; the orchestrator's messages contain
only its own work. The spawning `tool_call` block in the orchestrator's
message carries the record's `agent_id`.

## Records

Every record has a public id (`ag_` + 12 hex, for example
`ag_3f9a1c2b7d4e`) from the moment its spawning tool call appears; the
runtime's task id binds later. The runtime reports a background task before
the spawning call's result, often without the call's id; that result names
the task, so every frame of the task lands on the one record the call
created (a task no call claims within 10 seconds gets a record of its own).

A foreground `Bash` call is part of the orchestrator's (or an agent's) turn,
not background work: it gets no record, unless it runs past its timeout and
the runtime moves it to the background.

**Kinds:** `agent`, `workflow`, `shell`, `monitor`, `teammate`,
`remote_agent`, `mcp_task`, `other`. Housekeeping tasks of the CLI
(`dream`, `auto_mode_scan`) are *ambient*: kept out of every list and count.

**Statuses:**

| Status | Meaning |
|---|---|
| `starting` | The spawning call ran; the runtime has not reported the task yet |
| `running` | Working |
| `stopping` | Nerve asked the runtime to stop it; waiting for the runtime to confirm |
| `completed` | Finished its work |
| `failed` | Ended with an error (or its spawn failed) |
| `stopped` | Stopped: by you (`user`), by Stop all (`stop_all`), with the turn (`turn_stop`), by the orchestrator's own `TaskStop` (`orchestrator`), or by something unknown (`unknown_stop`). Stopped is never shown as done |
| `interrupted` | Its runtime went away: `gateway_restart`, `process_ended`, `force_stop`, `model_switch`, `archived` |
| `lost` | It left the runtime's live set and no final status ever came (`vanished`), or it never started within 5 minutes |

The first final status wins; only a `SendMessage` resume of the same task
makes a finished agent `running` again (`runs` counts the runs).

**Attention** (server side): `needs_input` (a foreground agent asked a
question), `failed`, `interrupted`, `lost`, `stop_unconfirmed` (a stop with
no confirmation after `stop_confirm_seconds`). The web UI adds `quiet` for a
running agent with no activity for `quiet_after_minutes`.

**Tokens and cost.** Tokens come from the runtime's own meter when it
reports one, otherwise from the agent's model calls (each call counted once,
by its last frame). Cost is a live estimate from those calls, shown as `~$`;
session totals still come from the runtime and are not changed by it.

## In the web UI

- **Inline lines.** Each `Agent` call in the chat renders as one line at its
  spawn point: status, name, activity, elapsed time, tokens, `[Open]` and a
  two-step `[■]` stop. Old history without a record keeps the old card.
- **Agent dock.** One line above the composer while the session has agents:
  counts (running, needing attention, done) and the latest activity. Click it
  to open the Agents panel.
- **Agents panel.** A tab in the side panel, grouped Needs attention →
  Running (nested children under their parent) → Done → Ended, with
  `[Stop all…]` in the header.
- **Agent tabs.** One per opened agent: the live transcript, or a shell's
  output, or a workflow's tree. They never close on their own.
- **Split Stop.** The red button stops the turn. Its caret offers "Stop turn
  and send" and "Stop all agents…".
- **Queued messages.** While a turn streams, Enter queues the message: it is
  shown above the composer until it runs, in run order (the top one runs
  next). Any queued message can move up or down. You can edit or cancel your
  own (either way its text comes back into the composer).

## Stopping

| Action | What ends | Where |
|---|---|---|
| **Stop** (red button, Esc, WebSocket `stop`, channel `/stop`) | The orchestrator's current turn only. Background agents, workflows, shells and monitors keep running. With no turn running, nothing is sent | `POST /api/sessions/{id}/stop` `{"scope": "turn"}` |
| **Stop one agent** | That agent, and the agents it started (deepest first). The turn and every other agent keep going | `POST /api/sessions/{id}/agents/{agent_id}/stop` |
| **Stop all agents…** | Every live agent (shells and monitors optionally), then the turn. Task notifications the runtime already queued are dropped, so they cannot wake the orchestrator into relaunching | `{"scope": "all"}` |
| **Force stop…** | Everything: the session's runtime is shut down (the next message starts a new one); every live agent ends as `interrupted` (`force_stop`) | `{"scope": "force"}` |

Messages queued in Nerve are never touched by a stop: a queued message runs
after the stopped turn. Cancel it from its own chip (only its sender can).

**When the turn does not stop.** If the turn has not ended 5 s after the
interrupt and agents are live, the turn is *not* cancelled (a cancel shuts down
the runtime and would end them): the stop answers `not_stopped` with the
agents that would end, and the UI offers Force stop. With no live agents the
turn is cancelled as before.

**When the runtime cannot spare agents.** Nerve tells the Claude CLI at its
first `initialize` that an interrupt must end only the turn (the CLI's
`perTaskStopAffordance` flag, which the Python SDK cannot send; Nerve adds it
to that one frame). If that flag could not be sent (it is turned off, or an
SDK upgrade moved the code it relies on), an interrupt would end every
background agent and workflow. Stop then answers `needs_confirmation` with
the agents it would end and sends nothing; the UI asks first. Channel
`/stop` (Telegram, Slack) never confirms: on such a runtime it ends nothing
and replies that it couldn't stop the session without stopping its
background agents (stop them from the web UI). A turn that did not end
within 5 s while agents run is left running too, and `/stop` says so.

A stopped agent cannot be resumed with `SendMessage` (the CLI refuses);
relaunch it instead. Stops are recorded as session events with who asked:
`stop_requested` (details `scope`, `outcome`, `live_agents`),
`agent_stop_requested`, `agents_stop_all_requested`, `force_stop_requested`.

## Moving a call to the background

In a Claude session, a Bash call or a sub-agent that the turn waits for can
be moved to the background, as Ctrl+B does in Claude Code. A faint line
`(ctrl+b to run in background)` shows under the call when the CLI reports it
as a task: about 3 s after a Bash call starts, at once for a sub-agent. A
call that ends sooner never shows the line.

- Click the words to move that call. Press Ctrl+B in the session to move
  every call that shows the line.
- The call returns at once, and the turn goes on. The work keeps running: a
  Bash call becomes a shell record, and its card shows "In background", then
  "Background · exit N" when it ends. When it ends, the CLI wakes the
  orchestrator as for any background task.
- The request is `POST /api/sessions/{id}/background`, recorded as the
  session event `task_background_requested` with who asked.

Codex and Antigravity have no such request: both move a long command to the
background on their own after 10 to 30 s.

## The turn queue

A message that arrives while the session's turn runs waits for it. While it
waits it is listed (`GET /api/sessions/{id}/queue`, the `queue_update`
WebSocket event, the agent snapshot) with a preview, where it came from
(`web`, `api`, a channel name) and who sent it. Internal triggers (scheduled
wakeups and runs) are listed with a fixed label, never their prompt.

Its sender can cancel it (`DELETE /api/sessions/{id}/queue/{queue_id}`): it
then runs nothing and stores nothing, and its text comes back. A message
sent with a `client_msg_id` that the session already saw in the last 10
minutes (a retry after a dropped connection) runs once.

The queue runs in its listed order: when a turn ends, the session's run lock
goes directly to the first queued message, and new messages go to the end.
The order can change (`PUT /api/sessions/{id}/queue/order`) for any queued
message, whoever sent it: also messages of other people, channel relays and
internal triggers. A queued message stays in Nerve until its turn starts:
the model never sees it during an earlier turn.

## Restarts, reloads and teardown

- Records and transcripts are stored (`session_agents`,
  `session_agent_events`), written behind in batches about once a second per
  session; status changes are written at once. The roster survives a reload,
  a second tab and a gateway restart.
- Every way a session's runtime goes away (a crash, a model switch, a force
  stop, an idle reap, archive, delete, a gateway shutdown) marks its live
  agents `interrupted` with the reason. A gateway that crashed without a
  shutdown settles leftover live records as `interrupted (gateway_restart)`
  when it starts.
- The next turn after such an ending carries one reminder for the
  orchestrator listing the agents that ended outside its control; it is not
  stored in the history.
- A runtime with live agents is never reaped for idleness, and a model or
  effort switch waits until they finish (`PATCH /api/sessions/{id}` answers
  `409 live_background_agents`).
- Archiving a session with live agents is refused (`skipped` with the reason
  `background agents running`) unless forced (`?force=true`); the web UI asks
  first. Automatic cleanup skips such sessions. Deleting a session deletes its
  records.

## Keyboard

| Keys | Action |
|---|---|
| `⌘/Ctrl ⇧ E` | Toggle the Agents panel |
| `↓` in an empty message box | Open the Agents panel |
| `↑` `↓` `Home` `End` (in the panel) | Move between agents |
| `Enter` | Open the agent's tab |
| `x` `x` | Stop the focused agent (press twice) |
| `Esc` (in the panel) | Back to the message box (never stops the turn) |
| `Ctrl B` (while a call shows "ctrl+b to run in background") | Move every such call to the background |

## GitHub writes

With `agent.github_write_gate: true` (off by default), a shell command that
pushes, posts or changes something on GitHub waits for the person
(`nerve/agent/github_gate.py`, Claude sessions). The web UI shows
an "Agent wants to write to GitHub" card with the command. The same request
goes out as an approval notification with Approve / Decline buttons, to every
channel in `notifications.channels` (Telegram, Slack, hosted channels, web
push), and the first answer anywhere settles it (target kind
`github-write`). The notification is skipped while a web client watches the
session and the turn came from the web UI. When the write is settled another
way (the web card, a stop), its cards close and say how it was settled. A session that only a channel
can reach (Slack, Telegram) and whose notification reached no channel is
declined at once. No answer within an hour declines it.

It runs without a card when:

- the person's message that started the turn starts with "push" or "post"
  (after an optional "yes", "ok", "go"), is at most 80 characters, asks no
  question and has no "don't", "not", "never", "no" or "without". "push"
  covers pushes, "post" covers new issues and PRs, comments, reviews and
  reactions (an API write to any other endpoint always asks). A Telegram reply counts only the person's own text;
- it is a CI rerun (`gh run rerun`, `POST …/actions/runs/{id}/rerun`,
  `…/rerun-failed-jobs`, `…/actions/jobs/{id}/rerun`), as a cron job that
  reruns failed CI does.

Force pushes, branch and ref deletions, merges, closes, repository and
settings changes always ask. So does a push with git config set for it
(`-c`, `--config-env`, or `GIT_CONFIG` anywhere in the command, an export
included), since config can make it a forced one, and an API ref update
whose body or `force` value comes from a file or stdin. The gate reads `gh api`
options the way gh does (`-F k=v`, `-Fk=v`, `-F=k=v`, `-iXPOST`), and a call
with an option it doesn't know asks. Sessions without a person (cron, hooks,
workflow runs) are refused; background sub-agents too, since the CLI never
asks for them.

GraphQL (`gh api graphql`) writes only through a `mutation`. An inline query asks only when it holds one (comments and strings don't count). As for REST, only the comment, review, reaction and create mutations (`addComment`, `addPullRequestReview`, `submitPullRequestReview`, `addReaction`, `createIssue`, `createPullRequest` and their kin) count as a post; any other mutation (`mergePullRequest`, `closeIssue`, `deleteRef`, `updateRepository`, `createCommitOnBranch`…), a fragment spread, or a document the gate can't read always asks. A query in a file (`-F query=@file`, `--input file`, or `-` for stdin) passes the command check, and the `gh` wrapper reads it where the command runs: a mutation there, or a file it can't read, is refused unless approved.

Writes inside a script are caught by `git` and `gh` wrappers that come first
on the runtime's PATH (`~/.nerve/github-gate/bin`). They let a write through
only when the command that ran them was approved: the gate exports
`NERVE_GITHUB_APPROVAL` into it. A script that writes starts with
`NERVE_GITHUB_WRITE=1` so the gate asks before it runs. The gate is a guard
against mistakes; the agent runs as the same user as the wrappers.

The gate is off by default: `agent.github_write_gate: true` turns it on.

## Effort

A session can run at its own reasoning effort, picked in the composer next
to the model (or `effort` on `POST`/`PATCH /api/sessions/{id}`); Default is
`agent.effort`. Nerve passes it to the session's runtime when the runtime
starts (Claude: `--effort`), and changing it restarts the runtime on the next
turn. The agents the runtime starts take their effort from the CLI, in this
order:

1. `CLAUDE_CODE_EFFORT_LEVEL` in the runtime's environment (Nerve sets none);
2. the `effort` the call asks for (`Agent`'s `effort`, a workflow
   `agent({effort})`), or the agent definition's;
3. the effort of the agent that started it (nested agents);
4. **the session's effort**;
5. the model's default.

The CLI then caps the level to what the agent's model supports. So a skill
that asks for a lower effort for one agent gets it, and everything else runs
at the session's effort. Anthropic can also lower an inherited level for
`Agent` sub-agents from their side; to see what actually happened, the
session's events record the effort the runtime reports, once per agent and
once for the main loop per runtime: `effort_observed` with `agent_id`
(`null` for the main loop), `agent_type` and `effort`
(`GET /api/sessions/{id}/events`).

## Configuration

`agent.subagents` in `config.yaml` (see [config.md](config.md#agent)):

| Key | Default | Meaning |
|---|---|---|
| `per_task_stop_affordance` | `true` | Stop spares background agents (the CLI `initialize` flag). Off: Stop asks before it would end them |
| `progress_summaries` | `true` | A one-line, model-written status per running agent (`agentProgressSummaries`; a few small-model calls per agent) |
| `forward_subagent_text` | `true` | Stream foreground and nested agents' text and thinking too (background agents always stream everything) |
| `quiet_after_minutes` | `10` | The UI flags a running agent with no activity for this long |
| `lost_grace_seconds` | `30` | A member of the runtime's live background set that disappears with no final status becomes `lost` after this long |
| `stop_confirm_seconds` | `10` | A stop with no confirmation after this long is flagged `stop_unconfirmed` |
| `transcript_item_max_bytes` | `16384` | Cap on each stored or streamed tool input or result in a transcript |

Every key takes effect without a restart. The first three are read when a
session's runtime starts, so they apply to runtimes started after the change.

## Limits

- **Codex sessions.** A sub-agent (multi-agent v2) is a background agent:
  its own thread on the app-server is its task. Its transcript streams, it
  can be stopped on its own (Stop interrupts its thread's turn), and it can
  run on after the turn that spawned it. Its tokens are priced at its own
  model and counted in the session cost with the next turn that ends, as a
  Claude background agent's spend is. Spend that no turn counted yet is
  kept by the runtime: when the runtime stops first (the idle stop after
  `sessions.client_idle_timeout_minutes`, or a restart), it is not counted. A message from the orchestrator to an
  agent that ended starts a new run of the same record. Its brief is its
  name: the app-server does not report the spawn's message. Collab agents
  of an older Codex CLI stay read-only records (no per-agent stop, no
  transcript); their result settles them, and one the turn ended without a
  result becomes `lost`.
- **Workflows** are one record each; the agents inside a workflow stay in its
  tree and cannot be stopped one by one (stop the workflow).
- Transcripts follow telemetry retention when it is enabled
  (`retention.*`, pruned after `retention_days`, starred sessions included);
  they are not part of the message compaction after `retention_full_days`.
  Records (with their prompt and final report) live as long as the session.
- Messaging an agent directly is not possible from the host: "Follow up…"
  asks the orchestrator to use `SendMessage`.
- A tab subscribes to at most 8 agent transcripts at once.

## For operators

- The `perTaskStopAffordance` patch relies on private SDK code
  (`SubprocessCLITransport`, `configure_can_use_tool`, the shape of the
  `initialize` frame), pinned by `tests/test_claude_transport.py`. After an
  SDK upgrade, check that a background agent survives Stop. When the patch
  does not apply, Nerve logs `claude transport seam unavailable` or never
  logs `claude transport: initialize patched`, and Stop asks before ending
  agents.
- `nerve -v` logs one line per runtime task frame:
  `agents[<session>] task_started task=<id> tool_use=<call id> type=<task_type> bg=… status=… depth=…`.
- The tables are `session_agents` (one row per record) and
  `session_agent_events` (`agent_id`, `seq`, `kind`, `payload`). See
  [api.md](api.md#agents) for the routes and events.

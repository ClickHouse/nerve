# Accounts and actor identity

Nerve uses local accounts for login and stable actor IDs for attribution. In
[external mode](#external-mode), a gateway names the person behind each request
and Nerve does not use local accounts.

| Table | Purpose |
|---|---|
| `accounts` | Usernames, passwords, and account status |
| `actor_refs` | Stable IDs and display names for people and the system |
| `instance_secrets` | Machine-local secrets, including a generated session-signing key |

Each human account has one actor. The account ID identifies the login record;
the actor ID identifies the person and remains stable when the account is
renamed. One Nerve database belongs to one agent installation. Tenant and
membership management belong outside Nerve.

## Account management

Every account has the same permissions. Any signed-in account can list, create,
rename, disable, and re-enable accounts. Adding someone therefore allows them to
disable your account. The system principal cannot manage accounts.

Account management follows these rules:

- Accounts are disabled, not deleted. Disabled rows remain for attribution and
  to prevent an installation from returning to single-account login rules.
- The last enabled account cannot be disabled.
- You can change only your own password. If the account already has a password,
  you must provide it.
- Before adding a second account, the existing account must have a username and
  the installation must have a password.

### Usernames

Usernames are trimmed, converted to lowercase, and compared case-insensitively.

| Rule | Value |
|---|---|
| Length | 2–32 characters |
| Format | `^[a-z0-9][a-z0-9._-]{1,31}$` |
| Reserved | `user`, `admin`, `system`, `nerve`, `agent-system`, `backend-agent`, `external-agent-mcp`, `root`, `me` |

A username is a login name, not an identity. Renaming it does not change the
actor ID or existing attribution. The display name is separate and may be
empty.

## Login

`GET /api/auth/status` tells clients which fields to request:

| `login` value | State | Required fields |
|---|---|---|
| `setup` | Setup is not complete | None; login is refused, only the setup claim is permitted |
| `none` | One account with no password, chosen at setup | None; any password is accepted |
| `password` | One account with a password | Password |
| `username_password` | Two or more accounts | Username and password |

Setup state belongs to the installation. Passwords belong to accounts. The two
are independent:

| Setup complete | Password | State |
|---|---|---|
| No | No | Only the setup claim is permitted |
| Yes | No | Passwordless by choice, one account |
| Yes | Yes | Password-protected |

A password always completes setup. Nerve records completion in the
`instance_setup` table of `nerve.db`.

A passwordless installation is safe only when access to the gateway is already
restricted. Anyone who can reach it is the owner and can set the first password.
A password cannot be removed.

### Choosing passwordless

An installation becomes passwordless only by an explicit choice:

- The default `nerve init` asks nothing about accounts: it prints the setup
  token and leaves the choice to the browser setup page, whose first step
  has a "Keep this installation passwordless" option.
- `nerve init --terminal` asks for a password. An empty answer asks you to
  confirm "Keep this installation passwordless".
- `nerve init --non-interactive` reads `NERVE_PASSWORDLESS=1`. It refuses
  `NERVE_PASSWORD` and `NERVE_PASSWORDLESS=1` together. With neither, setup
  stays incomplete, and you complete it in the browser.

The installer reads these values once. Setup completion is persistent, so
changing the environment later has no effect.

### Claiming the first account

While setup is not complete, login is refused. Open `/setup`, enter the setup
token that `nerve init` printed (`nerve status` shows it again), and set a
username and password or keep the installation passwordless. The claim
updates the existing account, records setup as complete and deletes the
token, in one transaction. It is the first step of the setup wizard: on
success you are signed in and the wizard continues with the Mode step. See
[Setup](setup.md#the-setup-token).

Passwords must be non-empty and no longer than 72 UTF-8 bytes. Nerve stores
passwords as bcrypt hashes. Unknown usernames and incorrect passwords return the
same response and use the same timing protections.

Sessions created before per-account login are accepted only while exactly one
account exists. They are replaced with an account session on the next request.
Creating a second account requires all users to sign in with a username and
password.

## Request identity

Nerve resolves every authenticated request to a human actor or the
installation's system actor, or, on the MCP endpoint in external mode, to
another agent (see [External mode](#external-mode)).

| Credential | Acts as |
|---|---|
| Login session | The account's human actor |
| Nerve CLI and internal API token | The system actor |
| Backend and external MCP token | The system actor |

Disabling an account blocks its next HTTP or MCP request and any new WebSocket
connection, and closes its open WebSocket connections. It also stops the
[push notifications](web-ui.md#push-notifications) to the browsers of the
account. Nerve keeps their subscriptions, so push starts again when the
account is enabled again. Autonomous work, including cron jobs and background agents, uses the
system actor rather than a human account.

### External mode

With `NERVE_AUTH_MODE=external`, a gateway in front of Nerve signs people in
and names the person behind each request. See
[Authentication mode](config.md#authentication-mode).

| Credential | Acts as |
|---|---|
| `X-Nerve-Actor-Context` header | The human actor that the header names |
| `X-Nerve-Actor-Context` header on the MCP endpoint (`/mcp/v1`) | The human actor that the header names, only for a person who signed in at the gateway with an API token, and with only the tools that the header names. See [Calls from a person in external mode](external-mcp.md#calls-from-a-person-in-external-mode) |
| `X-Nerve-Actor-Context` header that names another agent (`actor_kind` `agent`) | On the MCP endpoint only, the actor of kind `agent` that the header names, with only the tools that the header names. Every other route answers `403`. See [Calls from another agent](external-mcp.md#calls-from-another-agent) |
| Login session | Refused with `401` |
| Nerve CLI and internal API token | The system actor |
| Backend and external MCP token | The system actor. The MCP endpoint reads it only from the `Authorization` header |

The header is a compact JWS. Nerve reads `principal_id` and
`profile.display_name` from its payload. On the MCP endpoint, Nerve also reads
`source` and `authentication_method` (how the person signed in at the
gateway), `mcp_tools` (the tools of the person's client for the request) and
`mcp_client` (the name of the client, for the person's satellite session). See
[The tools](external-mcp.md#the-tools) and
[Sessions and attribution](external-mcp.md#sessions-and-attribution). With `auth.external.gateway_jwks_file`
set, Nerve first checks the gateway's signature with a key from that file, and
the claims: this tenant and agent, the method and target of this request, the
issue and expiry times, and that the assertion was not used before. It checks
a request when the request arrives, before it reads the body. A failed check
gives `401`, and a missing key set gives `503`. See
[Actor context verification](config.md#actor-context-verification). Without
that setting, Nerve does not check the signature or any other claim.
`principal_id` must be a UUID, and Nerve uses its lowercase
form as the actor ID. `profile.display_name` must be a string, `null`, or
absent. A header that Nerve cannot read, a header that names the system actor,
and a request with more than one header give `401`. When the header is
present, Nerve does not read `Authorization`, the `nerve_token` cookie or
`?token=`. The gateway also sends the header on the WebSocket upgrade request.
The connection keeps the actor of that request until it closes.

Nerve adds an `actor_refs` row of kind `human` (of kind `agent` for another
agent) when it sees a principal for the first time, and writes the display
name again when it changes. A principal keeps its kind: a header that names
it with another kind gives `401`. The row has no
`accounts` row. Nerve does not check the access of the person; the gateway
does.

A hosted channel event that invokes the agent (a message, a reaction, or a
button press) names the person that the channel gateway resolved from the
provider user. Nerve adds the `actor_refs` row of that person when it is
absent. When the event also gives the display name of that person, Nerve
writes it only to a row that has no name, so it keeps the display name that a
web request stored. A message or a reaction runs its turn as that person, and
a button press answers its notification as that person. A message that names no
person, and an event that names the system actor or another agent (an actor of
kind `agent`), has no actor. In local mode, hosted channel events have no
actor.

A message names no person when its author is not a member of the agent and the
platform lets such people write to it. Nerve adds no account and no
`actor_refs` row for them. The turn has the same access as a member's turn,
and in hosted Slack the line that names the author says that the person is not
a member (see [Hosted mode](config.md#hosted-mode)). A turn that holds only
messages of such people also starts with the note
`written by no member of this agent` ([notes.md](notes.md)), because a person
can type a line that looks like the line of another author. Both are
information for the agent and not an access control. Nerve rejects a reaction
or a button press that names no person.

A hosted channel observation can name the person that the channel gateway
linked to the provider user. Nerve shows that person in the inbox record only.
It adds no `actor_refs` row and authorizes nothing with it.

In external mode:

- `POST /api/auth/login` returns `404`. The account routes (`/api/accounts`)
  and the setup claim (`/api/setup/claim`) are not available. The setup
  checklist (`/api/setup`, the `/setup` page) is: any person the gateway
  names may run it, and it never reads local-account state. See
  [Instances with external authentication](setup.md#instances-with-external-authentication).
- Startup creates no account and deletes a setup token from an earlier local
  mode. It still makes the signing secret, because system and MCP tokens need
  it.
- Startup can give the system actor the ID of the agent's system principal.
  See [The system actor in external mode](#the-system-actor-in-external-mode).
- Accounts and history from an earlier local mode stay in `nerve.db`.
- The platform delivers [push notifications](web-ui.md#push-notifications).
  The gateway keeps the browsers of each person and decides at send time who
  gets a push. Nerve does not create, read or use a VAPID key or push
  subscriptions for Web Push, and does not register its own push
  subscription routes.
- Each model request names the principal that caused the work, in the
  `X-Nerve-Inference-Principal` header: the session's cause, or the system
  actor for Nerve's own model calls. See
  [Inference principal header](config.md#inference-principal-header).

> **Warning:** Without `auth.external.gateway_jwks_file`, Nerve trusts the
> header. Then use external mode only when the gateway is the only caller that
> can reach Nerve. A caller that can send the header can act as any person,
> also as the actor of an account from an earlier local mode.

### The system actor in external mode

Each database has one system actor. The schema migration gives it a random
ID. In external mode, the environment can give the ID of the agent's system
principal in `NERVE_SYSTEM_PRINCIPAL_ID` (see
[System principal ID](config.md#system-principal-id)). The identity bootstrap
of `nerve init` and of each server start then gives the system actor that ID
when these conditions are true:

- No row refers to the system actor. Nerve finds each column that has a
  foreign key to `actor_refs` in the schema, for example `accounts.actor_id`,
  `sessions.created_by_actor_id` and `messages.actor_id`, and checks all of
  them. A check that cannot run counts as a row. A database that is marked
  as migrated does not need this condition: see
  [A database from another installation](#a-database-from-another-installation).
- No other actor has the new ID.
- The system actor did not take an ID from the variable before. Nerve records
  the ID it took in `nerve.db`, in the same transaction as the change, so the
  ID changes at most once, also when two processes start with different
  values. A backup made with `--no-secrets` keeps that record, because it is
  not secret.

Thus a new installation gets the ID before it attributes work to the system
actor. After the change, system and MCP tokens act as the new ID, and
autonomous work is attributed to it.

When a condition is false, the system actor keeps its current ID and Nerve
logs a warning at each start. Nerve does not change rows that refer to that
ID. `nerve doctor` shows the difference. A value that is not a canonical
lower-case UUID also keeps the current ID and gives a warning. Local mode
ignores the variable.

The schema trigger `system_actor_id_cannot_change` prevents all other changes
to the ID. The bootstrap removes the trigger, changes the ID and creates the
trigger again in one transaction.

#### A database from another installation

A database that was moved from another installation has a system actor with
the ID of that installation, and rows that refer to it. Without help it keeps
that ID, and autonomous work is attributed to an ID that the environment does
not name.

Whatever moves the database can mark it as migrated. The mark is one row in
`nerve.db`:

```sql
INSERT INTO instance_secrets (name, value)
VALUES ('system_actor_migration_pending', 'true');
```

At the next start, while the value is `true`, the identity bootstrap gives
the system actor the ID in `NERVE_SYSTEM_PRINCIPAL_ID` although rows refer to
it. In the same transaction as the change of the ID, Nerve gives the new ID
to each row that refers to the old one, in every column that has a foreign
key to `actor_refs`, and sets the value to `false`. Nerve logs how many
references it changed. It checks the foreign keys when the transaction
commits. If a row still refers to the old ID, or the database refuses a
statement of the change, nothing changes, the value stays `true`, Nerve logs
a warning, and the server starts with the old ID.

The other two conditions stay: no other actor has the new ID, and the system
actor did not take an ID from the variable before. So a mark is used at most
once. After the change, the record of the taken ID refuses every other ID,
also when the value is set to `true` again.

Nerve changes only the rows of the system actor. The actors of people keep
their IDs. Text that contains the old ID, for example in a message, does not
change. Nerve never sets the value to `true`. A backup made with
`--no-secrets` does not keep the mark.

## Attribution

Nerve can record two actor IDs for a change:

- The **actor** made the change: a person through the web UI, the REST API or
  the browser WebSocket, or the system actor when the agent or Nerve did it (a
  tool call, a cron job, any internal process).
- The **cause** is the principal on whose behalf the change was made. For a
  change that a person made directly, the cause is that person. For work by
  the agent, the cause is the cause of its session.

These columns store actor IDs:

| Column | What it records |
|---|---|
| `sessions.created_by_actor_id` | Who created the session |
| `sessions.caused_by_actor_id` | The session's cause: on whose behalf all agent work in the session runs |
| `messages.actor_id` | Who supplied the content of a user message |
| `task_events.actor_id`, `task_events.caused_by_actor_id` | Actor and cause of a task status change |
| `task_status_events.actor_id`, `task_status_events.caused_by_actor_id` | Actor and cause of a change to the set of task statuses |
| `session_events.actor_id`, `session_events.caused_by_actor_id` | Actor and cause of a session change (see [Session changes](#session-changes)) |
| `session_deletions.actor_id`, `session_deletions.caused_by_actor_id` | Actor and cause of a session delete |
| `notifications.answered_by_actor_id` | Who answered a question or decided an approval, also when the approval expired while the decision ran; on a snoozed approval that is still pending, who snoozed it |
| `notifications.dismissed_by_actor_id` | Who dismissed a notification |
| `notification_silences.created_by_actor_id`, `notification_silences.caused_by_actor_id` | Actor and cause of a silence rule |
| `plans.reviewed_by_actor_id`, `plans.reviewed_caused_by_actor_id` | Actor and cause of the last review decision on a plan: approve, decline, a revision request, or a status or feedback change through the REST API |
| `plans.created_by_actor_id`, `plans.caused_by_actor_id` | Actor and cause of the plan version: who wrote it |
| `workflow_runs.created_by_actor_id`, `workflow_runs.caused_by_actor_id` | Actor and cause of a workflow run. The run's session is created with this cause |
| `workflow_runs.killed_by_actor_id`, `workflow_runs.killed_caused_by_actor_id` | Actor and cause of the kill of a workflow run |
| `review_loops.created_by_actor_id`, `review_loops.caused_by_actor_id` | Actor and cause of a review loop. Each leg session of the loop is created with this cause |
| `review_loops.killed_by_actor_id`, `review_loops.killed_caused_by_actor_id` | Actor and cause of the kill of a review loop |
| `review_loop_decisions.actor_id`, `review_loop_decisions.caused_by_actor_id` | Actor and cause of one decision on a parked review loop |
| `session_wakeups.created_by_actor_id`, `session_wakeups.caused_by_actor_id` | Who scheduled a wakeup or a deferred message, and on whose behalf. The turn that it fires runs in its session, for the session's cause |
| `cron_logs.actor_id`, `cron_logs.caused_by_actor_id` | Who started a cron or source run, and on whose behalf |
| `task_comments.actor_id`, `task_comments.caused_by_actor_id` | Who wrote a task comment, and on whose behalf |
| `task_links.actor_id`, `task_links.caused_by_actor_id` | Who linked a pull request to a task, and on whose behalf. `NULL` for the links that migration v086 made |
| `task_waits.actor_id`, `task_waits.caused_by_actor_id` | Who set what a task waits for, and on whose behalf |

`nerve/db/actor_columns.py` lists every attribution column. Clients resolve
names through `GET /api/actors`, which returns every actor that these columns
can name: the display name, or the username when none is set. The web UI shows
the system actor with a person as cause as "Nerve for <person>".

### Who wrote a message

Several people can write in one session, so the agent gets the name of the
person with each message of the web chat. The name is in a [note](notes.md)
that Nerve puts in front of the text of the message:

```
[nerve:KEY written by Alice Example]
hello

[nerve:KEY time 2026-03-02 10:00 CET]
```

A name that is not made of the characters of a note stands on the line after
the note, as the person wrote it.

- A message that goes into a running turn has the note too, and so has a
  message that a person sends with `POST /api/chat` or `agent_send`. An
  `agent_send` that answers an open question of the agent is not named.
- The note is part of the model's input, so the runtime's own transcript has
  it. It is not stored with the message in Nerve's database, which is what the
  web UI, the session titles and the memory backend read.
- The name is the display name of the person's actor. It is display text, not an
  identity: it gives the agent no proof of who the person is, and no permission
  depends on it. Nerve puts it on one line, removes angle brackets and control
  and format characters, and cuts it at 100 characters.
- An account without a display name is not named. Neither is a turn whose
  prompt Nerve composed, such as a cron run or a plan implementation, nor a
  wakeup, which is also how a message sent with "run later" runs.
- Other channels do not use this note. Hosted Slack names the author of a
  message in the text of the turn, see [Hosted mode](config.md#hosted-mode).

### The session's cause

Every session has one cause. Nerve stores it when it creates the session and
never changes it:

| Session | Cause |
|---|---|
| A person creates or forks a session (web UI, REST API, browser WebSocket) | That person |
| A cron job or a hook session | The system actor |
| A cron job session that a person's "Run now" creates (an isolated run, or a new generation of a persistent job) | That person. A persistent job's current generation keeps its cause |
| A plan implementation session after an approval through the REST API | The person who approved |
| A plan implementation session after the agent approved the plan | The cause of the session in which the agent approved it |
| A planner session that a revision request creates | The person who asked for the revision |
| A workflow run's session, and each leg session of a review loop | The cause of the run or the loop: its creator, or the cause of the session whose tool call started it. A loop leg keeps the loop's cause, also after a decision by another person |
| A session that a hosted channel message or reaction starts, in external mode | The person that the channel gateway resolved. None when a person who is not a member of the agent wrote the message |
| Another Telegram, Slack or other channel session, or an imported Codex session | None until a local identity mapping exists |
| An external MCP client's session | None |
| The session of a person's MCP client, in external mode | That person |
| A session that a person's `agent_send` starts, in external mode | That person |
| The session of another agent's MCP client, and a session that its `agent_send` starts, in external mode | That agent |

Everything the agent does in a session (a tool call, a task it changes, a plan
it approves, a session it starts) records the system actor as actor and the
session's cause as cause. A change that a person makes directly records that
person as both. `messages.actor_id` keeps naming who wrote each message; there
is no cause per message or per turn.

This is an approximation in three places:

- In a session that several people use, the agent's work in every turn is
  attributed to the person who started the session, also in turns that
  another person sent, or a person who is not a member of the agent.
- A deferred message ("run later") or a wakeup that runs in an existing session
  is attributed to that session's cause, also when another person deferred
  the message.
- A persistent cron job reuses its current session. When a person's "Run
  now" started that session, the later scheduled runs in it are attributed
  to that person until the session rotates.

In external mode, the model requests of a session name the session's cause
in the same way, so the same approximation applies to model usage. See
[Inference principal header](config.md#inference-principal-header).

| Work | Actor | Cause |
|---|---|---|
| A person sends a message, or changes a task through the web UI or the REST API | The person | The person |
| A person's MCP client calls a tool, in external mode | The person | The person |
| The agent works in a session (tool calls, task changes, sessions it starts) | The system actor | The session's cause |
| The agent writes or reviews a plan, or creates a silence | The system actor | The session's cause |
| Nerve sets a session title (the placeholder and the generated title) | The system actor | The session's cause |
| An automatic archive, the archive of a Codex session by the sync | The system actor | The system actor |
| A person answers, dismisses, or silences notifications, or reviews a plan, through the web UI or the REST API | The person | The person |
| A person starts or kills a workflow run or a review loop through the web UI or the REST API, or decides on a parked loop through the REST API or its decision card in the web UI | The person | The person |
| The agent starts or kills a workflow run or a review loop | The system actor | The session's cause |
| The message that relays a web answer into the session that asked, also a hosted channel answer in external mode | The person who answered | Not recorded (the agent's work in that turn has the session's cause) |
| A scheduled cron or source run (also a catch-up or missed run, and `nerve cron <id>`) | The system actor on the run log | The system actor |
| A person starts a cron or source run from the web UI or with `POST /api/cron/jobs/{job_id}/trigger` | The person on the run log; the system actor for the workflow run that a workflow-run job starts | The person |
| A person defers a message with "Run later" | The person on the wakeup row | The person |
| The agent schedules a wakeup (`schedule_wakeup`) | The system actor | The session's cause |
| A message or a reaction through a hosted channel, in external mode | The person that the channel gateway resolved | The person |
| A message through a hosted channel from a person who is not a member of the agent | None | None for a session that it starts; an existing session keeps its cause |
| An answer through a hosted channel (also a decision on a review-loop card), in external mode | The person that the channel gateway resolved | The person |
| Other Telegram, Slack, or imported Codex input, and channel commands (`/new`, `/stop`, `/star`) | None until a local identity mapping exists | None |
| Another answer through Telegram, Slack, or a hosted channel (also a decision on a review-loop card), and the message that relays it | None | None |
| Assistant and tool output | None | None |

Existing records remain unattributed: Nerve does not backfill these columns.
Nerve does not infer identity from channel or source metadata. The free-text
origin fields, such as `task_events.actor`, `notifications.answered_by`,
`notification_silences.created_by`, `workflow_runs.created_by`,
`review_loops.created_by` and `review_loop_decisions.decided_by`, stay as they
are; they record where a change came from, not who made it.
`workflow_runs.created_by` also links a run to the session that started it.
A chat-channel answer keeps the provider user ID in the notification's
`metadata.answered_by_actor`; it is not an actor ID. Account administration
actions are not yet recorded as audit events. Missing attribution means legacy
history, unidentified external input, or assistant/tool output; autonomous
work uses the system actor.

### Session changes

`session_events` records the changes to a session with their actor and cause:

| Event | Change | Details |
|---|---|---|
| `created` | The session is created (actor: the creator; cause: the session's cause); also a resume (`reason: "resume"`) | `source`, `parent`, or `reason` |
| `title_changed` | The title changes | `title`, `previous`; `reason` is `placeholder` or `generated` for a title that Nerve makes from the first message, `outcome` for one it makes when a turn ends (`agent.outcome_titles`), `regenerated` for Regenerate name (actor: the person), `cron_rotation` for a rotated cron session |
| `starred`, `unstarred` | The session is starred or unstarred | |
| `model_changed` | The model changes | `model`, `previous` |
| `effort_changed` | The session's effort changes | `effort`, `previous` (`null` for Default) |
| `context_window_changed` | The session's own context window changes | `context_window`, `previous` (tokens; `null` for the default) |
| `parent_changed` | The session moves under another session, or back to the top level | `parent_session_id`, `previous` |
| `compacted` | A Compact compacts the conversation. A Compact that stops, fails or has nothing to compact records no event | |
| `archived`, `unarchived` | The session is archived or restored | `cascade_root` for a session that an archive of an ancestor archives; `reason` for an automatic archive (`idle_interactive`, `stale`, `overflow`, `codex_thread_archived`) |
| `stop_requested` | A stop request reaches a running turn; each request is one event | `scope` (`turn`), `outcome` (`stopped`, `killed`, `not_stopped`, …), `live_agents` |
| `agent_stop_requested` | One agent is stopped (with the agents it started) | `agent_ids`, `task_ids`, `cascade` |
| `task_background_requested` | A running Bash call or sub-agent is moved to the background | `tool_use_id` (`null`: all of them), `backgrounded` |
| `agents_stop_all_requested` | Every live agent of the session is stopped | `agent_ids`, `include_shells` |
| `force_stop_requested` | The session's runtime is stopped by force | `ended_agent_ids` |
| `wakeup_cancelled` | A person cancels the scheduled turn of the session (actor and cause: the person) | `wakeup_id`, `fire_at`, `kind` (`wakeup` for one that the agent scheduled, `run_later` for a deferred message) |
| `external_tool_call` | An external MCP client calls a tool | The tool call |
| `agent_send_delivery` | A person's `agent_send` gives the session a message or an answer, before the turn of it starts (actor and cause: the person). See [The hand-off tools](external-mcp.md#the-hand-off-tools) | |
| `turn` | A turn of the session starts, and it ends: each message of the web chat, the REST API, a channel or `agent_send`, a cron job, a wakeup, a Compact, and each turn that the runtime starts by itself between messages (its continuation after background work). The start comes when the turn stores its user message; for a turn that stores no message, when it gets the session's run lock; for a turn that the runtime starts by itself, when it shows its first content. A message that ends before it starts (a cancel in the queue, a refusal) has only the end. At startup, Nerve ends each turn that the last process left without an end, with `interrupted` and the error `the agent restarted during the turn`. A repeated message (the same `client_msg_id`) has no record | `status` (`running` at the start; `completed`, `interrupted` or `failed` at the end), `error`, `message_id` (the turn's user message, or `null`), `turn` (on the end: the event ID of the start), `checked_through` (on a start: the highest event ID after the startup check) |

A change through the web UI, the REST API or the browser WebSocket records the
person as actor and cause. A change that has no effect records no event: a
field that keeps its value, an archive of an archived session (also in a
cascade), a restore of a session that is not archived, a resume of a session
that is resumed already, a create of a session ID that exists, a stop when no
turn runs. Of two people who make the same change at the same time, only the
one whose change has an effect is recorded; the session event and the change
are one transaction.

A change that the agent or Nerve makes in a session (a title, the title of a
rotated cron session, the stop of a workflow run) records the system actor
and the session's cause, also when another person sent the message. An
automatic archive and the archive of a Codex session by the sync record the
system actor as actor and cause: they are housekeeping across sessions, not
work in one session. Events that record the state of the runtime (`started`,
`idle`, `error`, a `stopped` status after a cancel, and `turn`)
have no actor and no cause.

A delete removes the session's events. Nerve writes a row to
`session_deletions` (the session ID, its last title, the time, the actor and
the cause) in the same transaction as the delete. A later delete of a session
with the same ID replaces that row.

## Session-signing secret

Nerve uses `auth.jwt_secret` when configured. Otherwise it generates a secret
on first start and stores it in `nerve.db`. The active secret is fixed for the
life of the process, so changing `auth.jwt_secret` requires a restart. Rotating
the secret signs users out.

Nerve refuses authentication until a signing secret and identity store are
available. The database files must be private to the owner; see
[State-file permissions](config.md#state-file-permissions).

## Upgrade compatibility

Existing installations keep their password when account management is enabled.
`auth.password_hash` is deprecated and retained only for compatibility; manage
passwords from the Accounts page.

An existing installation without a password has setup complete after the
upgrade, so it stays passwordless. An installation is existing when its
database has chat sessions from before accounts.

Do not downgrade in place after enabling account management. Older versions do
not understand account credentials and may treat the installation as
passwordless. Restore a backup taken before the upgrade instead.

## Backup and restore

A normal backup includes `nerve.db`, so it preserves accounts, actor IDs,
password hashes, and the generated signing secret. Treat the archive as a
secret.

`--no-secrets` removes account passwords, the signing secret and the setup
completion record from the database snapshot, and keeps the record of the
system principal ID that the system actor took (see
[The system actor in external mode](#the-system-actor-in-external-mode)). It
omits `config.local.yaml`, and replaces credential values in workspace
configuration with environment-variable placeholders. It fails if a
configuration file cannot be parsed safely.

After restoring a `--no-secrets` backup:

- an installation with one account requires setup again, with a new setup
  token;
- an installation with multiple accounts cannot accept a login until a password
  is supplied through `auth.password_hash` or a backup with secrets is restored.
